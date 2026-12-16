"""Offline tests for idempotent outbound dispatch and unknown X outcomes.

Public contract exercised here (all official X API only, no live network):

``xbot_outbound.OutboundLedger(profile_home=None, store=None, state_dir=None, now=None)``
  - ``create_action(...)`` binds one action to request/account/claim key/scope/args
    and returns the decoded action (``created=True`` for a new row, ``created=False``
    when an identical active/posted/unknown claim key already exists).
  - ``get_action(action_id)`` / ``list_actions(request_id=..., state=...)``.
  - ``claim_dispatch(action_id, owner, ttl=None, now=None)`` acquires the dispatch
    lease/fence; returns the updated action or ``None``.
  - ``bind_args_and_begin_write(action_id, owner, fencing_token, version,
    scope=..., args=..., account_id=..., gate_revalidator=None, now=None)``
    revalidates hashes/account/gate immediately before writing and stamps
    ``write_started_at``; returns action, or ``None`` for stale fence/version,
    or the action in terminal ``gate_rejected`` for rejected/mutated gates.
  - ``complete_write(action_id, owner, fencing_token, version, result, now=None)``
    classifies a 2xx/4xx/429/5xx/timeout/malformed result and transitions.
  - ``reject_gate(...)``, ``recover_expired(now=None)``, ``claim_reconcile(...)``,
    ``resolve_unknown(action_id, owner, fencing_token, proof, now=None)``.
  - ``dispatch_action(action_id, owner, write=callable, gate_revalidate=callable,
    scope=..., args=..., now=None)`` is the end-to-end one-write dispatcher.
  - ``events(action_id)`` returns bounded redacted audit event dicts.

Pure helpers:
  - ``canonical_sha256(value)`` canonical JSON SHA-256.
  - ``classify_write_result(result, action_kind=...)`` -> dict with ``state``
    (``posted``/``failed``/``unknown``), ``error_class``, ``retry_after``,
    ``x_request_id`` and ``post_id``.
  - ``evaluate_reply_proof(action, tweets, complete=..., errors=..., withheld=...,
    now=None)`` and ``evaluate_like_proof`` / ``evaluate_unlike_proof`` ->
    ``{"outcome": "posted"|"failed"|"unknown", ...}`` using official read evidence.

All tests are deterministic: temp profile directories, injected clock, fake X
responses, fake media/LLM/transport are never needed because outbound dispatch is
injected as a callable.
"""
from __future__ import annotations

import contextlib
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_outbound  # noqa: E402


def _env(td):
    return {
        "XBOT_STATE_DIR": td,
        "HERMES_HOME": td,
        "XBOT_APPROVAL_MODE": "on",
        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
        "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
        "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "123",
        "XBOT_APPROVAL_TELEGRAM_USER_ID": "456",
        "XBOT_APPROVAL_CLI_UID": str(os.getuid()),
        "XBOT_APPROVAL_TTL_SECONDS": "3600",
        "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "300",
        "XBOT_APPROVAL_MAX_PENDING": "20",
        "XBOT_APPROVAL_AUDIT_MAX": "100",
        "XBOT_BOT_USERNAME": "testbot",
        "XBOT_DRY_RUN": "0",
        "XBOT_ALLOWLIST": "alice",
    }


def _iso(ts):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(ts)))


def _scope_for(account_id="999", tweet_id="111", request_id="", author_id="42", conversation_id=None):
    scope = {
        "kind": "outbound",
        "account_id": str(account_id),
        "target_tweet_id": str(tweet_id),
        "author_id": str(author_id),
        "author_username": "alice",
        "conversation_id": str(conversation_id or tweet_id),
    }
    if request_id:
        scope["request_id"] = str(request_id)
    return scope


def _reply_tweet(tweet_id, action, created_at=None, text=None):
    return {
        "id": str(tweet_id),
        "author_id": str(action["account_id"]),
        "text": str(action["args"]["text"] if text is None else text),
        "conversation_id": str(action["conversation_id"]),
        "created_at": _iso(action["write_started_at"] + 5 if created_at is None else created_at),
        "referenced_tweets": [{"type": "replied_to", "id": str(action["target_tweet_id"])}],
    }


def _scan_files_for_secret(directory, secret):
    secret_b = secret.encode("utf-8")
    for root, _dirs, files in os.walk(directory):
        for name in files:
            path = os.path.join(root, name)
            try:
                with open(path, "rb") as fh:
                    if secret_b in fh.read():
                        return path
            except OSError:
                continue
    return None


class OutboundTestBase(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.clock = 1700000000
        self._env = patch.dict(os.environ, _env(self.td), clear=False)
        self._env.start()
        self.broker = xbot_approval.ApprovalBroker(
            state_dir=self.td, now=lambda: self.clock
        )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def new_ledger(self, state_dir=None, clock=None):
        clock = clock or (lambda: self.clock)
        return xbot_outbound.OutboundLedger(state_dir=state_dir or self.td, now=clock)

    def matrix_actor(self):
        return {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"}

    def make_request(self, kind="reply", tweet_id="111", approve=True, deliver=True):
        created = self.broker.create_request(
            kind,
            tweet_id,
            event_uuid=f"evt-{tweet_id}" if kind == "reply" else "",
            author_id="42",
            author_username="alice",
            conversation_id=tweet_id,
            trigger="poll",
            now=self.clock,
        )
        self.assertTrue(created.get("created"), created)
        rid = created["request"]["request_id"]
        if deliver:
            claimed = self.broker.claim_delivery(rid, "test", now=self.clock)
            self.assertIsNotNone(claimed)
            attached = self.broker.attach_deliveries(
                rid,
                [
                    {
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": f"$evt-{tweet_id}",
                        "status": "sent",
                    }
                ],
                now=self.clock,
            )
            self.assertEqual(attached["status"], "pending")
        if approve is True:
            result = self.broker.decide(
                rid,
                "approve",
                self.matrix_actor(),
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": f"$evt-{tweet_id}",
                },
                now=self.clock,
            )
            self.assertTrue(result.get("ok"), result)
        elif approve is False:
            result = self.broker.decide(
                rid,
                "deny",
                self.matrix_actor(),
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": f"$evt-{tweet_id}",
                },
                now=self.clock,
            )
            self.assertTrue(result.get("ok"), result)
        return rid

    def make_action(
        self,
        *,
        request_id=None,
        action_kind="mention_reply",
        action_source=None,
        tweet_id="111",
        account_id="999",
        claim_key=None,
        author_id="42",
        conversation_id=None,
        text="Final reply.",
        scope=None,
        args=None,
        override_scope=None,
    ):
        if action_source is None:
            action_source = "approval" if request_id else "operator_undo"
        if scope is None:
            scope = _scope_for(
                account_id=account_id,
                tweet_id=tweet_id,
                request_id=request_id or "",
                author_id=author_id,
                conversation_id=conversation_id,
            )
        if args is None:
            args = {"text": text, "tweet_id": str(tweet_id)}
        if claim_key is None:
            if action_kind in ("like", "unlike"):
                claim_key = f"{action_kind}:{account_id}:{tweet_id}"
            else:
                claim_key = f"reply:{request_id or tweet_id}:{tweet_id}"
        return self.new_ledger().create_action(
            action_kind=action_kind,
            action_source=action_source,
            request_id=request_id,
            account_id=account_id,
            claim_key=claim_key,
            target_tweet_id=tweet_id,
            author_id=author_id,
            author_username="alice",
            conversation_id=conversation_id or tweet_id,
            override_scope=override_scope,
            scope=scope,
            args=args,
            now=self.clock,
        )

    def bind_action(self, ledger, action, owner="owner-a", gate=None):
        claimed = ledger.claim_dispatch(action["action_id"], owner, now=self.clock)
        self.assertIsNotNone(claimed)
        bound = ledger.bind_args_and_begin_write(
            action["action_id"],
            owner,
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action.get("scope"),
            args=action.get("args"),
            account_id=action.get("account_id"),
            gate_revalidator=gate or (lambda _a: True),
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        self.assertEqual(bound.get("state"), "dispatching")
        return bound


class ActionStateMachineTest(OutboundTestBase):
    def test_action_binds_identity_hashes_and_unique_request_and_claim_key(self):
        rid = self.make_request("reply", "111")
        action = self.make_action(request_id=rid, tweet_id="111")
        self.assertTrue(action.get("created"))
        self.assertEqual(action["state"], "approved")
        self.assertEqual(action["action_kind"], "mention_reply")
        self.assertEqual(action["action_source"], "approval")
        self.assertEqual(action["request_id"], rid)
        self.assertEqual(action["account_id"], "999")
        self.assertEqual(action["target_tweet_id"], "111")
        self.assertEqual(action["author_id"], "42")
        self.assertEqual(action["conversation_id"], "111")
        self.assertEqual(action["version"], 0)
        self.assertEqual(len(action["scope_sha256"]), 64)
        self.assertEqual(len(action["args_sha256"]), 64)
        self.assertEqual(
            action["scope_sha256"],
            xbot_outbound.canonical_sha256(action["scope"]),
        )
        self.assertEqual(
            action["args_sha256"],
            xbot_outbound.canonical_sha256(action["args"]),
        )

        # Canonical hashing is insensitive to dict insertion order.
        reordered = {
            "kind": "outbound",
            "conversation_id": "111",
            "author_username": "alice",
            "author_id": "42",
            "target_tweet_id": "111",
            "account_id": "999",
        }
        self.assertEqual(
            xbot_outbound.canonical_sha256(reordered),
            xbot_outbound.canonical_sha256(action["scope"]),
        )

        # request_id is unique: one durable action per approval request.
        with self.assertRaises(xbot_outbound.OutboundConflict):
            self.make_action(
                request_id=rid,
                tweet_id="111",
                claim_key="reply:another-claim:111",
            )

        # Duplicate active claim key returns the existing action idempotently.
        undo = self.make_action(
            action_kind="unlike",
            action_source="operator_undo",
            request_id=None,
            tweet_id="111",
            claim_key="undo:dup-claim",
            args={"tweet_id": "111"},
        )
        self.assertTrue(undo.get("created"))
        dup = self.make_action(
            action_kind="unlike",
            action_source="operator_undo",
            request_id=None,
            tweet_id="111",
            claim_key="undo:dup-claim",
            args={"tweet_id": "111"},
        )
        self.assertFalse(dup.get("created", True))
        self.assertEqual(dup["action_id"], undo["action_id"])

    def test_scope_and_args_hashes_change_when_material_changes(self):
        rid1 = self.make_request("reply", "111")
        # A second action with the same logical scope/args must hash identically.
        rid2 = self.make_request("reply", "112")
        a1 = self.make_action(request_id=rid1, tweet_id="111", claim_key="c:1")
        a2 = self.make_action(
            request_id=rid2,
            tweet_id="111",
            claim_key="c:2",
            scope=_scope_for(tweet_id="111"),
            args={"tweet_id": "111", "text": "Final reply."},
        )
        self.assertEqual(a1["scope_sha256"], a2["scope_sha256"])
        self.assertEqual(a1["args_sha256"], a2["args_sha256"])

        rid3 = self.make_request("reply", "113")
        a3 = self.make_action(
            request_id=rid3,
            tweet_id="111",
            claim_key="c:3",
            scope=_scope_for(tweet_id="111"),
            args={"tweet_id": "111", "text": "Different text."},
        )
        self.assertNotEqual(a1["args_sha256"], a3["args_sha256"])

        rid4 = self.make_request("reply", "114")
        a4 = self.make_action(
            request_id=rid4,
            tweet_id="111",
            claim_key="c:4",
            scope=_scope_for(tweet_id="111", conversation_id="999"),
            args={"tweet_id": "111", "text": "Final reply."},
        )
        self.assertNotEqual(a1["scope_sha256"], a4["scope_sha256"])

    def test_creation_rejects_pending_denied_expired_and_tool_requests_terminal(self):
        rid_pending = self.make_request("reply", "201", approve=None, deliver=False)
        with self.assertRaises(xbot_outbound.OutboundError):
            self.make_action(request_id=rid_pending, tweet_id="201")

        rid_denied = self.make_request("reply", "202", approve=False)
        with self.assertRaises(xbot_outbound.OutboundError):
            self.make_action(request_id=rid_denied, tweet_id="202")

        rid_expired = self.make_request("reply", "203", approve=None, deliver=False)
        self.clock += 7200
        self.broker.expire_due(now=self.clock)
        self.assertEqual(self.broker.get_request(rid_expired)["status"], "expired")
        with self.assertRaises(xbot_outbound.OutboundError):
            self.make_action(request_id=rid_expired, tweet_id="203")
        self.assertEqual(self.new_ledger().list_actions(), [])

    def test_terminal_states_never_replay_and_no_write_after_failure(self):
        rid = self.make_request("reply", "301")
        action = self.make_action(request_id=rid, tweet_id="301")
        ledger = self.new_ledger()
        claimed = ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        self.assertIsNotNone(claimed)
        bound = ledger.bind_args_and_begin_write(
            action["action_id"],
            "owner-a",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action["scope"],
            args=action["args"],
            account_id=action["account_id"],
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        final = ledger.complete_write(
            action["action_id"],
            "owner-a",
            claimed["lease_fencing_token"],
            claimed["version"],
            {"status": 403, "headers": {"x-request-id": "req-403"}, "data": None},
            now=self.clock,
        )
        self.assertEqual(final["state"], "failed")
        self.assertEqual(final["error_class"] != "", True)
        self.assertEqual(self.broker.get_request(rid)["status"], "post_failed")

        writes = []

        def writer(a):
            writes.append(a)
            return {"status": 201, "headers": {}, "data": {"id": "9999"}}

        for state_attempt in (
            ledger.dispatch_action(
                action["action_id"], "owner-a", write=writer, gate_revalidate=lambda _a: True
            ),
            ledger.dispatch_action(
                action["action_id"], "owner-b", write=writer, gate_revalidate=lambda _a: True
            ),
        ):
            self.assertEqual(state_attempt["state"], "failed")
            self.assertFalse(state_attempt.get("dispatched"))
        self.assertEqual(writes, [])
        self.assertIsNone(
            ledger.claim_dispatch(action["action_id"], "owner-c", now=self.clock)
        )

        # A pre-write crashed claim expires to terminal failed, never approved.
        rid2 = self.make_request("reply", "302")
        action2 = self.make_action(request_id=rid2, tweet_id="302")
        ledger.claim_dispatch(action2["action_id"], "owner-a", now=self.clock)
        claimed2 = ledger.claim_dispatch(action2["action_id"], "owner-b", now=self.clock)
        self.assertIsNone(claimed2)
        self.clock += 10000
        recovered = ledger.recover_expired(now=self.clock)
        recovered_ids = {item["action_id"] for item in recovered}
        self.assertIn(action2["action_id"], recovered_ids)
        self.assertEqual(ledger.get_action(action2["action_id"])["state"], "failed")

    def test_concurrent_dispatch_claim_produces_one_winner(self):
        rid = self.make_request("reply", "401")
        action = self.make_action(request_id=rid, tweet_id="401")
        barrier = threading.Barrier(2)
        results = []
        errors = []
        lock = threading.Lock()

        def worker(owner):
            ledger = self.new_ledger()
            try:
                barrier.wait(timeout=5)
                claimed = ledger.claim_dispatch(action["action_id"], owner, now=self.clock)
            except Exception as exc:  # noqa: BLE001
                with lock:
                    errors.append(exc)
                return
            with lock:
                results.append((owner, claimed))

        threads = [
            threading.Thread(target=worker, args=(f"owner-{i}",)) for i in range(2)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(errors, [])
        winners = [(owner, item) for owner, item in results if item is not None]
        self.assertEqual(len(winners), 1, results)
        claimed = winners[0][1]
        self.assertEqual(claimed["state"], "dispatching")
        self.assertTrue(claimed["lease_fencing_token"])
        self.assertGreater(claimed["version"], action["version"])

    def test_pre_write_gate_revalidation_rejects_with_zero_x_calls(self):
        rid = self.make_request("reply", "501")
        action = self.make_action(request_id=rid, tweet_id="501")
        ledger = self.new_ledger()
        writes = []

        def writer(a):
            writes.append(a)
            return {"status": 201, "headers": {}, "data": {"id": "8001"}}

        result = ledger.dispatch_action(
            action["action_id"],
            "owner-a",
            write=writer,
            gate_revalidate=lambda _a: {"ok": False, "reason": "dry_run_enabled"},
            now=self.clock,
        )
        self.assertFalse(result.get("dispatched"))
        self.assertEqual(result["state"], "gate_rejected")
        self.assertEqual(writes, [])
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "gate_rejected")
        self.assertIsNone(stored.get("write_started_at"))
        self.assertEqual(self.broker.get_request(rid)["status"], "gate_rejected")
        self.assertIsNone(
            ledger.claim_dispatch(action["action_id"], "owner-b", now=self.clock)
        )

        # A gate revalidator that raises is fail-closed, never a write.
        rid2 = self.make_request("reply", "502")
        action2 = self.make_action(request_id=rid2, tweet_id="502")

        def broken_gate(_a):
            raise RuntimeError("gate backend unavailable")

        result2 = ledger.dispatch_action(
            action2["action_id"],
            "owner-b",
            write=writer,
            gate_revalidate=broken_gate,
            now=self.clock,
        )
        self.assertEqual(result2["state"], "gate_rejected")
        self.assertEqual(writes, [])
        self.assertEqual(self.broker.get_request(rid2)["status"], "gate_rejected")

    def test_scope_or_args_mutation_and_account_mismatch_rejected_before_write(self):
        rid = self.make_request("reply", "511")
        action = self.make_action(request_id=rid, tweet_id="511")
        ledger = self.new_ledger()
        claimed = ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        self.assertIsNotNone(claimed)

        mutated = ledger.bind_args_and_begin_write(
            action["action_id"],
            "owner-a",
            claimed["lease_fencing_token"],
            claimed["version"],
            scope=action["scope"],
            args={"text": "Tampered text.", "tweet_id": "511"},
            account_id=action["account_id"],
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertEqual(mutated["state"], "gate_rejected")
        self.assertIsNone(mutated.get("write_started_at"))
        self.assertIsNone(
            ledger.claim_dispatch(action["action_id"], "owner-b", now=self.clock)
        )

        rid2 = self.make_request("reply", "512")
        action2 = self.make_action(request_id=rid2, tweet_id="512")
        writes = []
        result = ledger.dispatch_action(
            action2["action_id"],
            "owner-a",
            write=lambda a: writes.append(a) or {"status": 201, "headers": {}, "data": {"id": "1"}},
            gate_revalidate=lambda _a: True,
            scope=_scope_for(tweet_id="512", account_id="OTHER"),
            args=action2["args"],
            now=self.clock,
        )
        self.assertEqual(result["state"], "gate_rejected")
        self.assertEqual(writes, [])

        rid3 = self.make_request("reply", "513")
        action3 = self.make_action(request_id=rid3, tweet_id="513")
        claimed3 = ledger.claim_dispatch(action3["action_id"], "owner-a", now=self.clock)
        wrong_account = ledger.bind_args_and_begin_write(
            action3["action_id"],
            "owner-a",
            claimed3["lease_fencing_token"],
            claimed3["version"],
            scope=action3["scope"],
            args=action3["args"],
            account_id="12345",
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertEqual(wrong_account["state"], "gate_rejected")
        self.assertIsNone(wrong_account.get("write_started_at"))

    def test_stale_fence_and_version_cannot_bind_complete_or_overwrite(self):
        rid = self.make_request("reply", "601")
        action = self.make_action(request_id=rid, tweet_id="601")
        ledger = self.new_ledger()
        claimed = ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        token = claimed["lease_fencing_token"]
        version = claimed["version"]

        bad_version = ledger.bind_args_and_begin_write(
            action["action_id"],
            "owner-a",
            token,
            version + 99,
            scope=action["scope"],
            args=action["args"],
            account_id=action["account_id"],
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNone(bad_version)
        bad_token = ledger.bind_args_and_begin_write(
            action["action_id"],
            "owner-a",
            token + 500,
            version,
            scope=action["scope"],
            args=action["args"],
            account_id=action["account_id"],
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNone(bad_token)
        self.assertIsNone(ledger.get_action(action["action_id"]).get("write_started_at"))

        bound = ledger.bind_args_and_begin_write(
            action["action_id"],
            "owner-a",
            token,
            version,
            scope=action["scope"],
            args=action["args"],
            account_id=action["account_id"],
            gate_revalidator=lambda _a: True,
            now=self.clock,
        )
        self.assertIsNotNone(bound)
        self.assertIsNotNone(bound["write_started_at"])

        # Lease expires while the old owner is still alive/stale.
        self.clock += 10000
        stale_complete = ledger.complete_write(
            action["action_id"],
            "owner-a",
            token,
            version,
            {"status": 201, "headers": {}, "data": {"id": "7001"}},
            now=self.clock,
        )
        self.assertIsNone(stale_complete)
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "dispatching")
        self.clock += 10000
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        self.assertEqual(self.broker.get_request(rid)["status"], "unknown")

    def test_crash_after_write_started_reconciles_unknown_via_read_proof(self):
        rid = self.make_request("reply", "701")
        action = self.make_action(request_id=rid, tweet_id="701")
        ledger = self.new_ledger()
        write_ts = self.clock
        bound = self.bind_action(ledger, action, owner="owner-a")
        self.assertEqual(bound["write_started_at"], write_ts)
        # Simulate X success followed by a crash before complete_write persists.
        self.clock += 10000
        recovered = ledger.recover_expired(now=self.clock)
        self.assertIn(action["action_id"], {r["action_id"] for r in recovered})
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        self.assertEqual(self.broker.get_request(rid)["status"], "unknown")

        # Dispatchers cannot claim/retry unknown.
        self.assertIsNone(
            ledger.claim_dispatch(action["action_id"], "owner-b", now=self.clock)
        )
        self.assertIsNone(
            ledger.bind_args_and_begin_write(
                action["action_id"],
                "owner-a",
                bound["writer_fencing_token"] or bound["lease_fencing_token"],
                bound["version"],
                scope=action["scope"],
                args=action["args"],
                account_id=action["account_id"],
                gate_revalidator=lambda _a: True,
                now=self.clock,
            )
        )

        # Read-only proof: one exact bound reply -> posted, one write only.
        tweet = _reply_tweet("9001", stored, created_at=write_ts + 5)
        proof = xbot_outbound.evaluate_reply_proof(
            stored, [tweet], complete=True, errors=[], withheld=[], now=self.clock
        )
        self.assertEqual(proof["outcome"], "posted", proof)
        self.assertEqual(str(proof["post_id"]), "9001")
        rec = ledger.claim_reconcile(action["action_id"], "reconciler-a", now=self.clock)
        self.assertIsNotNone(rec)
        resolved = ledger.resolve_unknown(
            action["action_id"],
            "reconciler-a",
            rec["reconcile_fencing_token"],
            proof,
            now=self.clock,
        )
        self.assertEqual(resolved["state"], "posted")
        self.assertEqual(str(resolved["post_id"]), "9001")
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatched")
        self.assertIsNone(
            ledger.claim_dispatch(action["action_id"], "owner-c", now=self.clock)
        )

        # Separate crash whose read proof shows complete absence -> failed.
        rid2 = self.make_request("reply", "702")
        action2 = self.make_action(request_id=rid2, tweet_id="702")
        self.bind_action(ledger, action2, owner="owner-a")
        self.clock += 10000
        ledger.recover_expired(now=self.clock)
        stored2 = ledger.get_action(action2["action_id"])
        self.assertEqual(stored2["state"], "unknown")
        absent_proof = xbot_outbound.evaluate_reply_proof(
            stored2, [], complete=True, errors=[], withheld=[], now=self.clock
        )
        self.assertEqual(absent_proof["outcome"], "failed")
        rec2 = ledger.claim_reconcile(action2["action_id"], "reconciler-a", now=self.clock)
        resolved2 = ledger.resolve_unknown(
            action2["action_id"],
            "reconciler-a",
            rec2["reconcile_fencing_token"],
            absent_proof,
            now=self.clock,
        )
        self.assertEqual(resolved2["state"], "failed")
        self.assertIsNone(resolved2.get("post_id"))
        self.assertEqual(self.broker.get_request(rid2)["status"], "post_failed")

    def test_crash_before_write_started_is_failed_with_zero_x_calls(self):
        rid = self.make_request("reply", "801")
        action = self.make_action(request_id=rid, tweet_id="801")
        ledger = self.new_ledger()
        claimed = ledger.claim_dispatch(action["action_id"], "owner-a", now=self.clock)
        self.assertIsNotNone(claimed)
        self.assertIsNone(ledger.get_action(action["action_id"]).get("write_started_at"))
        writes = []
        self.clock += 10000
        recovered = ledger.recover_expired(now=self.clock)
        self.assertIn(action["action_id"], {r["action_id"] for r in recovered})
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "failed")
        self.assertEqual(self.broker.get_request(rid)["status"], "dispatch_failed")
        self.assertEqual(writes, [])
        # Never reset to approved; no replay.
        self.assertIsNone(
            ledger.claim_dispatch(action["action_id"], "owner-b", now=self.clock)
        )
        dispatched = ledger.dispatch_action(
            action["action_id"],
            "owner-b",
            write=lambda a: writes.append(a) or {"status": 201, "headers": {}, "data": {"id": "1"}},
            gate_revalidate=lambda _a: True,
            now=self.clock,
        )
        self.assertFalse(dispatched.get("dispatched"))
        self.assertEqual(writes, [])

    def test_reconcile_requires_its_own_unexpired_fence_and_never_writes_x(self):
        rid = self.make_request("reply", "811")
        action = self.make_action(request_id=rid, tweet_id="811")
        ledger = self.new_ledger()
        write_ts = self.clock
        self.bind_action(ledger, action, owner="owner-a")
        self.clock += 10000
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")

        rec1 = ledger.claim_reconcile(action["action_id"], "reconciler-1", now=self.clock)
        self.assertIsNotNone(rec1)
        self.assertIsNone(
            ledger.claim_reconcile(action["action_id"], "reconciler-2", now=self.clock)
        )
        self.clock += 10000
        rec2 = ledger.claim_reconcile(action["action_id"], "reconciler-2", now=self.clock)
        self.assertIsNotNone(rec2)
        self.assertNotEqual(
            rec1["reconcile_fencing_token"], rec2["reconcile_fencing_token"]
        )
        tweet = _reply_tweet("9101", stored, created_at=write_ts + 5)
        proof = xbot_outbound.evaluate_reply_proof(
            stored, [tweet], complete=True, errors=[], withheld=[], now=self.clock
        )
        stale = ledger.resolve_unknown(
            action["action_id"],
            "reconciler-1",
            rec1["reconcile_fencing_token"],
            proof,
            now=self.clock,
        )
        self.assertIsNone(stale)
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "unknown")
        resolved = ledger.resolve_unknown(
            action["action_id"],
            "reconciler-2",
            rec2["reconcile_fencing_token"],
            proof,
            now=self.clock,
        )
        self.assertEqual(resolved["state"], "posted")
        # A late stale resolver cannot overwrite the resolved action.
        late = ledger.resolve_unknown(
            action["action_id"],
            "reconciler-1",
            rec1["reconcile_fencing_token"],
            {"outcome": "failed"},
            now=self.clock,
        )
        self.assertIsNone(late)
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "posted")


class ClassificationAndAuditTest(OutboundTestBase):
    def test_status_and_transport_classification_matrix(self):
        classify = xbot_outbound.classify_write_result
        posted = classify(
            {"status": 201, "headers": {"x-request-id": "req-1"}, "data": {"id": "555"}},
            action_kind="mention_reply",
        )
        self.assertEqual(posted["state"], "posted")
        self.assertEqual(str(posted["post_id"]), "555")
        self.assertEqual(posted["x_request_id"], "req-1")

        for status in (400, 403, 404, 422):
            out = classify({"status": status, "headers": {}, "data": None})
            self.assertEqual(out["state"], "failed", status)
            self.assertTrue(out["error_class"])

        out_408 = classify({"status": 408, "headers": {}, "data": None})
        self.assertEqual(out_408["state"], "unknown")

        out_429 = classify(
            {
                "status": 429,
                "headers": {"Retry-After": "120", "x-request-id": "req-429"},
                "data": None,
            }
        )
        self.assertEqual(out_429["state"], "failed")
        self.assertEqual(out_429["error_class"], "rate_limited")
        self.assertEqual(out_429["retry_after"], 120)
        self.assertEqual(out_429["x_request_id"], "req-429")

        out_429_lower = classify(
            {
                "status": 429,
                "headers": {"retry-after": "75", "X-Request-Id": "req-lower"},
                "data": None,
            }
        )
        self.assertEqual(out_429_lower["state"], "failed")
        self.assertEqual(out_429_lower["retry_after"], 75)
        self.assertEqual(out_429_lower["x_request_id"], "req-lower")

        for status in (500, 502, 503, 504):
            out = classify(
                {"status": status, "headers": {"x-request-id": f"req-{status}"}, "data": None}
            )
            self.assertEqual(out["state"], "unknown", status)
            self.assertEqual(out["x_request_id"], f"req-{status}")

        for err in (
            {"error": "timed out", "error_type": "timeout"},
            {"error": "connection reset by peer", "error_type": "transport"},
            {"error": "the read operation timed out"},
        ):
            out = classify(err)
            self.assertEqual(out["state"], "unknown", err)
            self.assertTrue(out["error_class"])

        malformed = classify(
            {"status": 200, "headers": {"x-request-id": "req-bad"}, "data": {}}
        )
        self.assertEqual(malformed["state"], "unknown")
        self.assertTrue(malformed["error_class"])

        malformed_errors = classify(
            {"status": 200, "headers": {}, "data": {"errors": [{"title": "weird"}]}}
        )
        self.assertEqual(malformed_errors["state"], "unknown")

        like_ok = classify(
            {"status": 200, "headers": {}, "data": {"liked": True}},
            action_kind="like",
        )
        self.assertEqual(like_ok["state"], "posted")
        like_bad = classify(
            {"status": 200, "headers": {}, "data": {}},
            action_kind="like",
        )
        self.assertEqual(like_bad["state"], "unknown")
        unlike_ok = classify(
            {"status": 200, "headers": {}, "data": {"liked": False}},
            action_kind="unlike",
        )
        self.assertEqual(unlike_ok["state"], "posted")

    def test_429_retry_after_request_id_and_redacted_audit(self):
        rid = self.make_request("reply", "901")
        action = self.make_action(request_id=rid, tweet_id="901")
        ledger = self.new_ledger()
        self.bind_action(ledger, action, owner="owner-a")
        claimed = ledger.get_action(action["action_id"])
        secret_token = "supersecret-oauth-token-1234567890"
        secret_body = '{"access_token": "' + secret_token + '"}'
        completed = ledger.complete_write(
            action["action_id"],
            "owner-a",
            claimed["writer_fencing_token"] or claimed["lease_fencing_token"],
            claimed["version"],
            {
                "status": 429,
                "headers": {"Retry-After": "120", "x-request-id": "req-429-audit"},
                "data": None,
                "error": f"HTTP 429 Bearer {secret_token} body={secret_body}",
            },
            now=self.clock,
        )
        self.assertEqual(completed["state"], "failed")
        self.assertEqual(completed["error_class"], "rate_limited")
        self.assertEqual(completed["http_status"], 429)
        self.assertEqual(completed["retry_after"], 120)
        self.assertEqual(completed["x_request_id"], "req-429-audit")
        self.assertNotIn(secret_token, json.dumps(completed, sort_keys=True))
        self.assertIn("redact", json.dumps(completed, sort_keys=True).lower())

        events = ledger.events(action["action_id"])
        self.assertTrue(events)
        events_text = json.dumps(events, sort_keys=True)
        self.assertNotIn(secret_token, events_text)
        self.assertIn("rate_limited", events_text)
        self.assertIn("req-429-audit", events_text)
        self.assertIn("120", events_text)
        leaked = _scan_files_for_secret(self.td, secret_token)
        self.assertIsNone(leaked, f"secret persisted in {leaked}")

    def test_unknown_timeout_is_audited_with_request_id_and_no_retry(self):
        rid = self.make_request("reply", "902")
        action = self.make_action(request_id=rid, tweet_id="902")
        ledger = self.new_ledger()
        writes = []

        def timed_out_write(bound_action):
            writes.append(bound_action)
            return {
                "error": "timed out",
                "error_type": "timeout",
                "headers": {"x-request-id": "req-timeout"},
            }

        result = ledger.dispatch_action(
            action["action_id"],
            "owner-a",
            write=timed_out_write,
            gate_revalidate=lambda _a: True,
            now=self.clock,
        )
        self.assertEqual(result["state"], "unknown")
        self.assertEqual(len(writes), 1)
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        self.assertEqual(stored["x_request_id"], "req-timeout")
        events_text = json.dumps(ledger.events(action["action_id"]), sort_keys=True)
        self.assertIn("req-timeout", events_text)
        self.assertIn("timeout", events_text.lower())

        # Re-running dispatch never retries the write, even after lease expiry.
        self.clock += 10000
        ledger.recover_expired(now=self.clock)
        again = ledger.dispatch_action(
            action["action_id"],
            "owner-b",
            write=timed_out_write,
            gate_revalidate=lambda _a: True,
            now=self.clock,
        )
        self.assertFalse(again.get("dispatched"))
        self.assertEqual(len(writes), 1)
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "unknown")


class ProofRulesTest(OutboundTestBase):
    def _bound_reply_action(self, tweet_id="1001"):
        rid = self.make_request("reply", tweet_id)
        action = self.make_action(request_id=rid, tweet_id=tweet_id)
        ledger = self.new_ledger()
        bound = self.bind_action(ledger, action, owner="owner-a")
        return ledger, bound

    def _bound_like_action(self, tweet_id="2001", kind="like"):
        rid = self.make_request(kind, tweet_id)
        action = self.make_action(
            request_id=rid,
            action_kind=kind,
            tweet_id=tweet_id,
            args={"tweet_id": str(tweet_id)},
        )
        ledger = self.new_ledger()
        bound = self.bind_action(ledger, action, owner="owner-a")
        return ledger, bound

    def test_reply_proof_exact_binding_multiple_errors_and_partial_pagination(self):
        ledger, action = self._bound_reply_action("1011")
        write_ts = action["write_started_at"]
        now = write_ts + 300
        exact = _reply_tweet("5001", action, created_at=write_ts + 5)
        proof = xbot_outbound.evaluate_reply_proof(
            action, [exact], complete=True, errors=[], withheld=[], now=now
        )
        self.assertEqual(proof["outcome"], "posted")
        self.assertEqual(str(proof["post_id"]), "5001")

        # Wrong author, reply target, conversation, or time is not proof.
        wrong_author = dict(exact, author_id="123")
        wrong_target = dict(
            exact, referenced_tweets=[{"type": "replied_to", "id": "9999"}]
        )
        wrong_conversation = dict(exact, conversation_id="9999")
        too_old = dict(exact, created_at=_iso(write_ts - 7200))
        too_new = dict(exact, created_at=_iso(write_ts + 7200))
        for bad in (wrong_author, wrong_target, wrong_conversation, too_old, too_new):
            out = xbot_outbound.evaluate_reply_proof(
                action, [bad], complete=True, errors=[], withheld=[], now=now
            )
            self.assertEqual(out["outcome"], "failed", bad)

        # A matching identity/thread/time with different text is a near miss:
        # never prove absence when X may have rewritten a URL in the text.
        wrong_text = dict(exact, text="Modified final reply.")
        near_miss = xbot_outbound.evaluate_reply_proof(
            action, [wrong_text], complete=True, errors=[], withheld=[], now=now
        )
        self.assertEqual(near_miss["outcome"], "unknown", near_miss)
        self.assertEqual(near_miss["reason"], "near_miss_text_mismatch")
        self.assertEqual(near_miss["near_miss_count"], 1)

        # t.co-shortened tweet text matches via entities.urls expansion.
        url_rid = self.make_request("reply", "1012")
        url_action = self.make_action(
            request_id=url_rid,
            tweet_id="1012",
            text="See https://example.com/post",
        )
        url_action = self.bind_action(
            self.new_ledger(), url_action, owner="owner-a"
        )
        url_tweet = _reply_tweet(
            "5012",
            url_action,
            created_at=url_action["write_started_at"] + 5,
            text="See https://t.co/abc123",
        )
        url_tweet["entities"] = {
            "urls": [
                {
                    "url": "https://t.co/abc123",
                    "expanded_url": "https://example.com/post",
                }
            ]
        }
        expanded = xbot_outbound.evaluate_reply_proof(
            url_action,
            [url_tweet],
            complete=True,
            errors=[],
            withheld=[],
            now=url_action["write_started_at"] + 300,
        )
        self.assertEqual(expanded["outcome"], "posted", expanded)
        self.assertEqual(str(expanded["post_id"]), "5012")
        # Without entities the shortened text is a near miss, never absence.
        shortened = dict(url_tweet)
        shortened.pop("entities")
        unexpanded = xbot_outbound.evaluate_reply_proof(
            url_action,
            [shortened],
            complete=True,
            errors=[],
            withheld=[],
            now=url_action["write_started_at"] + 300,
        )
        self.assertEqual(unexpanded["outcome"], "unknown", unexpanded)

        # More than one exact match is ambiguous -> unknown.
        multi = xbot_outbound.evaluate_reply_proof(
            action,
            [exact, dict(exact, id="5002")],
            complete=True,
            errors=[],
            withheld=[],
            now=now,
        )
        self.assertEqual(multi["outcome"], "unknown")

        # Partial pagination, errors, or withheld data can never prove absence.
        for kwargs in (
            {"complete": False, "errors": [], "withheld": []},
            {"complete": True, "errors": [{"title": "rate limited"}], "withheld": []},
            {"complete": True, "errors": [], "withheld": [{"tweet_ids": ["5003"]}]},
        ):
            out = xbot_outbound.evaluate_reply_proof(action, [], now=now, **kwargs)
            self.assertEqual(out["outcome"], "unknown", kwargs)

        # Complete, error-free zero-match evidence proves the write did not land.
        absent = xbot_outbound.evaluate_reply_proof(
            action, [], complete=True, errors=[], withheld=[], now=now
        )
        self.assertEqual(absent["outcome"], "failed")
        self.assertIsNone(absent.get("post_id"))

    def test_like_proof_requires_complete_like_read_and_readable_target(self):
        action = self._bound_like_action("2011", "like")[1]
        now = action["write_started_at"] + 300
        liked = [{"id": "2011", "text": "x"}]
        full_scope = "tweet.read like.read users.read"

        found = xbot_outbound.evaluate_like_proof(
            action,
            liked,
            complete=True,
            scope=full_scope,
            target_readable=True,
            errors=[],
            now=now,
        )
        self.assertEqual(found["outcome"], "posted")

        absent = xbot_outbound.evaluate_like_proof(
            action,
            [],
            complete=True,
            scope=full_scope,
            target_readable=True,
            errors=[],
            now=now,
        )
        self.assertEqual(absent["outcome"], "failed")

        # Each required liked_tweets scope token, partial pagination, read error,
        # and unreadable target -> unknown.
        cases = [
            dict(complete=True, scope="tweet.read users.read", target_readable=True, errors=[]),
            dict(complete=True, scope="like.read users.read", target_readable=True, errors=[]),
            dict(complete=True, scope="tweet.read like.read", target_readable=True, errors=[]),
            dict(complete=True, scope=None, target_readable=True, errors=[]),
            dict(complete=False, scope=full_scope, target_readable=True, errors=[]),
            dict(complete=True, scope=full_scope, target_readable=True, errors=[{"status": 403}]),
            dict(complete=True, scope=full_scope, target_readable=False, errors=[]),
        ]
        for kwargs in cases:
            out = xbot_outbound.evaluate_like_proof(action, [], now=now, **kwargs)
            self.assertEqual(out["outcome"], "unknown", kwargs)

        # Target present but list scope incomplete: still cannot trust/confirm safely.
        partial_found = xbot_outbound.evaluate_like_proof(
            action,
            liked,
            complete=False,
            scope=full_scope,
            target_readable=True,
            errors=[],
            now=now,
        )
        self.assertEqual(partial_found["outcome"], "unknown")

    def test_unlike_proof_present_failed_absent_posted_else_unknown(self):
        action = self._bound_like_action("2022", "unlike")[1]
        now = action["write_started_at"] + 300
        full_scope = "tweet.read like.read users.read"

        still_present = xbot_outbound.evaluate_unlike_proof(
            action,
            [{"id": "2022"}],
            complete=True,
            scope=full_scope,
            target_readable=True,
            errors=[],
            now=now,
        )
        self.assertEqual(still_present["outcome"], "failed")

        removed = xbot_outbound.evaluate_unlike_proof(
            action,
            [],
            complete=True,
            scope=full_scope,
            target_readable=True,
            errors=[],
            now=now,
        )
        self.assertEqual(removed["outcome"], "posted")

        for kwargs in (
            dict(complete=True, scope="tweet.read users.read", target_readable=True, errors=[]),
            dict(complete=True, scope="like.read users.read", target_readable=True, errors=[]),
            dict(complete=True, scope="tweet.read like.read", target_readable=True, errors=[]),
            dict(complete=False, scope=full_scope, target_readable=True, errors=[]),
            dict(complete=True, scope=full_scope, target_readable=True, errors=[{"status": 403}]),
            dict(complete=True, scope=full_scope, target_readable=False, errors=[]),
        ):
            out = xbot_outbound.evaluate_unlike_proof(action, [], now=now, **kwargs)
            self.assertEqual(out["outcome"], "unknown", kwargs)

    def test_resolve_unknown_does_not_transition_on_unknown_proof_or_non_unknown_state(self):
        ledger, action = self._bound_reply_action("1031")
        self.clock += 10000
        ledger.recover_expired(now=self.clock)
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(stored["state"], "unknown")
        rec = ledger.claim_reconcile(action["action_id"], "reconciler", now=self.clock)
        unchanged = ledger.resolve_unknown(
            action["action_id"],
            "reconciler",
            rec["reconcile_fencing_token"],
            {"outcome": "unknown", "reason": "partial_pagination"},
            now=self.clock,
        )
        self.assertIsNone(unchanged)
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "unknown")

        # Resolve with a complete proof, then resolve again: terminal never changes.
        proof = xbot_outbound.evaluate_reply_proof(
            stored,
            [_reply_tweet("5101", stored)],
            complete=True,
            errors=[],
            withheld=[],
            now=self.clock,
        )
        resolved = ledger.resolve_unknown(
            action["action_id"],
            "reconciler",
            rec["reconcile_fencing_token"],
            proof,
            now=self.clock,
        )
        self.assertEqual(resolved["state"], "posted")
        again = ledger.resolve_unknown(
            action["action_id"],
            "reconciler",
            rec["reconcile_fencing_token"],
            {"outcome": "failed"},
            now=self.clock,
        )
        self.assertIsNone(again)
        self.assertEqual(ledger.get_action(action["action_id"])["state"], "posted")


class LikeUndoConcurrencyTest(OutboundTestBase):
    def test_concurrent_duplicate_like_claim_and_dispatch_one_write(self):
        rid = self.make_request("like", "3011")
        action = self.make_action(
            request_id=rid,
            action_kind="like",
            tweet_id="3011",
            args={"tweet_id": "3011"},
        )
        writes = []
        lock = threading.Lock()
        barrier2 = threading.Barrier(2)
        results = []

        def dispatcher(owner):
            ledger = self.new_ledger()

            def write(bound):
                with lock:
                    writes.append((owner, bound["action_id"]))
                return {"status": 200, "headers": {}, "data": {"liked": True}}

            barrier2.wait(timeout=5)
            res = ledger.dispatch_action(
                action["action_id"],
                owner,
                write=write,
                gate_revalidate=lambda _a: True,
                now=self.clock,
            )
            with lock:
                results.append((owner, res))

        threads = [
            threading.Thread(target=dispatcher, args=(f"owner-{i}",)) for i in range(2)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(len(writes), 1, writes)
        self.assertEqual(sum(1 for _owner, res in results if res.get("dispatched")), 1)
        self.assertEqual(self.new_ledger().get_action(action["action_id"])["state"], "posted")

    def test_concurrent_duplicate_undo_one_delete_and_never_replays(self):
        action = self.make_action(
            action_kind="unlike",
            action_source="operator_undo",
            request_id=None,
            tweet_id="3022",
            claim_key="unlike:999:3022",
            args={"tweet_id": "3022"},
        )
        self.assertEqual(action["state"], "approved")
        # Concurrent duplicate undo claim-key creation yields one durable action.
        barrier0 = threading.Barrier(2)
        created = []
        create_errors = []
        lock = threading.Lock()

        def creator(_i):
            ledger = self.new_ledger()
            try:
                barrier0.wait(timeout=5)
                item = ledger.create_action(
                    action_kind="unlike",
                    action_source="operator_undo",
                    request_id=None,
                    account_id="999",
                    claim_key="unlike:999:3022",
                    target_tweet_id="3022",
                    author_id="42",
                    author_username="alice",
                    conversation_id="3022",
                    scope=_scope_for(tweet_id="3022"),
                    args={"tweet_id": "3022"},
                    now=self.clock,
                )
            except Exception as exc:  # noqa: BLE001
                with lock:
                    create_errors.append(exc)
                return
            with lock:
                created.append(item)

        cthreads = [threading.Thread(target=creator, args=(i,)) for i in range(2)]
        for t in cthreads:
            t.start()
        for t in cthreads:
            t.join(10)
        self.assertEqual(create_errors, [])
        self.assertEqual(len(created), 2)
        self.assertEqual(len({item["action_id"] for item in created}), 1)
        self.assertEqual(created[0]["action_id"], action["action_id"])
        self.assertEqual(sum(1 for item in created if item.get("created")), 0)

        writes = []
        barrier = threading.Barrier(2)
        results = []
        lock = threading.Lock()

        def dispatcher(owner):
            ledger = self.new_ledger()

            def write(bound):
                with lock:
                    writes.append((owner, bound["action_kind"]))
                return {"status": 200, "headers": {}, "data": {"liked": False}}

            barrier.wait(timeout=5)
            res = ledger.dispatch_action(
                action["action_id"],
                owner,
                write=write,
                gate_revalidate=lambda _a: True,
                now=self.clock,
            )
            with lock:
                results.append((owner, res))

        threads = [
            threading.Thread(target=dispatcher, args=(f"owner-{i}",)) for i in range(2)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join(10)
        self.assertEqual(len(writes), 1, writes)
        self.assertEqual(writes[0][1], "unlike")
        self.assertEqual(sum(1 for _owner, res in results if res.get("dispatched")), 1)
        self.assertEqual(
            self.new_ledger().get_action(action["action_id"])["state"], "posted"
        )
        # A duplicate operator_undo with the same claim key is idempotent, not a new action.
        dup = self.make_action(
            action_kind="unlike",
            action_source="operator_undo",
            request_id=None,
            tweet_id="3022",
            claim_key="unlike:999:3022",
            args={"tweet_id": "3022"},
        )
        self.assertFalse(dup.get("created", True))
        self.assertEqual(dup["action_id"], action["action_id"])
        extra = self.new_ledger().dispatch_action(
            action["action_id"],
            "owner-late",
            write=lambda a: writes.append(("late", a["action_kind"])),
            gate_revalidate=lambda _a: True,
            now=self.clock,
        )
        self.assertFalse(extra.get("dispatched"))
        self.assertEqual(len(writes), 1)


class MigrationProfileAndFinalOnlyTest(OutboundTestBase):
    def test_final_only_public_write_no_notice_or_interim_by_reconcile(self):
        rid = self.make_request("reply", "4101")
        action = self.make_action(request_id=rid, tweet_id="4101", text="Only the final answer.")
        ledger = self.new_ledger()
        writes = []

        def writer(bound):
            writes.append(bound)
            return {"status": 201, "headers": {"x-request-id": "req-final"}, "data": {"id": "6101"}}

        result = ledger.dispatch_action(
            action["action_id"],
            "owner-a",
            write=writer,
            gate_revalidate=lambda _a: True,
            now=self.clock,
        )
        self.assertEqual(result["state"], "posted")
        self.assertTrue(result.get("dispatched"))
        self.assertEqual(len(writes), 1)
        sent = writes[0]
        self.assertEqual(sent["action_kind"], "mention_reply")
        self.assertEqual(sent["args"]["text"], "Only the final answer.")
        # The action stores exactly one public post id and no interim/notice text.
        stored = ledger.get_action(action["action_id"])
        self.assertEqual(str(stored["post_id"]), "6101")
        text = json.dumps(stored, sort_keys=True).lower()
        for forbidden in ("interim", "progress update", "approval prompt", "timeout notice"):
            self.assertNotIn(forbidden, text)
        # Posting a terminal action again never produces a second public write.
        self.clock += 100
        again = ledger.dispatch_action(
            action["action_id"],
            "owner-b",
            write=writer,
            gate_revalidate=lambda _a: True,
            now=self.clock,
        )
        self.assertFalse(again.get("dispatched"))
        self.assertEqual(len(writes), 1)

    def test_profile_isolation_and_copied_database_fails_closed(self):
        dir_a = tempfile.mkdtemp(prefix="xbot-outbound-a-")
        dir_b = tempfile.mkdtemp(prefix="xbot-outbound-b-")
        try:
            ledger_a = xbot_outbound.OutboundLedger(
                state_dir=dir_a, now=lambda: self.clock
            )
            ledger_b = xbot_outbound.OutboundLedger(
                state_dir=dir_b, now=lambda: self.clock
            )
            action = ledger_a.create_action(
                action_kind="unlike",
                action_source="operator_undo",
                request_id=None,
                account_id="999",
                claim_key="unlike:999:4201",
                target_tweet_id="4201",
                author_id="42",
                author_username="alice",
                conversation_id="4201",
                scope=_scope_for(tweet_id="4201"),
                args={"tweet_id": "4201"},
                now=self.clock,
            )
            self.assertIsNotNone(ledger_a.get_action(action["action_id"]))
            self.assertIsNone(ledger_b.get_action(action["action_id"]))
            # Same claim key is free in another profile.
            other = ledger_b.create_action(
                action_kind="unlike",
                action_source="operator_undo",
                request_id=None,
                account_id="999",
                claim_key="unlike:999:4201",
                target_tweet_id="4201",
                author_id="42",
                author_username="alice",
                conversation_id="4201",
                scope=_scope_for(tweet_id="4201"),
                args={"tweet_id": "4201"},
                now=self.clock,
            )
            self.assertTrue(other.get("created"))

            # Copying the SQLite ledger to another profile path must fail closed.
            copy_dir = tempfile.mkdtemp(prefix="xbot-outbound-copy-")
            try:
                for name in os.listdir(dir_a):
                    src = os.path.join(dir_a, name)
                    if os.path.isfile(src) and name.startswith("xbot.sqlite3"):
                        shutil.copy2(src, os.path.join(copy_dir, name))
                with self.assertRaises(Exception):
                    copied = xbot_outbound.OutboundLedger(
                        state_dir=copy_dir, now=lambda: self.clock
                    )
                    copied.get_action(action["action_id"])
            finally:
                shutil.rmtree(copy_dir, ignore_errors=True)
        finally:
            shutil.rmtree(dir_a, ignore_errors=True)
            shutil.rmtree(dir_b, ignore_errors=True)

    def test_legacy_migration_backfills_only_approved_dispatchable_actions(self):
        td = tempfile.mkdtemp(prefix="xbot-outbound-migration-")
        try:
            legacy = os.path.join(td, "approvals.sqlite3")
            conn = sqlite3.connect(legacy)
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
                        error TEXT NOT NULL DEFAULT ''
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
                rows = [
                    ("r-reply-ok", "reply", "approved", "4301"),
                    ("r-like-ok", "like", "approved", "4302"),
                    ("r-dispatched", "reply", "dispatched", "4303"),
                    ("r-denied", "reply", "denied", "4304"),
                    ("r-expired", "reply", "expired", "4305"),
                    ("r-pending", "reply", "pending_delivery", "4306"),
                    ("r-tool-ok", "tool", "approved", "4307"),
                    ("r-legacy-dispatching", "reply", "dispatching", "4308"),
                    ("r-post-failed", "like", "post_failed", "4309"),
                ]
                for rid, kind, status, tweet_id in rows:
                    conn.execute(
                        "INSERT INTO requests(request_id, kind, status, tweet_id,"
                        " event_uuid, author_id, author_username, conversation_id,"
                        " trigger, created_at, expires_at, decided_at, decided_action,"
                        " decided_by_platform, decided_by_user_id, decided_by_chat_id,"
                        " dispatch_result)"
                        " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (
                            rid,
                            kind,
                            status,
                            tweet_id,
                            f"evt-{tweet_id}" if kind == "reply" else "",
                            "42",
                            "alice",
                            tweet_id,
                            "poll",
                            1700000000,
                            1700003600,
                            1700000100,
                            "approve" if status in ("approved", "dispatched", "dispatching") else None,
                            "matrix",
                            "@op:s",
                            "!room:s",
                            status,
                        ),
                    )
                conn.commit()
            finally:
                conn.close()

            ledger = xbot_outbound.OutboundLedger(
                state_dir=td, now=lambda: 1700000200
            )
            actions = ledger.list_actions()
            by_request = {a["request_id"]: a for a in actions}
            self.assertEqual(set(by_request), {"r-reply-ok", "r-like-ok"})
            self.assertEqual(by_request["r-reply-ok"]["action_kind"], "mention_reply")
            self.assertEqual(by_request["r-like-ok"]["action_kind"], "like")
            for action in actions:
                self.assertEqual(action["state"], "approved")
                self.assertNotEqual(action["claim_key"], "")
                self.assertNotEqual(action["request_id"], "")
            # Legacy dispatching never becomes a dispatchable approved action.
            self.assertNotIn("r-legacy-dispatching", by_request)
            self.assertNotIn("r-tool-ok", by_request)
        finally:
            shutil.rmtree(td, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
