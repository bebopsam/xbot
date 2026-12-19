"""Security regressions for numeric-ID-authoritative X reply admission (#69)."""
import json
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

import xbot_allowlist
import xbot_approval
import xbot_dispatch
import xbot_events
import xbot_ingress
import xbot_outbound
import xbot_store
import xbot_stream
import xbot_tools
import xbot_worker
import xbot_xapi


class _HttpError(Exception):
    def __init__(self, status):
        self.status = status
        super().__init__(f"HTTP {status}")


class AllowlistAuthorityTests(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.env = {
            "HOME": self.td,
            "HERMES_HOME": self.td,
            "XBOT_STATE_DIR": os.path.join(self.td, "state"),
            "XBOT_DRY_RUN": "0",
            "XBOT_USER_ID": "999",
            "XBOT_BOT_USERNAME": "testbot",
        }

    def tearDown(self):
        self._td.cleanup()

    def _env(self, **extra):
        env = dict(self.env)
        env.update(extra)
        return patch.dict(os.environ, env, clear=True)

    def _cfg(self, ids, **extra):
        cfg = {
            "dry_run": True,
            "allowlist": list(ids),
            "allowlist_ids": list(ids),
            "allowlist_handles": ["alice"],
            "allowlist_generation": 1,
            "max_day": 20,
            "max_user_day": 1,
        }
        cfg.update(extra)
        return cfg

    def _event(self, tweet_id, author_id, username=None, text="@testbot hi"):
        users = []
        if username is not None:
            users.append({"id": str(author_id), "username": username})
        return xbot_events.normalize_event(
            {
                "data": {
                    "event_type": "post.mention.create",
                    "event_uuid": f"evt-{tweet_id}",
                    "payload": {
                        "id": str(tweet_id),
                        "author_id": str(author_id),
                        "conversation_id": str(tweet_id),
                        "text": text,
                        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                    },
                    "includes": {"users": users},
                }
            }
        )

    def test_handle_resolution_cached_once_with_provenance_and_restart_reuse(self):
        with self._env(XBOT_ALLOWLIST="@Alice"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            return_value={"data": {"id": "42", "username": "alice"}},
        ) as lookup:
            cfg1 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg1["allowlist_ids"], ["42"])
            self.assertEqual(lookup.call_count, 1)
            row = xbot_store.open_store(
                profile_home=self.td
            ).get_allowlist_resolution("alice")
            self.assertIsNotNone(row)
            row = row or {}
            self.assertEqual(row["user_id"], "42")
            self.assertEqual(row["status"], "resolved")
            self.assertEqual(row["source"], xbot_allowlist.RESOLVED_SOURCE)
            self.assertEqual(row["added_by"], xbot_allowlist.ADDED_BY)
            self.assertGreater(row["resolved_at"], 0)
            cfg2 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg2["allowlist_ids"], ["42"])
            self.assertEqual(lookup.call_count, 1)
            xbot_store.open_store(
                profile_home=self.td
            ).invalidate_allowlist_resolution("alice")
            cfg3 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg3["allowlist_ids"], ["42"])
            self.assertEqual(lookup.call_count, 2)

    def test_resolution_429_timeout_and_unresolved_fail_closed_with_bounded_cache(self):
        with self._env(XBOT_ALLOWLIST="ghost,slow"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            side_effect=[_HttpError(429), TimeoutError("timed out")],
        ) as lookup:
            cfg = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg["allowlist_ids"], [])
            self.assertEqual(lookup.call_count, 2)
            reasons = {
                item["input"]: item["reason"]
                for item in cfg["allowlist_unresolved"]
            }
            self.assertEqual(reasons.get("ghost"), "rate_limited")
            self.assertEqual(reasons.get("slow"), "timeout")
            # Failed lookups are cached across immediate restarts (no second lookup).
            cfg_again = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg_again["allowlist_ids"], [])
            self.assertEqual(lookup.call_count, 2)
            # A handle-only config can never admit an event with that username.
            event = self._event("300", "99", "ghost")
            ok, reason = xbot_events.is_actionable(event, cfg)
            self.assertFalse(ok)
            self.assertEqual(reason, "author not allowlisted")

    def test_handle_rename_impersonation_is_refused(self):
        cfg = self._cfg(["42"])
        # Attacker renamed to the allowlisted handle but has a different immutable ID.
        event = self._event("301", "99", "alice")
        ok, reason = xbot_events.is_actionable(event, cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "author not allowlisted")
        with self._env():
            store = xbot_store.open_store(profile_home=self.td)
            with patch.object(xbot_events.xbot_worker, "generate_reply", return_value="nope"), patch.object(
                xbot_xapi, "post_tweet"
            ) as post:
                result = xbot_events.handle_event(
                    event, cfg, store=store, profile_home=self.td
                )
            self.assertFalse(result["handled"])
            self.assertEqual(result["reason"], "author not allowlisted")
            post.assert_not_called()
            self.assertEqual(store.reply_status("301"), "")

    def test_allowlisted_id_with_renamed_username_is_admitted_and_caps_bind_id(self):
        cfg = self._cfg(["42"])
        # Same ID, brand-new handle: admission remains on ID and handle is display only.
        event = self._event("302", "42", "brand_new_handle")
        ok, reason = xbot_events.is_actionable(event, cfg)
        self.assertTrue(ok, reason)
        with self._env():
            store = xbot_store.open_store(profile_home=self.td)
            store.publish_allowlist_snapshot(["42"], ["alice"], [], source="test", now=1000)
            generation = store.get_allowlist_generation()
            live_cfg = self._cfg(
                ["42"], allowlist_generation=generation, dry_run=False
            )
            with patch.object(
                xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(xbot_events.xbot_worker, "generate_reply", return_value="hello"), patch.object(
                xbot_xapi, "post_tweet", return_value={"data": {"id": "602"}}
            ) as post:
                result = xbot_events.handle_event(
                    event,
                    live_cfg,
                    store=store,
                    profile_home=self.td,
                    now=1000,
                    deliver=True,
                )
            self.assertTrue(result["handled"], result)
            self.assertTrue(result["posted"])
            self.assertEqual(post.call_count, 1)
            claim_row = store.get_reply_claim("302")
            self.assertIsNotNone(claim_row)
            claim_row = claim_row or {}
            self.assertEqual(claim_row["author_id"], "42")
            self.assertEqual(claim_row["author"], "brand_new_handle")
            day = xbot_store.utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "42", day), 1)
            self.assertEqual(store.usage_count("reply", "brand_new_handle", day), 0)

    def test_missing_includes_users_valid_id_admitted_and_bad_id_refused(self):
        cfg = self._cfg(["42"])
        allowed = self._event("303", "42", username=None)
        ok, reason = xbot_events.is_actionable(allowed, cfg)
        self.assertTrue(ok, reason)
        refused = self._event("304", "99", username=None)
        ok, reason = xbot_events.is_actionable(refused, cfg)
        self.assertFalse(ok)
        self.assertEqual(reason, "author not allowlisted")
        for event in (allowed, refused):
            self.assertEqual(event["author_username"], "")
        # Valid ID without a resolvable username still admits through handle_event.
        with self._env():
            store = xbot_store.open_store(profile_home=self.td)
            store.publish_allowlist_snapshot(["42"], [], [], source="test", now=1000)
            live_cfg = self._cfg(
                ["42"], allowlist_generation=store.get_allowlist_generation(), dry_run=True
            )
            with patch.object(
                xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(xbot_events.xbot_worker, "generate_reply", return_value="hello"):
                result = xbot_events.handle_event(
                    allowed,
                    live_cfg,
                    store=store,
                    profile_home=self.td,
                    now=1000,
                )
            self.assertTrue(result["handled"], result)

    def test_confusable_zero_width_and_case_handles_cannot_affect_admission(self):
        cfg = self._cfg(["42"])
        for label in ("ALICE", "аlice", "ali\u200bce", "ａlice"):
            event = self._event("305", "43", label)
            ok, reason = xbot_events.is_actionable(event, cfg)
            self.assertFalse(ok, label)
            self.assertEqual(reason, "author not allowlisted")
        entries = xbot_allowlist.parse_entries("ALICE,аlice,ali\u200bce,ａlice")
        kinds = {(item["kind"], item["value"] or item["raw"]) for item in entries}
        self.assertIn(("handle", "alice"), kinds)
        self.assertTrue(any(kind == "invalid" for kind, _ in kinds))
        with self._env(XBOT_ALLOWLIST="ALICE"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            return_value={"data": {"id": "42", "username": "alice"}},
        ) as lookup:
            cfg_resolved = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg_resolved["allowlist_ids"], ["42"])
            self.assertEqual(lookup.call_args.args[0], "alice")
        with self._env(
            XBOT_ALLOWLIST="ali\u200bce"
        ), patch.object(xbot_xapi, "get_user_by_username") as lookup:
            cfg_invalid = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg_invalid["allowlist_ids"], [])
            lookup.assert_not_called()


    def _summoned_fetch(self, tweet_id):
        tid = str(tweet_id)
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

    def test_revocation_generation_fence_rejects_inflight_reply_terminal(self):
        with self._env():
            store = xbot_store.open_store(profile_home=self.td)
            store.publish_allowlist_snapshot(["42"], ["alice"], [], source="test", now=1000)
            old_gen = store.get_allowlist_generation()
            old_cfg = self._cfg(["42"], allowlist_generation=old_gen, dry_run=False)
            event = self._event("306", "42", "alice")
            self.assertTrue(xbot_events.is_actionable(event, old_cfg)[0])
            revoked = store.revoke_allowlist_ids(["42"], source="test", now=1001)
            self.assertGreater(revoked["generation"], old_gen)
            self.assertEqual(revoked["ids"], [])
            with patch.object(
                xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value="hello"
            ), patch.object(xbot_xapi, "post_tweet") as post:
                result = xbot_events.handle_event(
                    event,
                    old_cfg,
                    store=store,
                    profile_home=self.td,
                    now=1001,
                    deliver=True,
                )
            self.assertFalse(result["handled"])
            self.assertTrue(result.get("gate_rejected"))
            self.assertIn("allowlist changed", result["reason"])
            post.assert_not_called()
            self.assertEqual(store.reply_status("306"), "")
            # Shared dispatch path also fails closed with terminal gate_rejected.
            with patch.object(
                xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
            ):
                out = xbot_dispatch.deliver_protected_reply(
                    "hello",
                    target="306",
                    cfg=old_cfg,
                    store=store,
                    author="alice",
                    author_id="42",
                )
            self.assertEqual(out["outcome"], "gate_rejected")
            self.assertEqual(out["status"], "gate_rejected")
            post.assert_not_called()

    def test_concurrent_snapshot_reads_are_complete_and_generation_monotonic(self):
        store = xbot_store.open_store(profile_home=self.td)
        store.publish_allowlist_snapshot(["42"], ["alice"], [], source="test", now=1000)
        errors = []
        seen = []

        def writer():
            try:
                for index in range(20):
                    ids = ["42"] if index % 2 == 0 else ["43"]
                    store.publish_allowlist_snapshot(
                        ids, ["alice"], [], source="test", now=1000 + index
                    )
            except Exception as exc:  # noqa: BLE001 # pragma: no cover - recorded below
                errors.append(exc)

        def reader():
            try:
                last = 0
                for _ in range(100):
                    snap = store.get_allowlist_snapshot()
                    if snap["ids"] not in (["42"], ["43"]):
                        errors.append(AssertionError(f"partial snapshot: {snap}"))
                    gen = int(snap["generation"])
                    if gen < last:
                        errors.append(AssertionError("generation moved backwards"))
                    last = gen
                    seen.append(gen)
            except Exception as exc:  # noqa: BLE001 # pragma: no cover - recorded below
                errors.append(exc)

        threads = [
            threading.Thread(target=writer),
            threading.Thread(target=reader),
            threading.Thread(target=reader),
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertEqual(errors, [])
        self.assertTrue(seen)
        self.assertGreaterEqual(max(seen), 1)

    def test_claim_fence_rejects_revocation_between_precheck_and_claim(self):
        store = xbot_store.open_store(profile_home=self.td, now=lambda: 1000)
        store.publish_allowlist_snapshot(["42"], ["alice"], [], source="test", now=1000)
        gen1 = store.get_allowlist_generation()
        revoked = store.revoke_allowlist_ids(["42"], source="test", now=1001)
        gen2 = revoked["generation"]
        self.assertGreater(gen2, gen1)
        self.assertEqual(revoked["ids"], [])
        self.assertEqual(store.list_allowlist_revocations(), ["42"])
        # Reviewer reproduction: stale generation on insert used to succeed.
        ok, reason = store.ensure_send_claim(
            "999",
            author="alice",
            author_id="42",
            allowlist_generation=gen1,
            max_day=10,
            max_user_day=5,
            now=1002,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "allowlist_changed")
        self.assertIsNone(store.get_reply_claim("999"))
        # Correct generation but revoked ID is also refused by membership.
        ok, reason = store.ensure_send_claim(
            "998",
            author="alice",
            author_id="42",
            allowlist_generation=gen2,
            max_day=10,
            max_user_day=5,
            now=1002,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "author_not_allowlisted")
        self.assertIsNone(store.get_reply_claim("998"))
        # A re-published allowed snapshot requires the exact current generation.
        store.clear_allowlist_revocations(["42"], now=1003)
        gen3 = store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test", now=1004
        )["generation"]
        self.assertGreater(gen3, gen2)
        ok, reason = store.ensure_send_claim(
            "997",
            author="alice",
            author_id="42",
            allowlist_generation=gen2,
            max_day=10,
            max_user_day=5,
            now=1005,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "allowlist_changed")
        ok, reason = store.ensure_send_claim(
            "996",
            author="alice",
            author_id="42",
            allowlist_generation=gen3,
            max_day=10,
            max_user_day=5,
            now=1005,
        )
        self.assertTrue(ok, reason)
        # claim_mention and claim_operator_reply enforce the same fence.
        claim = store.claim_mention(
            "995",
            author="alice",
            author_id="43",
            allowlist_generation=gen3,
            now=1006,
        )
        self.assertFalse(claim.ok)
        self.assertEqual(claim.reason, "author_not_allowlisted")
        op_reason = store.claim_operator_reply(
            "994",
            author="alice",
            author_id="42",
            request_id="req-race",
            allowlist_generation=gen2,
            now=1006,
        )
        self.assertEqual(op_reason, "allowlist_changed")

    def test_numeric_config_plus_cached_handle_revoked_clears_display_and_snapshot(self):
        with self._env(XBOT_ALLOWLIST="@alice"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            return_value={"data": {"id": "42", "username": "alice"}},
        ):
            cfg1 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg1["allowlist_ids"], ["42"])
            self.assertEqual(cfg1["allowlist_handles"], ["alice"])
            store = xbot_store.open_store(profile_home=self.td)
        revoked = store.revoke_allowlist_ids(["42"], source="manual")
        self.assertEqual(revoked["ids"], [])
        self.assertEqual(revoked["handles"], [])
        self.assertEqual(store.get_allowlist_snapshot()["handles"], [])
        # Explicitly publishing a handle linked to a revoked resolution row
        # still filters it out of the authoritative snapshot.
        published = store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test"
        )
        self.assertEqual(published["ids"], [])
        self.assertEqual(published["handles"], [])
        with self._env(XBOT_ALLOWLIST="42"):
            cfg2 = xbot_worker.load_config(profile_home=self.td)
            preview_cfg = xbot_worker.load_config(
                profile_home=self.td, resolve=False, persist=False
            )
        self.assertEqual(cfg2["allowlist_ids"], [])
        self.assertEqual(cfg2["allowlist_handles"], [])
        self.assertEqual(preview_cfg["allowlist_ids"], [])
        self.assertEqual(preview_cfg["allowlist_handles"], [])
        snapshot = store.get_allowlist_snapshot()
        self.assertEqual(snapshot["ids"], [])
        self.assertEqual(snapshot["handles"], [])

    def test_revocation_lookup_failure_fails_closed_for_config_doctor_and_preview(self):
        with self._env(XBOT_ALLOWLIST="42"):
            store = xbot_store.open_store(profile_home=self.td)
            store.publish_allowlist_snapshot(
                ["42"], ["alice"], [], source="test"
            )
            with patch.object(
                xbot_store.SqliteStore,
                "list_allowlist_revocations",
                side_effect=RuntimeError("revocation store unavailable"),
            ):
                with self.assertRaises(xbot_store.StoreError):
                    xbot_allowlist.resolve_entries(
                        xbot_allowlist.parse_entries("42"),
                        store=store,
                        resolve=False,
                    )
                cfg = xbot_worker.load_config(
                    profile_home=self.td, resolve=False, persist=False
                )
                doctor = json.loads(xbot_tools._tool_doctor(_profile_home=self.td))
                preview = json.loads(
                    xbot_tools._tool_process_event(
                        {"event": {
                            "data": {
                                "event_type": "post.mention.create",
                                "event_uuid": "evt-preview-revocation-error",
                                "payload": {
                                    "id": "841",
                                    "author_id": "42",
                                    "conversation_id": "841",
                                    "text": "@testbot hi",
                                    "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                                },
                                "includes": {
                                    "users": [{"id": "42", "username": "alice"}]
                                },
                            }
                        }},
                        _profile_home=self.td,
                    )
                )
        self.assertEqual(cfg["allowlist_ids"], [])
        self.assertEqual(cfg["allowlist_handles"], [])
        self.assertTrue(cfg["allowlist_unresolved"])
        self.assertEqual(doctor["allowlist_ids"], [])
        self.assertEqual(doctor["allowlist_handles"], [])
        self.assertTrue(
            any(
                "allowlist_unresolved_entries" in item
                for item in (doctor.get("warnings") or [])
            )
        )
        self.assertFalse(preview["actionable"])

    def test_reload_config_after_revoke_does_not_republish_tombstoned_id(self):
        with self._env(XBOT_ALLOWLIST="@alice"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            return_value={"data": {"id": "42", "username": "alice"}},
        ) as lookup:
            cfg1 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg1["allowlist_ids"], ["42"])
            self.assertEqual(lookup.call_count, 1)
            store = xbot_store.open_store(profile_home=self.td)
            revoked = store.revoke_allowlist_ids(["42"], source="manual")
            self.assertEqual(revoked["ids"], [])
            gen_revoked = revoked["generation"]
            cfg2 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg2["allowlist_ids"], [])
            self.assertEqual(cfg2["allowlist_generation"], gen_revoked)
            self.assertEqual(lookup.call_count, 1)
            self.assertEqual(store.list_allowlist_revocations(), ["42"])
            self.assertTrue(cfg2["allowlist_unresolved"])
            self.assertTrue(
                all(
                    item.get("reason") == "revoked"
                    and item.get("status") == "unresolved"
                    for item in cfg2["allowlist_entries"]
                    if item.get("user_id") == "42"
                )
            )
            preview_cfg = xbot_worker.load_config(
                profile_home=self.td, resolve=False, persist=False
            )
            self.assertEqual(preview_cfg["allowlist_ids"], [])
            self.assertEqual(preview_cfg["allowlist_handles"], [])
            self.assertTrue(preview_cfg["allowlist_unresolved"])
            preview = json.loads(
                xbot_tools._tool_process_event(
                    {"event": {
                        "data": {
                            "event_type": "post.mention.create",
                            "event_uuid": "evt-preview-revoked",
                            "payload": {
                                "id": "840",
                                "author_id": "42",
                                "conversation_id": "840",
                                "text": "@testbot hi",
                                "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                            },
                            "includes": {
                                "users": [{"id": "42", "username": "alice"}]
                            },
                        }
                    }},
                    _profile_home=self.td,
                )
            )
            self.assertFalse(preview["actionable"])
            # Numeric config input is also prevented from re-adding the tombstone.
            with self._env(XBOT_ALLOWLIST="42"):
                cfg3 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg3["allowlist_ids"], [])
            self.assertEqual(store.get_allowlist_generation(), gen_revoked)
            # Only explicit clearing allows a later publication to re-add it.
            self.assertEqual(store.clear_allowlist_revocations(["42"]), 1)
            with self._env(XBOT_ALLOWLIST="42"):
                cfg4 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg4["allowlist_ids"], ["42"])
            self.assertGreater(cfg4["allowlist_generation"], gen_revoked)

    def test_stream_worker_gate_rejected_revocation_is_terminal_gate_skip(self):
        with self._env(XBOT_ALLOWLIST="42"):
            store = xbot_store.open_store(profile_home=self.td, now=lambda: 1000)
            store.publish_allowlist_snapshot(
                ["42"], ["alice"], [], source="test", now=1000
            )
            gen = store.get_allowlist_generation()
            cfg = self._cfg(
                ["42"], allowlist_generation=gen, dry_run=False
            )
            cfg.update(
                {
                    "allow_urls": False,
                    "parent_depth": 0,
                    "max_images": 0,
                    "video_frames": 0,
                    "max_run": 3,
                }
            )
            queue = xbot_ingress.IngressQueue(
                profile_home=self.td, store=store, now=lambda: 1000
            )
            raw = {
                "data": {
                    "event_type": "post.mention.create",
                    "event_uuid": "evt-stream-revoke",
                    "payload": {
                        "id": "7001",
                        "author_id": "42",
                        "conversation_id": "7001",
                        "text": "@testbot hi",
                        "entities": {"mentions": [{"id": "999", "username": "testbot"}]},
                    },
                    "includes": {"users": [{"id": "42", "username": "alice"}]},
                }
            }
            enqueued = queue.enqueue(raw, source="webhook")
            self.assertEqual(enqueued["status"], "enqueued")
            claim = queue.claim_next("worker-a", 30)
            self.assertIsNotNone(claim)
            original_handle = xbot_events.handle_event
            revoked = {"done": False}

            def handle_and_revoke(*args, **kwargs):
                res = original_handle(*args, **kwargs)
                if not revoked["done"]:
                    revoked["done"] = True
                    store.revoke_allowlist_ids(
                        ["42"], source="race", now=1001
                    )
                return res

            with patch.object(
                xbot_events, "handle_event", side_effect=handle_and_revoke
            ), patch.object(
                xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
            ), patch.object(
                xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(
                xbot_worker, "generate_reply", return_value="hello"
            ), patch.object(xbot_xapi, "post_tweet") as post:
                summary = xbot_stream._process_claim(
                    queue,
                    store,
                    cfg,
                    claim,
                    bot="testbot",
                    settings={},
                    profile_home=self.td,
                    lease_seconds=30,
                )
            self.assertTrue(revoked["done"])
            self.assertEqual(summary["result"]["status"], "skipped")
            self.assertIn("allowlist changed", summary["result"]["reason"])
            self.assertNotIn(
                "dispatch_outcome_unknown", summary["result"]["reason"]
            )
            post.assert_not_called()
            self.assertIsNone(store.get_reply_claim("7001"))
            with store.read() as conn:
                row = dict(
                    conn.execute(
                        "SELECT status, terminal_reason FROM ingress_events"
                        " WHERE tweet_id='7001'"
                    ).fetchone()
                )
            self.assertEqual(row["status"], "skipped")
            self.assertIn("allowlist changed", row["terminal_reason"])
            self.assertNotEqual(row["terminal_reason"], "dispatch_outcome_unknown")

    def test_legacy_zero_generation_rejected_when_snapshot_is_live(self):
        store = xbot_store.open_store(profile_home=self.td, now=lambda: 3000)
        legacy = store.claim_mention(
            "820",
            author="alice",
            author_id="42",
            allowlist_generation=0,
            now=3000,
        )
        self.assertTrue(legacy.ok)
        store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test", now=3001
        )
        gen = store.get_allowlist_generation()
        self.assertGreater(gen, 0)
        ok, reason = store.ensure_send_claim(
            "820",
            author="alice",
            author_id="42",
            allowlist_generation=gen,
            max_day=10,
            max_user_day=5,
            now=3002,
        )
        self.assertFalse(ok)
        self.assertEqual(reason, "allowlist_changed")
        self.assertEqual(
            xbot_allowlist.generation_fence_error(gen, [0, None]),
            "changed",
        )
        cfg = self._cfg(
            ["42"], allowlist_generation=0, dry_run=False
        )
        with patch.object(xbot_xapi, "post_tweet") as post, patch.object(
            xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
        ), self._env():
            result = xbot_dispatch.deliver_protected_reply(
                "hello",
                target="821",
                cfg=cfg,
                store=store,
                author="alice",
                author_id="42",
            )
        self.assertEqual(result["outcome"], "gate_rejected")
        self.assertIn("allowlist changed", result["error"])
        post.assert_not_called()

    def test_generation_change_between_claim_and_post_rejected(self):
        with self._env(XBOT_ALLOWLIST="42"):
            store = xbot_store.open_store(profile_home=self.td, now=lambda: 2000)
            store.publish_allowlist_snapshot(
                ["42"], ["alice"], [], source="test", now=2000
            )
            gen = store.get_allowlist_generation()
            event = self._event("610", "42", "alice")
            cfg = self._cfg(
                ["42"], allowlist_generation=gen, dry_run=False
            )
            with patch.object(
                store,
                "get_allowlist_generation",
                side_effect=[gen, gen + 1],
            ), patch.object(
                xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value="hello"
            ), patch.object(xbot_xapi, "post_tweet") as post:
                result = xbot_events.handle_event(
                    event, cfg, store=store, profile_home=self.td, now=2000
                )
            self.assertFalse(result["handled"])
            self.assertTrue(result.get("gate_rejected"))
            self.assertIn("allowlist changed", result["reason"])
            post.assert_not_called()
            claim = store.get_reply_claim("610")
            self.assertIsNotNone(claim)
            self.assertEqual((claim or {}).get("status"), "failed")

            # Dispatch path: stale generation observed immediately before POST.
            cfg2 = self._cfg(
                ["42"], allowlist_generation=gen, dry_run=False, max_user_day=5
            )
            with patch.object(
                store,
                "get_allowlist_generation",
                side_effect=[gen, gen + 1],
            ), patch.object(xbot_xapi, "post_tweet") as post2, patch.object(
                xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
            ):
                result2 = xbot_dispatch.deliver_protected_reply(
                    "hello",
                    target="611",
                    cfg=cfg2,
                    store=store,
                    author="alice",
                    author_id="42",
                )
            self.assertEqual(result2["outcome"], "gate_rejected")
            self.assertIn("allowlist changed", result2["error"])
            post2.assert_not_called()

    def test_observed_handle_drift_invalidates_cache_and_rejects_attacker(self):
        with self._env(XBOT_ALLOWLIST="@alice"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            return_value={"data": {"id": "42", "username": "alice"}},
        ) as lookup:
            cfg = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(cfg["allowlist_ids"], ["42"])
            store = xbot_store.open_store(profile_home=self.td)
            renamed_event = self._event("830", "42", "new_handle")
            with patch.object(
                xbot_events.xbot_worker, "owner_thread_check", return_value=(True, "")
            ), patch.object(
                xbot_events.xbot_worker, "generate_reply", return_value="hello"
            ):
                result = xbot_events.handle_event(
                    renamed_event,
                    dict(cfg, dry_run=True),
                    store=store,
                    profile_home=self.td,
                )
            self.assertTrue(result["handled"], result)
            cached = store.get_allowlist_resolution("alice")
            self.assertIsNotNone(cached)
            self.assertEqual((cached or {}).get("status"), "invalidated")
            attacker = self._event("831", "99", "alice")
            ok, reason = xbot_events.is_actionable(attacker, cfg)
            self.assertFalse(ok)
            self.assertEqual(reason, "author not allowlisted")
            lookup.side_effect = _HttpError(404)
            with self._env(XBOT_ALLOWLIST="@alice"):
                cfg2 = xbot_worker.load_config(profile_home=self.td)
            self.assertEqual(lookup.call_count, 2)
            self.assertEqual(cfg2["allowlist_ids"], [])

    def test_resolution_cache_conflict_never_rebinds_to_different_id(self):
        with self._env(XBOT_ALLOWLIST="@alice"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            return_value={"data": {"id": "42", "username": "alice"}},
        ) as lookup:
            cfg1 = xbot_worker.load_config(profile_home=self.td, now=1000)
            self.assertEqual(cfg1["allowlist_ids"], ["42"])
            store = xbot_store.open_store(profile_home=self.td)
            store.invalidate_allowlist_resolution(
                "alice", reason="observed_handle_drift", now=1001
            )
            resolution = store.get_allowlist_resolution("alice")
            self.assertIsNotNone(resolution)
            self.assertEqual((resolution or {})["user_id"], "42")
            lookup.side_effect = None
            lookup.return_value = {"data": {"id": "99", "username": "alice"}}
            cfg2 = xbot_worker.load_config(
                profile_home=self.td,
                now=1000 + xbot_allowlist.RESOLUTION_TTL_SECONDS + 1,
            )
            self.assertEqual(cfg2["allowlist_ids"], [])
            self.assertTrue(
                any(
                    item.get("reason") == "identity_conflict"
                    for item in cfg2["allowlist_unresolved"]
                )
            )
            resolution = store.get_allowlist_resolution("alice")
            self.assertIsNotNone(resolution)
            self.assertEqual((resolution or {})["user_id"], "42")
            ok, reason = xbot_events.is_actionable(
                self._event("850", "99", "alice"), cfg2
            )
            self.assertFalse(ok)
            self.assertEqual(reason, "author not allowlisted")
            # Explicit operator clear permits a deliberate new binding later.
            self.assertTrue(store.clear_allowlist_resolution("alice"))
            cfg3 = xbot_worker.load_config(
                profile_home=self.td,
                now=1000 + 2 * xbot_allowlist.RESOLUTION_TTL_SECONDS + 2,
            )
            self.assertEqual(cfg3["allowlist_ids"], ["99"])

    def test_approved_non_allowlisted_dispatch_and_send_end_to_end(self):
        with self._env(
            XBOT_ALLOWLIST="42",
            XBOT_APPROVAL_MODE="on",
            XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
            XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
        ):
            store = xbot_store.open_store(profile_home=self.td, now=lambda: 1200)
            gen = store.publish_allowlist_snapshot(
                ["42"], ["alice"], [], source="test", now=1200
            )["generation"]
            cfg = self._cfg(
                ["42"], allowlist_generation=gen, dry_run=False, max_user_day=5
            )
            broker = xbot_approval.ApprovalBroker(
                profile_home=self.td, now=lambda: 1200
            )
            created = broker.create_request(
                "reply",
                "8500",
                event_uuid="evt-8500",
                author_id="78",
                author_username="stranger",
                conversation_id="8500",
                trigger="poll",
                summary={
                    "tweet_id": "8500",
                    "author_username": "stranger",
                    "tweet_text": "hi",
                },
                now=1200,
                allowlist_generation=gen,
            )
            rid = created["request"]["request_id"]
            self.assertTrue(broker.claim_delivery(rid, "test", now=1200))
            self.assertTrue(
                broker.attach_deliveries(
                    rid,
                    [
                        {
                            "platform": "matrix",
                            "chat_id": "!room:s",
                            "message_id": "$m",
                            "status": "sent",
                        }
                    ],
                    now=1200,
                )["status"]
                == "pending"
            )
            decided = broker.decide(
                rid,
                "approve",
                {
                    "platform": "matrix",
                    "user_id": "@op:s",
                    "chat_id": "!room:s",
                },
                expected_delivery={
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$m",
                },
                now=1200,
            )
            self.assertTrue(decided["ok"], decided)
            claimed = broker.claim_dispatch(rid, "gw-owner", now=1200)
            ledger = xbot_outbound.OutboundLedger(
                profile_home=self.td, now=lambda: 1200
            )
            outbound = {
                "ledger": ledger,
                "request": claimed,
                "account_id": "999",
                "gate_revalidate": lambda _a: {"ok": True},
            }
            with patch.object(
                xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "reply-8500"}},
            ) as post, patch.object(
                xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
            ):
                result = xbot_dispatch.deliver_protected_reply(
                    "hello",
                    target="8500",
                    cfg=cfg,
                    store=store,
                    author="stranger",
                    author_id="78",
                    outbound=outbound,
                )
            self.assertTrue(result["success"], result)
            self.assertEqual(result["status"], "dispatched")
            post.assert_called_once_with("hello", reply_to="8500")
            claim = store.get_reply_claim("8500")
            self.assertIsNotNone(claim)
            claim = claim or {}
            self.assertEqual(claim["author_id"], "78")
            self.assertEqual(claim["request_id"], rid)
            # Matching author but unapproved request id fails closed.
            with patch.object(xbot_xapi, "post_tweet") as post2, patch.object(
                xbot_worker, "_fetch_tweet", side_effect=self._summoned_fetch
            ):
                denied = xbot_dispatch.deliver_protected_reply(
                    "hello",
                    target="8501",
                    cfg=cfg,
                    store=store,
                    author="stranger",
                    author_id="78",
                    outbound=None,
                )
            self.assertEqual(denied["outcome"], "gate_rejected")
            self.assertIn("author not allowlisted", denied["error"])
            post2.assert_not_called()

    def test_forged_approved_non_allowlisted_claim_requires_exact_binding(self):
        with self._env(
            XBOT_ALLOWLIST="42",
            XBOT_APPROVAL_MODE="on",
            XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
            XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
        ):
            store = xbot_store.open_store(profile_home=self.td, now=lambda: 1200)
            gen = store.publish_allowlist_snapshot(
                ["42"], ["alice"], [], source="test", now=1200
            )["generation"]
            broker = xbot_approval.ApprovalBroker(
                profile_home=self.td, now=lambda: 1200
            )

            def approved_request(
                tweet_id,
                *,
                author_id="78",
                conversation_id=None,
                allowlist_generation=gen,
                override_scope=None,
            ):
                tid = str(tweet_id)
                summary: dict = {
                    "tweet_id": tid,
                    "author_username": "stranger",
                    "tweet_text": "hi",
                }
                meta: dict = {}
                if override_scope is not None:
                    summary["override_scope"] = dict(override_scope)
                    meta["override_scope"] = dict(override_scope)
                created = broker.create_request(
                    "reply",
                    tid,
                    event_uuid=f"evt-forged-{tid}",
                    author_id=author_id,
                    author_username="stranger",
                    conversation_id=conversation_id or tid,
                    trigger="poll",
                    summary=summary,
                    meta=meta,
                    now=1200,
                    allowlist_generation=allowlist_generation,
                )
                rid = created["request"]["request_id"]
                self.assertTrue(broker.claim_delivery(rid, "test", now=1200))
                self.assertTrue(
                    broker.attach_deliveries(
                        rid,
                        [
                            {
                                "platform": "matrix",
                                "chat_id": "!room:s",
                                "message_id": "$m",
                                "status": "sent",
                            }
                        ],
                        now=1200,
                    )["status"]
                    == "pending"
                )
                decided = broker.decide(
                    rid,
                    "approve",
                    {
                        "platform": "matrix",
                        "user_id": "@op:s",
                        "chat_id": "!room:s",
                    },
                    expected_delivery={
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": "$m",
                    },
                    now=1200,
                )
                self.assertTrue(decided["ok"], decided)
                return rid

            def claim(
                tweet_id,
                *,
                author_id="78",
                conversation_id="",
                allowlist_generation=gen,
                approval_request_id="",
            ):
                return store.claim_mention(
                    tweet_id,
                    author="stranger",
                    author_id=author_id,
                    max_day=10,
                    max_user_day=5,
                    now=1200,
                    allowlist_generation=allowlist_generation,
                    approval_request_id=approval_request_id,
                    conversation_id=conversation_id,
                )

            valid_rid = approved_request("8700")
            valid = claim(
                "8700", conversation_id="8700", approval_request_id=valid_rid
            )
            self.assertTrue(valid.ok, valid.reason)

            # Mismatched target tweet, author, conversation, approval
            # generation, forged request id, and override scope all fail closed.
            cases = [
                (
                    "8711",
                    "78",
                    "8711",
                    gen,
                    approved_request("8710"),
                    "author_not_allowlisted",
                ),
                (
                    "8720",
                    "79",
                    "8720",
                    gen,
                    approved_request("8720"),
                    "author_not_allowlisted",
                ),
                (
                    "8730",
                    "78",
                    "8999",
                    gen,
                    approved_request("8730"),
                    "author_not_allowlisted",
                ),
                (
                    "8740",
                    "78",
                    "8740",
                    gen,
                    approved_request("8740", allowlist_generation=gen - 1),
                    "allowlist_changed",
                ),
                (
                    "8750",
                    "78",
                    "8750",
                    gen,
                    "forged-request-id",
                    "author_not_allowlisted",
                ),
                (
                    "8760",
                    "78",
                    "8760",
                    gen,
                    approved_request(
                        "8760",
                        override_scope={
                            "gate": "owner_thread",
                            "tweet_id": "8760",
                            "conversation_id": "bad-conversation",
                            "author_id": "78",
                            "author_username": "stranger",
                            "author_allowlisted": False,
                            "reason": "forged scope",
                        },
                    ),
                    "author_not_allowlisted",
                ),
            ]
            for (
                target_tweet_id,
                author_id,
                conversation_id,
                approval_generation,
                request_id,
                expected_reason,
            ) in cases:
                denied = claim(
                    target_tweet_id,
                    author_id=author_id,
                    conversation_id=conversation_id,
                    allowlist_generation=approval_generation,
                    approval_request_id=request_id,
                )
                self.assertFalse(denied.ok)
                self.assertEqual(denied.reason, expected_reason)
                self.assertIsNone(store.get_reply_claim(target_tweet_id))

    def test_resolution_cache_ttl_re_resolves(self):
        with self._env(XBOT_ALLOWLIST="@alice"), patch.object(
            xbot_xapi,
            "get_user_by_username",
            return_value={"data": {"id": "42", "username": "alice"}},
        ) as lookup:
            cfg1 = xbot_worker.load_config(profile_home=self.td, now=1000)
            self.assertEqual(cfg1["allowlist_ids"], ["42"])
            self.assertEqual(lookup.call_count, 1)
            cfg2 = xbot_worker.load_config(
                profile_home=self.td,
                now=1000 + xbot_allowlist.RESOLUTION_TTL_SECONDS + 1,
            )
            self.assertEqual(cfg2["allowlist_ids"], ["42"])
            self.assertEqual(lookup.call_count, 2)

    def test_store_claim_and_cap_bind_numeric_author_id(self):
        store = xbot_store.open_store(profile_home=self.td)
        ok, reason = store.ensure_send_claim(
            "401",
            author="renamed_one",
            author_id="42",
            max_day=10,
            max_user_day=1,
            now=1000,
        )
        self.assertTrue(ok, reason)
        row = store.get_reply_claim("401")
        self.assertIsNotNone(row)
        row = row or {}
        self.assertEqual(row["author_id"], "42")
        self.assertEqual(row["author"], "renamed_one")
        denied, reason = store.ensure_send_claim(
            "402",
            author="renamed_two",
            author_id="42",
            max_day=10,
            max_user_day=1,
            now=1000,
        )
        self.assertFalse(denied)
        self.assertIn("per-user daily cap", reason)
        day = xbot_store.utc_day(1000)
        self.assertEqual(store.usage_count("reply", "42", day), 1)
        self.assertEqual(store.usage_count("reply", "renamed_one", day), 0)

    def test_x_api_users_by_username_endpoint_and_doctor_status(self):
        with patch.object(
            xbot_xapi, "request", return_value={"data": {"id": "42", "username": "Alice"}}
        ) as request:
            payload = xbot_xapi.get_user_by_username("@Alice")
        self.assertEqual(payload["data"]["id"], "42")
        args = request.call_args.args
        self.assertEqual(args[0], "GET")
        self.assertEqual(args[1], "/users/by/username/Alice")
        self.assertIn("username", args[2]["user.fields"])
        cfg = {
            "allowlist_ids": ["42"],
            "allowlist_handles": ["alice"],
            "allowlist_generation": 3,
            "allowlist_entries": [
                {
                    "input": "alice",
                    "kind": "handle",
                    "status": "resolved",
                    "user_id": "42",
                    "handle": "alice",
                },
                {
                    "input": "ghost",
                    "kind": "handle",
                    "status": "unresolved",
                    "user_id": "",
                    "handle": "ghost",
                    "reason": "not_found",
                },
            ],
        }
        summary = xbot_allowlist.doctor_summary(cfg, profile_home=self.td)
        self.assertEqual(summary["authority"], "numeric_user_id")
        self.assertEqual(summary["ids"], ["42"])
        self.assertEqual(summary["generation"], 3)
        self.assertEqual(
            summary["unresolved"],
            [{"input": "ghost", "kind": "handle", "reason": "not_found"}],
        )


if __name__ == "__main__":
    unittest.main()
