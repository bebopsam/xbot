"""Security regressions for numeric-ID-authoritative X reply admission (#69)."""
import os
import tempfile
import threading
import unittest
from unittest.mock import patch

import xbot_allowlist
import xbot_dispatch
import xbot_events
import xbot_store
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
