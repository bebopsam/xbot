"""Tests for the durable operator approval broker and channel-neutral decisions."""
import asyncio
import itertools
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_approval_transport  # noqa: E402
import xbot_approvals  # noqa: E402


def _env(tmpdir, *, mode="on", targets="matrix", **extra):
    env = {
        "HERMES_HOME": tmpdir,
        "XBOT_STATE_DIR": os.path.join(tmpdir, "state"),
        "XBOT_APPROVAL_MODE": mode,
        "XBOT_APPROVAL_TARGETS": targets,
        "XBOT_APPROVAL_MATRIX_USER_ID": "@operator:test",
        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!ops:test",
        "XBOT_APPROVAL_TTL_SECONDS": "60",
    }
    env.update(extra)
    return env


def _cfg(tmpdir, **kwargs):
    env = _env(tmpdir, **kwargs)
    return xbot_approvals.load_config(
        env=env, dotenv_path=os.path.join(tmpdir, ".env")
    )


def _mention(tweet_id="200", author="stranger", text="@bot hi", event_uuid=""):
    return {
        "tweet_id": tweet_id,
        "event_uuid": event_uuid,
        "author_username": author,
        "author_id": "42",
        "conversation_id": tweet_id,
        "text": text,
        "source_trigger": "poll",
    }


class _Clock:
    def __init__(self, value=100.0):
        self.value = value

    def __call__(self):
        return self.value


class _Ids:
    def __init__(self):
        self.counter = itertools.count(1)

    def __call__(self):
        n = next(self.counter)
        return f"req{n:021d}"


class ApprovalBrokerTest(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.addCleanup(self.td.cleanup)
        self.cfg = _cfg(self.td.name)
        self.clock = _Clock()
        self.broker = xbot_approvals.ApprovalBroker(
            config=self.cfg,
            db_path=os.path.join(self.td.name, "state", "approvals.sqlite3"),
            now_fn=self.clock,
            id_fn=_Ids(),
        )
        self.actor = {
            "platform": "matrix",
            "user_id": "@operator:test",
            "chat_id": "!ops:test",
        }

    def _pending(self, tweet_id="200", text="@bot hi", event_uuid=""):
        created = self.broker.create_request(_mention(tweet_id, text=text, event_uuid=event_uuid))
        self.assertTrue(created["ok"])
        self.assertTrue(created["created"])
        request_id = created["request"]["request_id"]
        delivered = self.broker.mark_delivered(request_id, ["matrix"])
        self.assertTrue(delivered["ok"])
        return request_id

    def test_create_duplicate_and_delivery_lifecycle(self):
        created = self.broker.create_request(_mention(event_uuid="evt-1"))
        self.assertTrue(created["created"])
        request = created["request"]
        self.assertEqual(request["status"], "delivering")
        self.assertEqual(request["tweet_id"], "200")
        self.assertEqual(request["author_username"], "stranger")
        self.assertEqual(request["text"], "@bot hi")
        self.assertEqual(request["expires_at"], 160.0)

        duplicate = self.broker.create_request(_mention(event_uuid="evt-2"))
        self.assertFalse(duplicate["created"])
        self.assertTrue(duplicate["duplicate"])
        self.assertEqual(
            duplicate["request"]["request_id"], request["request_id"]
        )
        duplicate_event = self.broker.create_request(
            _mention(tweet_id="201", event_uuid="evt-1")
        )
        self.assertFalse(duplicate_event["created"])
        self.assertTrue(duplicate_event["duplicate"])

        decided_early = self.broker.decide(
            request["request_id"], "approve", self.actor
        )
        self.assertFalse(decided_early["ok"])
        self.assertEqual(decided_early["error"], "not_ready")

        marked = self.broker.mark_delivered(request["request_id"], ["matrix"])
        self.assertTrue(marked["ok"])
        self.assertEqual(marked["status"], "pending")
        self.assertEqual(
            self.broker.get_request(request["request_id"])["status"], "pending"
        )

    def test_pending_cap_bounds_intake(self):
        cfg = _cfg(self.td.name, XBOT_APPROVAL_MAX_PENDING="1")
        broker = xbot_approvals.ApprovalBroker(
            config=cfg,
            db_path=os.path.join(self.td.name, "state", "cap.sqlite3"),
            now_fn=self.clock,
            id_fn=_Ids(),
        )
        first = broker.create_request(_mention("200"))
        self.assertTrue(first["created"])
        second = broker.create_request(_mention("201"))
        self.assertFalse(second["ok"])
        self.assertEqual(second["error"], "max_pending_reached")

    def test_wrong_operator_forged_and_display_name_are_rejected(self):
        request_id = self._pending()
        forged_actors = [
            {"platform": "matrix", "user_id": "@other:test", "chat_id": "!ops:test"},
            {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!other:test"},
            {"platform": "telegram", "user_id": "@operator:test", "chat_id": "!ops:test"},
            {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test",
             "display_name": "operator", "user_name": "@operator:test"},
        ]
        # Last entry has valid exact tuple; test the invalid ones separately below.
        for actor in forged_actors[:3]:
            res = self.broker.decide(request_id, "approve", actor)
            self.assertFalse(res["ok"])
            self.assertEqual(res["error"], "unauthorized")
        self.assertEqual(
            self.broker.get_request(request_id)["status"], "pending"
        )
        # Display name never overrides the exact tuple.
        res = self.broker.decide(
            request_id,
            "approve",
            {"platform": "matrix", "user_id": "@operator:test",
             "chat_id": "!ops:test", "display_name": "Mallory"},
        )
        self.assertTrue(res["ok"])
        self.assertEqual(res["status"], "approved")

    def test_decision_idempotency_and_conflict(self):
        request_id = self._pending()
        first = self.broker.decide(request_id, "approve", self.actor)
        self.assertTrue(first["ok"])
        self.assertFalse(first["idempotent"])
        replay = self.broker.decide(request_id, "approve", self.actor)
        self.assertTrue(replay["ok"])
        self.assertTrue(replay["idempotent"])
        conflict = self.broker.decide(request_id, "deny", self.actor)
        self.assertFalse(conflict["ok"])
        self.assertEqual(conflict["error"], "already_decided")
        self.assertEqual(self.broker.get_request(request_id)["status"], "approved")

        denied_id = self._pending("201")
        denied = self.broker.decide(denied_id, "deny", self.actor)
        self.assertTrue(denied["ok"])
        again = self.broker.decide(denied_id, "deny", self.actor)
        self.assertTrue(again["ok"])
        self.assertTrue(again["idempotent"])
        flip = self.broker.decide(denied_id, "approve", self.actor)
        self.assertFalse(flip["ok"])
        self.assertEqual(self.broker.get_request(denied_id)["status"], "denied")

    def test_approve_deny_race_has_one_winner(self):
        request_id = self._pending()
        barrier = threading.Barrier(2)
        outcomes = {}

        def run(action):
            barrier.wait()
            outcomes[action] = self.broker.decide(request_id, action, self.actor)

        threads = [
            threading.Thread(target=run, args=(action,)) for action in ("approve", "deny")
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        final = self.broker.get_request(request_id)
        self.assertIn(final["status"], ("approved", "denied"))
        winner = "approve" if final["status"] == "approved" else "deny"
        self.assertTrue(outcomes[winner]["ok"])
        self.assertFalse(outcomes[winner]["idempotent"])
        loser = "deny" if winner == "approve" else "approve"
        self.assertFalse(outcomes[loser]["ok"])
        self.assertEqual(outcomes[loser]["error"], "already_decided")
        if winner == "approve":
            claimed = self.broker.claim_for_dispatch(request_id)
            self.assertTrue(claimed["ok"])
            second_claim = self.broker.claim_for_dispatch(request_id)
            self.assertFalse(second_claim["ok"])
            self.assertEqual(second_claim["error"], "not_available")

    def test_expiry_defaults_to_deny(self):
        request_id = self._pending()
        expired = self.broker.decide(request_id, "approve", self.actor, now=160.0)
        self.assertFalse(expired["ok"])
        self.assertEqual(expired["error"], "expired")
        self.assertEqual(self.broker.get_request(request_id)["status"], "expired")

        approved_id = self._pending("201")
        self.assertTrue(
            self.broker.decide(approved_id, "approve", self.actor, now=100.0)["ok"]
        )
        late_claim = self.broker.claim_for_dispatch(approved_id, now=160.0)
        self.assertFalse(late_claim["ok"])
        self.assertEqual(late_claim["error"], "expired")
        self.assertEqual(
            self.broker.get_request(approved_id)["status"], "expired"
        )

    def test_recover_fails_closed_for_interrupted_states(self):
        delivering = self.broker.create_request(_mention("300"))["request"]["request_id"]
        approved_id = self._pending("301")
        self.assertTrue(
            self.broker.decide(approved_id, "approve", self.actor)["ok"]
        )
        claimed_id = self._pending("302")
        self.assertTrue(
            self.broker.decide(claimed_id, "approve", self.actor)["ok"]
        )
        self.assertTrue(
            self.broker.claim_for_dispatch(claimed_id)["ok"]
        )
        counts = self.broker.recover(now=110.0)
        self.assertGreaterEqual(counts["failed"], 2)
        self.assertEqual(self.broker.get_request(delivering)["status"], "delivery_failed")
        self.assertEqual(self.broker.get_request(claimed_id)["status"], "failed")
        # Valid approved requests survive restart and remain single-claimable.
        self.assertEqual(self.broker.get_request(approved_id)["status"], "approved")
        self.assertTrue(self.broker.claim_for_dispatch(approved_id, now=110.0)["ok"])

    def test_send_outcome_and_global_stop(self):
        request_id = self._pending()
        self.assertTrue(self.broker.decide(request_id, "approve", self.actor)["ok"])
        self.assertTrue(self.broker.claim_for_dispatch(request_id)["ok"])
        self.assertTrue(self.broker.finish_dispatch(request_id, "dispatched")["ok"])
        failed = self.broker.record_send_outcome("200", False, reason="x api 500")
        self.assertTrue(failed["ok"])
        self.assertEqual(self.broker.get_request(request_id)["status"], "failed")

        approved_id = self._pending("201")
        self.assertTrue(self.broker.decide(approved_id, "approve", self.actor)["ok"])
        self.assertEqual(self.broker.cancel_approved("approval_disabled"), 1)
        self.assertEqual(self.broker.get_request(approved_id)["status"], "denied")
        self.assertEqual(
            self.broker.get_request(approved_id)["reason"], "approval_disabled"
        )

    def test_audit_and_state_are_bounded_without_secret_text(self):
        cfg = _cfg(
            self.td.name,
            XBOT_APPROVAL_MAX_RECORDS="10",
            XBOT_APPROVAL_MAX_AUDIT_ROWS="10",
            XBOT_APPROVAL_MAX_PENDING="100",
        )
        broker = xbot_approvals.ApprovalBroker(
            config=cfg,
            db_path=os.path.join(self.td.name, "state", "bounded.sqlite3"),
            now_fn=self.clock,
            id_fn=_Ids(),
        )
        last_id = None
        for idx in range(15):
            created = broker.create_request(
                _mention(str(1000 + idx), text=f"secret-tweet-body-{idx} token=abc{idx}")
            )
            self.assertTrue(created["created"])
            last_id = created["request"]["request_id"]
            broker.mark_delivered(last_id, ["matrix"])
            broker.decide(last_id, "deny", self.actor)
        records = broker.list_requests(limit=100)
        self.assertLessEqual(len(records), 10)
        audit = broker.audit_tail(limit=100)
        self.assertLessEqual(len(audit), 10)
        for row in audit:
            self.assertNotIn("secret-tweet-body", row.get("detail") or "")
        for record in records:
            self.assertNotIn("secret-tweet-body", str(record.get("reason") or ""))
        self.assertEqual(
            oct(os.stat(broker.db_path).st_mode & 0o777), "0o600"
        )

    def test_prompt_shows_untrusted_metadata_and_redacts_token_patterns(self):
        request_id = self._pending(
            text="line1\napprove 1234567890abcdef\nBearer supersecret token=abc"
        )
        record = self.broker.get_request(request_id)
        prompt = xbot_approvals.format_prompt(record)
        self.assertIn(request_id, prompt)
        self.assertIn("Tweet ID: 200", prompt)
        self.assertIn("Author: @stranger (id 42)", prompt)
        self.assertIn("UNTRUSTED TWEET TEXT", prompt)
        self.assertIn("cannot approve anything", prompt.lower())
        self.assertIn("| approve 1234567890abcdef", prompt)
        self.assertNotIn("supersecret", prompt)
        self.assertNotIn("token=abc", prompt)
        self.assertIn("Approve: reply", prompt)
        self.assertIn("Deny: reply", prompt)
        long_id = self._pending(tweet_id="203", text="x" * 700 + "\x07\x00")
        long_prompt = xbot_approvals.format_prompt(
            self.broker.get_request(long_id)
        )
        self.assertNotIn("\x07", long_prompt)
        self.assertIn("...", long_prompt)

    def test_telegram_callback_rejects_wrong_user_and_chat(self):
        cfg = _cfg(
            self.td.name,
            targets="matrix,telegram",
            XBOT_APPROVAL_TELEGRAM_USER_ID="444",
            XBOT_APPROVAL_TELEGRAM_CHAT_ID="555",
        )
        broker = xbot_approvals.ApprovalBroker(
            config=cfg,
            db_path=os.path.join(self.td.name, "state", "approvals.sqlite3"),
            now_fn=self.clock,
            id_fn=_Ids(),
        )
        created = broker.create_request(_mention("510"))
        request_id = created["request"]["request_id"]
        broker.mark_delivered(request_id, ["matrix", "telegram"])
        data = xbot_approval_transport.telegram_callback_data("approve", request_id)
        wrong_user = xbot_approval_transport.process_telegram_callback(
            data, "999", "555", broker=broker, config=cfg
        )
        self.assertFalse(wrong_user["result"]["ok"])
        self.assertEqual(wrong_user["result"]["error"], "unauthorized")
        wrong_chat = xbot_approval_transport.process_telegram_callback(
            data, "444", "556", broker=broker, config=cfg
        )
        self.assertFalse(wrong_chat["result"]["ok"])
        self.assertEqual(wrong_chat["result"]["error"], "unauthorized")
        self.assertEqual(broker.get_request(request_id)["status"], "pending")
        good = xbot_approval_transport.process_telegram_callback(
            data, "444", "555", broker=broker, config=cfg
        )
        self.assertTrue(good["result"]["ok"])
        self.assertEqual(broker.get_request(request_id)["status"], "approved")

    def test_delivery_failure_fails_closed(self):
        async def deliver_fail(channel, identity, request, prompt):
            return {"ok": False, "error": "adapter_unavailable"}

        coordinator = xbot_approvals.ApprovalCoordinator(
            broker=self.broker, deliver_fn=deliver_fail, config=self.cfg
        )
        result = asyncio.run(coordinator.submit(_mention("400")))
        self.assertFalse(result["ok"])
        self.assertEqual(result["error"], "delivery_failed")
        request_id = result["request"]["request_id"]
        self.assertEqual(
            self.broker.get_request(request_id)["status"], "delivery_failed"
        )
        res = self.broker.decide(request_id, "approve", self.actor)
        self.assertFalse(res["ok"])
        self.assertEqual(self.broker.get_request(request_id)["status"], "delivery_failed")

    def test_cli_target_delivers_pending_without_push(self):
        cfg = _cfg(
            self.td.name,
            targets="cli",
            XBOT_APPROVAL_CLI_UID=str(os.getuid()),
        )
        broker = xbot_approvals.ApprovalBroker(
            config=cfg,
            db_path=os.path.join(self.td.name, "state", "cli.sqlite3"),
            now_fn=self.clock,
            id_fn=_Ids(),
        )
        coordinator = xbot_approvals.ApprovalCoordinator(
            broker=broker, deliver_fn=None, config=cfg
        )
        result = asyncio.run(coordinator.submit(_mention("401")))
        self.assertTrue(result["ok"])
        self.assertEqual(result["delivered"], ["cli"])
        self.assertEqual(
            broker.get_request(result["request"]["request_id"])["status"], "pending"
        )


class ConfigTest(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.addCleanup(self.td.cleanup)

    def test_default_is_off(self):
        cfg = xbot_approvals.load_config(
            env={}, dotenv_path=os.path.join(self.td.name, "missing.env")
        )
        self.assertFalse(cfg["enabled"])
        self.assertEqual(cfg["mode"], "off")
        self.assertTrue(cfg["valid"])

    def test_enabled_requires_complete_identity(self):
        cfg = xbot_approvals.load_config(
            env={
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_TARGETS": "matrix",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@operator:test",
            },
            dotenv_path=os.path.join(self.td.name, "missing.env"),
        )
        self.assertFalse(cfg["enabled"])
        self.assertFalse(cfg["valid"])
        self.assertIn("matrix_identity_incomplete", cfg["errors"])

    def test_ambiguous_process_and_dotenv_disables(self):
        env_path = Path(self.td.name, ".env")
        env_path.write_text(
            "XBOT_APPROVAL_MODE=on\nXBOT_APPROVAL_TARGETS=matrix\n"
            "XBOT_APPROVAL_MATRIX_USER_ID=@other:test\n"
            "XBOT_APPROVAL_MATRIX_ROOM_ID=!ops:test\n",
            encoding="utf-8",
        )
        cfg = xbot_approvals.load_config(
            env={
                "HERMES_HOME": self.td.name,
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_TARGETS": "matrix",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@operator:test",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!ops:test",
            },
            dotenv_path=str(env_path),
        )
        self.assertFalse(cfg["enabled"])
        self.assertIn("ambiguous:XBOT_APPROVAL_MATRIX_USER_ID", cfg["errors"])

    def test_mode_disagreement_disables(self):
        env_path = Path(self.td.name, ".env")
        env_path.write_text("XBOT_APPROVAL_MODE=off\n", encoding="utf-8")
        cfg = xbot_approvals.load_config(
            env={"XBOT_APPROVAL_MODE": "on"}, dotenv_path=str(env_path)
        )
        self.assertFalse(cfg["enabled"])
        self.assertIn("ambiguous:XBOT_APPROVAL_MODE", cfg["errors"])

    def test_cli_uid_validation(self):
        cfg = xbot_approvals.load_config(
            env={
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_TARGETS": "cli",
                "XBOT_APPROVAL_CLI_UID": "not-a-uid",
            },
            dotenv_path=os.path.join(self.td.name, "missing.env"),
        )
        self.assertFalse(cfg["enabled"])
        self.assertIn("invalid_cli_uid", cfg["errors"])


class TransportDecisionTest(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.addCleanup(self.td.cleanup)
        self.cfg = _cfg(self.td.name)
        self.clock = _Clock()
        self.broker = xbot_approvals.ApprovalBroker(
            config=self.cfg,
            db_path=os.path.join(self.td.name, "state", "approvals.sqlite3"),
            now_fn=self.clock,
            id_fn=_Ids(),
        )
        self.created = self.broker.create_request(_mention("500"))
        self.request_id = self.created["request"]["request_id"]
        self.broker.mark_delivered(self.request_id, ["matrix"])

    def test_command_parser_is_strict(self):
        self.assertEqual(
            xbot_approval_transport.parse_decision_command(
                f"approve {self.request_id}"
            ),
            ("approve", self.request_id),
        )
        self.assertEqual(
            xbot_approval_transport.parse_decision_command(
                f"  DENY {self.request_id}  "
            ),
            ("deny", self.request_id),
        )
        for bad in (
            "approve",
            f"approve {self.request_id} please",
            f"please approve {self.request_id}",
            f"approve {self.request_id}\nmore",
            "approve short",
            "",
        ):
            self.assertIsNone(xbot_approval_transport.parse_decision_command(bad))

    def test_text_decision_checks_exact_identity_and_chat(self):
        text = f"approve {self.request_id}"
        wrong_user = xbot_approval_transport.process_text_decision(
            text, "matrix", "@mallory:test", "!ops:test",
            broker=self.broker, config=self.cfg,
        )
        self.assertTrue(wrong_user["matched"])
        self.assertFalse(wrong_user["result"]["ok"])
        self.assertEqual(wrong_user["result"]["error"], "unauthorized")
        self.assertEqual(self.broker.get_request(self.request_id)["status"], "pending")

        wrong_chat = xbot_approval_transport.process_text_decision(
            text, "matrix", "@operator:test", "!elsewhere:test",
            broker=self.broker, config=self.cfg,
        )
        self.assertFalse(wrong_chat["matched"])
        self.assertEqual(self.broker.get_request(self.request_id)["status"], "pending")

        good = xbot_approval_transport.process_text_decision(
            text, "matrix", "@operator:test", "!ops:test",
            broker=self.broker, config=self.cfg,
        )
        self.assertTrue(good["result"]["ok"])
        self.assertIn("approved", good["ack"])
        replay = xbot_approval_transport.process_text_decision(
            text, "matrix", "@operator:test", "!ops:test",
            broker=self.broker, config=self.cfg,
        )
        self.assertTrue(replay["result"]["ok"])
        self.assertTrue(replay["result"]["idempotent"])

    def test_telegram_callback_data_bound_and_roundtrip(self):
        approve = xbot_approval_transport.telegram_callback_data(
            "approve", self.request_id
        )
        deny = xbot_approval_transport.telegram_callback_data("deny", self.request_id)
        self.assertLessEqual(len(approve.encode("utf-8")), 64)
        self.assertLessEqual(len(deny.encode("utf-8")), 64)
        self.assertEqual(
            xbot_approval_transport.parse_telegram_callback_data(approve),
            ("approve", self.request_id),
        )
        self.assertEqual(
            xbot_approval_transport.parse_telegram_callback_data(deny),
            ("deny", self.request_id),
        )
        self.assertIsNone(
            xbot_approval_transport.parse_telegram_callback_data("xba:x:bad")
        )
        self.assertIsNone(
            xbot_approval_transport.parse_telegram_callback_data("other:data")
        )

    def test_telegram_callback_auth_and_replay(self):
        data = xbot_approval_transport.telegram_callback_data(
            "approve", self.request_id
        )
        wrong = xbot_approval_transport.process_telegram_callback(
            data, "999", "555", broker=self.broker, config=self.cfg
        )
        self.assertTrue(wrong["matched"])
        self.assertTrue(wrong["alert"])
        self.assertIsNone(wrong["edit_text"])
        self.assertEqual(self.broker.get_request(self.request_id)["status"], "pending")

        good = xbot_approval_transport.process_telegram_callback(
            data, "444", "555", broker=self.broker, config=self.cfg
        )
        # The default config only configures Matrix, so Telegram is unauthorized.
        self.assertFalse(good["result"]["ok"])
        self.assertEqual(good["result"]["error"], "unauthorized")

        # Same broker with a Telegram operator identity configured.
        cfg = _cfg(
            self.td.name,
            targets="matrix,telegram",
            XBOT_APPROVAL_TELEGRAM_USER_ID="444",
            XBOT_APPROVAL_TELEGRAM_CHAT_ID="555",
        )
        broker = xbot_approvals.ApprovalBroker(
            config=cfg,
            db_path=self.broker.db_path,
            now_fn=self.clock,
            id_fn=_Ids(),
        )
        ok = xbot_approval_transport.process_telegram_callback(
            data, "444", "555", broker=broker, config=cfg
        )
        self.assertTrue(ok["result"]["ok"])
        self.assertIn("APPROVED", ok["edit_text"])
        replay = xbot_approval_transport.process_telegram_callback(
            data, "444", "555", broker=broker, config=cfg
        )
        self.assertTrue(replay["result"]["ok"])
        self.assertTrue(replay["result"]["idempotent"])

    def test_malformed_callback_does_not_change_state(self):
        bad = xbot_approval_transport.process_telegram_callback(
            "xba:a:short", "444", "555", broker=self.broker, config=self.cfg
        )
        self.assertTrue(bad["matched"])
        self.assertTrue(bad["alert"])
        self.assertEqual(self.broker.get_request(self.request_id)["status"], "pending")


class HookRegistrationTest(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.addCleanup(self.td.cleanup)
        self.cfg = _cfg(self.td.name)
        self.broker = xbot_approvals.ApprovalBroker(
            config=self.cfg,
            db_path=os.path.join(self.td.name, "state", "approvals.sqlite3"),
        )

    def test_register_uses_public_seams_and_tolerates_older_cores(self):
        calls = {}

        class Ctx:
            def register_hook(self, name, fn):
                calls["hook"] = (name, fn)

            def register_platform_handler(self, platform, factory):
                calls.setdefault("handlers", {})[platform] = factory

        xbot_approval_transport.register(Ctx())
        self.assertEqual(calls["hook"][0], "pre_gateway_dispatch")
        self.assertEqual(set(calls["handlers"]), {"matrix", "telegram"})
        xbot_approval_transport.register(object())

    def test_pre_dispatch_hook_consumes_operator_decision_and_acks(self):
        request_id = self.broker.create_request(_mention("700"))["request"]["request_id"]
        self.broker.mark_delivered(request_id, ["matrix"])
        sent = []

        class FakeAdapter:
            async def send(self, chat_id, text):
                sent.append((chat_id, text))

        class FakeGateway:
            def _delivery_adapter_for(self, source):
                return FakeAdapter()

        event = SimpleNamespace(
            text=f"approve {request_id}",
            source=SimpleNamespace(
                platform="matrix", user_id="@operator:test", chat_id="!ops:test"
            ),
        )
        env = {
            "XBOT_STATE_DIR": os.path.join(self.td.name, "state"),
        }
        with patch.dict(os.environ, env, clear=False), patch.object(
            xbot_approval_transport.xbot_approvals,
            "load_config",
            return_value=self.cfg,
        ):
            hook = xbot_approval_transport._pre_gateway_dispatch_hook
            result = asyncio.run(
                hook(event=event, gateway=FakeGateway(), session_store=None)
            )
            self.assertEqual(result, {"action": "skip", "reason": "xbot-approval"})
            self.assertEqual(
                self.broker.get_request(request_id)["status"], "approved"
            )
            self.assertEqual(len(sent), 1)
            self.assertEqual(sent[0][0], "!ops:test")
            self.assertIn("approved", sent[0][1].lower())

            # Non-operator user in the operator room cannot decide; the hook
            # still suppresses an agent turn and returns an unauthorized ack.
            second_id = self.broker.create_request(_mention("701"))["request"]["request_id"]
            self.broker.mark_delivered(second_id, ["matrix"])
            wrong = SimpleNamespace(
                text=f"approve {second_id}",
                source=SimpleNamespace(
                    platform="matrix", user_id="@mallory:test", chat_id="!ops:test"
                ),
            )
            result2 = asyncio.run(
                hook(event=wrong, gateway=FakeGateway(), session_store=None)
            )
            self.assertEqual(result2["action"], "skip")
            self.assertEqual(self.broker.get_request(second_id)["status"], "pending")
            self.assertIn("not authorized", sent[-1][1].lower())

            ordinary = SimpleNamespace(
                text="hello",
                source=SimpleNamespace(
                    platform="matrix", user_id="@operator:test", chat_id="!ops:test"
                ),
            )
            self.assertIsNone(
                asyncio.run(hook(event=ordinary, gateway=FakeGateway()))
            )


class CliTest(unittest.TestCase):
    def setUp(self):
        self.td = tempfile.TemporaryDirectory()
        self.addCleanup(self.td.cleanup)
        self.env = _env(
            self.td.name,
            targets="cli",
            XBOT_APPROVAL_CLI_UID=str(os.getuid()),
        )

    def test_cli_approve_uses_same_broker_contract(self):
        with patch.dict(os.environ, self.env, clear=False):
            cfg = xbot_approvals.load_config()
            broker = xbot_approvals.ApprovalBroker(config=cfg)
            created = broker.create_request(_mention("600", text="secret body"))
            request_id = created["request"]["request_id"]
            broker.mark_delivered(request_id, ["cli"])
            import io
            from contextlib import redirect_stdout

            buf = io.StringIO()
            with redirect_stdout(buf):
                code = xbot_approval.main(["--json", "approve", request_id])
            self.assertEqual(code, 0)
            self.assertEqual(
                broker.get_request(request_id)["status"], "approved"
            )
            # Replay is idempotent and does not change state.
            with redirect_stdout(io.StringIO()):
                code2 = xbot_approval.main(["--json", "approve", request_id])
            self.assertEqual(code2, 0)
            self.assertEqual(
                broker.get_request(request_id)["status"], "approved"
            )

    def test_cli_wrong_uid_is_unauthorized(self):
        with patch.dict(
            os.environ,
            {**self.env, "XBOT_APPROVAL_CLI_UID": str(os.getuid() + 4242)},
            clear=False,
        ):
            cfg = xbot_approvals.load_config()
            broker = xbot_approvals.ApprovalBroker(config=cfg)
            created = broker.create_request(_mention("601"))
            request_id = created["request"]["request_id"]
            broker.mark_delivered(request_id, ["cli"])
            import io
            from contextlib import redirect_stdout

            with redirect_stdout(io.StringIO()):
                code = xbot_approval.main(["approve", request_id])
            self.assertEqual(code, 1)
            self.assertEqual(
                broker.get_request(request_id)["status"], "pending"
            )


if __name__ == "__main__":
    unittest.main()
