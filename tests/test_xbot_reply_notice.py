"""Offline coverage for confirmed mention-reply notices and their outbox."""
from __future__ import annotations

import asyncio
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import sqlite3
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import xbot_approval_gateway
import xbot_reply_notice
import xbot_settings
import xbot_store
import xbot_tools

T0 = 1767225600
MATRIX = {"approval_matrix_room_id": "!operator:example.invalid", "approval_matrix_user_id": "@operator:example.invalid"}
TELEGRAM = {"approval_telegram_chat_id": "-1001", "approval_telegram_user_id": "1002"}
ON = {"reply_outcome_notice": "on"}
MALICIOUS = "@room ``` <b> [link](https://example.invalid)\u202e\nAuthorization: Bearer secret"


class MatrixClient:
    def __init__(self):
        self.deliveries = []

    async def send_message_event(self, *args):
        self.deliveries.append(args)
        await asyncio.sleep(0)
        return "$notice"


class TelegramBot:
    def __init__(self, *, fail=False):
        self.fail = fail
        self.deliveries = []

    async def send_message(self, **kwargs):
        self.deliveries.append(kwargs)
        if self.fail:
            raise TimeoutError(MALICIOUS)
        return SimpleNamespace(message_id=123)


class TelegramAdapter:
    def __init__(self):
        self.deliveries = []

    async def send(self, chat_id, text):
        self.deliveries.append((chat_id, text))
        return SimpleNamespace(success=True, message_id="123")


class NoticeTestBase:
    def setUp(self):
        self.home = self.enterContext(tempfile.TemporaryDirectory())
        self.enterContext(patch.dict(os.environ, {"HERMES_HOME": self.home}, clear=True))
        self.now = T0
        self.store = xbot_store.open_store(profile_home=self.home, now=lambda: self.now)

    def record(self, tweet="100", reply="200", *, settings=None, **refs):
        result = self.store.record_reply(tweet, reply_id=reply)
        return xbot_reply_notice.enqueue(
            self.store, result, tweet, reply, settings=ON | MATRIX if settings is None else settings, **refs,
        )

    def lookup(self, reply="200"):
        return xbot_store.reply_notice_status(self.store.state_dir, reply)["lookup"]


class ReplyNoticeStoreTest(NoticeTestBase, unittest.TestCase):
    def test_disabled_and_invalid_settings_do_not_enqueue(self):
        self.assertIn("reply_outcome_notice", xbot_settings.CONFIG_KEYS)
        self.assertIsNone(self.record(settings={}))
        for invalid in ("off", "yes", "1", True, "ON", " on "):
            with self.subTest(invalid=invalid):
                self.assertIsNone(self.record(settings={"reply_outcome_notice": invalid}))
        with patch.dict(os.environ, {"XBOT_REPLY_OUTCOME_NOTICE": "off"}):
            self.assertIsNone(self.record())
        self.assertEqual(self.store.status()["counts"]["reply_outcome_notices"], 0)
        with patch.dict(os.environ, {"XBOT_REPLY_OUTCOME_NOTICE": "on"}):
            self.assertEqual(self.record(settings=MATRIX)["status"], "pending")

    def test_only_confirmed_terminal_mention_claims_are_eligible(self):
        self.store.claim_mention("100", author="alice", max_day=10, max_user_day=10)
        self.assertIsNone(self.store.enqueue_reply_notice("100", "200", "matrix"))
        self.assertIsNone(xbot_reply_notice.enqueue(
            self.store, {"ok": False}, "100", "200", settings=ON | MATRIX,
        ))
        self.store.record_reply("100", reply_id="201")
        self.assertIsNone(self.store.enqueue_reply_notice("100", "200", "matrix"))
        self.store.claim_operator_reply("101", author="alice", max_day=10, max_user_day=10)
        self.store.complete_operator_reply("101", reply_id="202")
        self.assertIsNone(self.store.enqueue_reply_notice("101", "202", "matrix"))
        self.assertEqual(self.store.status()["counts"]["reply_outcome_notices"], 0)

    def test_concurrent_enqueue_and_claim_are_single_use(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            rows = list(pool.map(lambda n: self.record(request_id=f"request-{n}"), range(4)))
        self.assertEqual(sum(row is not None for row in rows), 1)
        with ThreadPoolExecutor(max_workers=4) as pool:
            claims = list(pool.map(lambda _: self.store.claim_reply_notice("matrix", 15), range(4)))
        self.assertEqual(sum(row is not None for row in claims), 1)
        row = self.lookup()
        self.assertEqual(row["status"], "sending")
        self.assertTrue(self.store.finish_reply_notice(row["id"]))
        self.assertFalse(self.store.finish_reply_notice(row["id"], reason="delivery_failed"))
        self.assertIsNone(self.record(settings=ON | TELEGRAM))
        self.assertEqual(self.lookup()["status"], "sent")

    def test_stale_sending_and_pending_expiry_never_retry(self):
        row = self.record()
        self.record("101", "201")
        self.store.claim_reply_notice("matrix", 15)
        self.now += xbot_store.REPLY_NOTICE_TTL
        reopened = xbot_store.open_store(profile_home=self.home, now=lambda: self.now)
        self.assertIsNone(reopened.claim_reply_notice("matrix", 15))
        self.assertFalse(reopened.finish_reply_notice(row["id"]))
        self.assertEqual(self.lookup()["reason"], "stale_sending_recovered")
        self.assertEqual(self.lookup("201")["reason"], "ttl_expired")
        self.assertIsNone(self.record())
        self.assertEqual(self.store.get_reply_claim("100")["status"], "replied")

    def test_bounded_queue_history_and_dedupe_after_pruning(self):
        with patch.object(xbot_store, "REPLY_NOTICE_ACTIVE_MAX", 1), patch.object(
            xbot_store, "REPLY_NOTICE_HISTORY_MAX", 1,
        ):
            self.record()
            self.assertEqual(self.record("101", "201")["reason"], "queue_full")
            self.assertEqual(self.record("102", "202", settings=ON)["reason"], "no_target")
            self.assertEqual(self.lookup()["status"], "pending")
            self.assertEqual(self.lookup("201")["status"], "not_found")
            self.assertIsNone(self.record("101", "201"))
            row = self.store.claim_reply_notice("matrix", 15)
            self.assertTrue(self.store.finish_reply_notice(row["id"]))
        self.now += xbot_store.REPLY_NOTICE_HISTORY_TTL
        self.assertIsNone(self.store.claim_reply_notice("matrix", 15, sweep=True))
        self.assertEqual(self.lookup("202")["status"], "not_found")
        self.assertIsNone(self.record())

    def test_migration_from_v8_and_backup_restore(self):
        with tempfile.TemporaryDirectory() as root:
            state = str(Path(root, "state"))
            with patch.object(xbot_store, "MIGRATIONS", xbot_store.MIGRATIONS[:-1]), patch.object(
                xbot_store, "_EXPECTED_SCHEMA_CACHE", None,
            ):
                old = xbot_store.open_store(state_dir=state, now=T0)
                old.record_reply("300", reply_id="400")
            store = xbot_store.open_store(state_dir=state, now=T0)
            self.assertEqual(store.status()["schema_version"], 9)
            self.assertEqual(store.get_reply_claim("300")["reply_id"], "400")
            self.assertEqual(store.status()["counts"]["reply_outcome_notices"], 0)
            store.record_reply("301", reply_id="401")
            row = store.enqueue_reply_notice("301", "401", "matrix")
            store.claim_reply_notice("matrix", 15)
            store.finish_reply_notice(row["id"])
            backup = store.backup(str(Path(root, "backups")))
            self.assertTrue(store.verify()["ok"])
            export = Path(root, "export")
            store.export_legacy(str(export))
            self.assertIn("301", json.loads((export / "state.json").read_text())["replied_ids"])
            self.assertTrue(xbot_store.restore_backup(backup["backup_dir"], state_dir=state)["restored"])
            self.assertEqual(xbot_store.reply_notice_status(state, "401")["lookup"]["status"], "sent")

    def test_lookup_reads_uncheckpointed_wal_without_shm_in_read_only_state(self):
        state = Path(self.store.state_dir)
        db = state / "xbot.sqlite3"
        wal = state / "xbot.sqlite3-wal"
        shm = state / "xbot.sqlite3-shm"
        row = self.record()
        with closing(sqlite3.connect(db)) as conn:
            self.assertEqual(conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()[0], 0)
            self.store.claim_reply_notice("matrix", 15)
            self.assertTrue(self.store.finish_reply_notice(row["id"]))
            self.record("101", "201")
            main_bytes, wal_bytes = db.read_bytes(), wal.read_bytes()
        # Restore the uncheckpointed image that would remain after an unclean exit.
        db.write_bytes(main_bytes)
        wal.write_bytes(wal_bytes)
        self.assertFalse(shm.exists())
        for path in (state, db, wal):
            self.addCleanup(path.chmod, path.stat().st_mode & 0o777)
            path.chmod((path.stat().st_mode & 0o777) & ~0o222)
        before = {path.name: path.stat().st_mtime_ns for path in state.iterdir()}

        status = xbot_store.reply_notice_status(state, "200")
        self.assertEqual(status["lookup"]["status"], "sent")
        self.assertEqual(status["counts"]["sent"], 1)
        self.assertEqual(status["counts"]["pending"], 1)
        self.assertEqual(self.lookup("201")["status"], "pending")
        self.assertEqual({path.name: path.stat().st_mtime_ns for path in state.iterdir()}, before)
        self.assertEqual(db.read_bytes(), main_bytes)
        self.assertEqual(wal.read_bytes(), wal_bytes)

    def test_doctor_is_read_only_and_redacts_destination_and_references(self):
        empty = Path(self.home, "empty-profile")
        output = json.loads(xbot_tools._tool_doctor({"reply_id": "200"}, _settings=ON, _profile_home=str(empty)))
        self.assertEqual(output["reply_outcome_notice"]["lookup"], {"status": "not_found"})
        self.assertFalse(empty.exists())
        row = self.record(request_id=MALICIOUS)
        output = json.loads(xbot_tools._tool_doctor({"reply_id": "200"}, _settings=ON | MATRIX, _profile_home=self.home))
        summary = output["reply_outcome_notice"]
        self.assertEqual(summary["target"], "matrix")
        self.assertEqual(summary["counts"]["pending"], 1)
        self.assertEqual(summary["lookup"]["id"], row["id"])
        self.assertNotIn("example.invalid", json.dumps(summary))
        self.assertNotIn("request_ref", summary["lookup"])
        cfg = xbot_settings.PluginConfig(settings={}, profile_home=self.home)
        self.assertEqual(xbot_reply_notice.doctor_summary(cfg, {"reply_id": "200"})["lookup"], {"status": "disabled"})
        cfg = xbot_settings.PluginConfig(settings=ON, profile_home=self.home)
        self.assertEqual(xbot_reply_notice.doctor_summary(cfg, {"reply_id": MALICIOUS})["lookup"], {"status": "invalid_reply_id"})

    def test_payload_validation_and_fixed_rendering(self):
        for response in (None, {}, {"errors": ["bad"], "data": {"id": "200"}}):
            self.assertEqual(xbot_reply_notice.confirmed_reply_id(response), "")
        for value in (None, True, " 200", "٢", "0", "1" * 20, MALICIOUS):
            self.assertEqual(xbot_reply_notice.confirmed_reply_id({"data": {"id": value}}), "")
        self.assertEqual(xbot_reply_notice.confirmed_reply_id({"data": {"id": "200"}}), "200")
        row = self.record(request_id=MALICIOUS, metadata={"turn_id": "turn-1", "session_key": "x" * 513})
        text = xbot_reply_notice.render(row)
        self.assertIn("Request correlation: ref-", text)
        self.assertIn("Turn correlation: ref-", text)
        self.assertNotIn("Session", text)
        self.assertNotIn("Authorization", text)
        tampered = xbot_reply_notice.render(row | {"request_ref": MALICIOUS, "reply_text": MALICIOUS})
        self.assertNotIn("Request correlation", tampered)
        self.assertNotIn("example.invalid", tampered)
        self.assertLess(len(tampered), 1600)
        self.assertEqual(xbot_reply_notice.render(row | {"reply_id": MALICIOUS}), "")


class ReplyNoticeGatewayTest(NoticeTestBase, unittest.IsolatedAsyncioTestCase):
    def runtime(self, settings):
        runtime = xbot_approval_gateway.ApprovalGatewayRuntime(profile_home=self.home, settings=settings)
        runtime.broker.now_fn = lambda: self.now
        return runtime

    async def test_matrix_first_with_concurrent_drains_and_no_approval_activity(self):
        settings = ON | MATRIX | TELEGRAM
        self.record(settings=settings)
        first, second = self.runtime(settings), self.runtime(settings)
        matrix, telegram = MatrixClient(), TelegramBot()
        for runtime in (first, second):
            runtime._matrix = {"client": matrix}
            runtime._telegram = {"bot": telegram}
        await asyncio.gather(first._flush_reply_notices(), second._flush_reply_notices())
        self.assertEqual(len(matrix.deliveries), 1)
        self.assertEqual(telegram.deliveries, [])
        room, event_type, content = matrix.deliveries[0]
        self.assertEqual(room, MATRIX["approval_matrix_room_id"])
        self.assertEqual(event_type, "m.room.message")
        self.assertNotIn("m.mentions", content)
        text = content["body"]
        self.assertIn("X reply outcome: posted", text)
        self.assertIn("Source tweet: 100 (https://x.com/i/status/100)", text)
        self.assertIn("Posted reply: 200 (https://x.com/i/status/200)", text)
        self.assertIn("2026-01-01T00:00:00Z", text)
        for invalid in ("approve", "deny", "✅", "❌", "one-shot", "!operator", "correlation"):
            self.assertNotIn(invalid, text)
        self.assertEqual(self.lookup()["status"], "sent")
        self.assertEqual(self.lookup()["platform"], "matrix")
        self.assertEqual(self.store.status()["counts"]["approval_requests"], 0)

    async def test_telegram_fallback_is_plain_and_disabled_drain_leaves_pending(self):
        self.record(settings=ON | TELEGRAM)
        bot = TelegramBot()
        disabled = self.runtime(TELEGRAM)
        disabled._telegram = {"bot": bot}
        await disabled._flush_reply_notices()
        self.assertEqual(self.lookup()["status"], "pending")
        enabled = self.runtime(ON | TELEGRAM)
        self.assertEqual(enabled.config.approval_cfg()["mode"], "off")
        delivered = asyncio.Event()

        async def send_message(**kwargs):
            result = await bot.send_message(**kwargs)
            delivered.set()
            return result

        enabled._telegram = {"bot": SimpleNamespace(send_message=send_message)}
        await enabled.start()
        try:
            await asyncio.wait_for(delivered.wait(), 2)
            async with asyncio.timeout(2):
                while self.lookup()["status"] == "sending":
                    await asyncio.sleep(0.01)
        finally:
            await enabled.stop()
        self.assertEqual(len(bot.deliveries), 1)
        self.assertEqual(set(bot.deliveries[0]), {"chat_id", "text"})
        self.assertIn("https://x.com/i/status/200", bot.deliveries[0]["text"])
        self.assertEqual(self.lookup()["platform"], "telegram")
        self.assertEqual(self.lookup()["status"], "sent")

    async def test_adapter_only_telegram_surface_gets_one_delivery_attempt(self):
        self.record(settings=ON | TELEGRAM)
        runtime = self.runtime(ON | TELEGRAM)
        adapter = TelegramAdapter()
        runtime._telegram = {"adapter": adapter, "bot": None}

        await runtime._flush_reply_notices()
        await runtime._flush_reply_notices()

        self.assertEqual(self.lookup()["status"], "sent")
        self.assertEqual(len(adapter.deliveries), 1)
        chat_id, text = adapter.deliveries[0]
        self.assertEqual(chat_id, TELEGRAM["approval_telegram_chat_id"])
        self.assertIn("https://x.com/i/status/200", text)

    async def test_full_notice_batch_wakes_the_next_gateway_iteration(self):
        for offset in range(6):
            self.record(str(100 + offset), str(200 + offset))
        runtime = self.runtime(ON | MATRIX)
        matrix = MatrixClient()
        runtime._matrix = {"client": matrix}
        runtime._wake = asyncio.Event()

        await runtime._flush_reply_notices()
        self.assertEqual(len(matrix.deliveries), 5)
        self.assertEqual(self.lookup("205")["status"], "pending")
        self.assertTrue(runtime._wake.is_set())

        runtime._wake.clear()
        await runtime._flush_reply_notices()
        self.assertEqual(len(matrix.deliveries), 6)
        self.assertEqual(self.lookup("205")["status"], "sent")
        self.assertFalse(runtime._wake.is_set())

    async def test_ambiguous_telegram_failure_is_terminal_and_never_falls_back(self):
        self.record(settings=ON | TELEGRAM)
        claim = self.store.get_reply_claim("100")
        runtime = self.runtime(ON | TELEGRAM)
        bot, fallback = TelegramBot(fail=True), TelegramAdapter()
        runtime._telegram = {"bot": bot, "adapter": fallback}
        with self.assertLogs("xbot_store", "WARNING") as logs:
            await runtime._flush_reply_notices()
        await runtime._flush_reply_notices()
        self.assertEqual(len(bot.deliveries), 1)
        self.assertEqual(fallback.deliveries, [])
        self.assertEqual(self.store.get_reply_claim("100"), claim)
        self.assertEqual(self.lookup()["reason"], "delivery_failed")
        self.assertNotIn("Authorization", "".join(logs.output))
        self.assertNotIn("-1001", "".join(logs.output))
