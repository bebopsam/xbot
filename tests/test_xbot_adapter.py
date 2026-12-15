"""Tests for the X platform adapter helpers (no network)."""
import asyncio
import os
import sys
import unittest
from unittest.mock import AsyncMock, patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

try:
    import adapter  # noqa: E402
    HAVE_GATEWAY = True
except Exception:  # pragma: no cover - depends on a local Hermes install
    adapter = None
    HAVE_GATEWAY = False

if HAVE_GATEWAY:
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


@unittest.skipUnless(HAVE_GATEWAY, "Hermes gateway package is not importable here")
class AdapterHelperTest(unittest.TestCase):
    def test_public_hint_is_public_and_untrusted(self):
        hint = adapter.public_hint()
        self.assertIn("public", hint.lower())
        self.assertIn("untrusted", hint.lower())
        self.assertIn("280", hint)

    def test_best_video_variant_picks_the_highest_mp4(self):
        entry = {
            "variants": [
                {"content_type": "video/mp4", "bit_rate": 100, "url": "a"},
                {"content_type": "video/mp4", "bit_rate": 900, "url": "b"},
                {"content_type": "application/x-mpegURL", "url": "c"},
            ]
        }
        self.assertEqual(adapter.XbotAdapter._best_video_variant(entry), "b")

    def test_extract_frames_without_ffmpeg_is_empty(self):
        with patch.object(adapter.shutil, "which", return_value=None):
            self.assertEqual(
                adapter.XbotAdapter._extract_frames("x.mp4", "/tmp", 0, 2), []
            )

    def test_send_refuses_an_empty_allowlist(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        cfg = {"allowlist": [], "dry_run": False}
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg):
            result = asyncio.run(instance.send("1", "hi", reply_to="5"))
        self.assertFalse(result.success)
        self.assertIn("allowlist", result.error)

    def test_send_dry_run_does_not_post(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        cfg = {"allowlist": ["alice"], "dry_run": True}
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            result = asyncio.run(instance.send("1", "@other hi", reply_to="5"))
        self.assertFalse(result.success)
        self.assertIn("dry run", result.error)
        post.assert_not_called()

    def test_platform_notices_are_private_and_suppressed(self):
        config = adapter.PlatformConfig(extra={"notice_delivery": "public"})
        instance = adapter.XbotAdapter(config)
        self.assertEqual(config.extra.get("notice_delivery"), "private")
        with patch.object(adapter.xbot_xapi, "post_tweet") as post:
            result = asyncio.run(
                instance.send_private_notice(
                    "2132741567681073398",
                    "42",
                    "No home channel is set for X",
                )
            )
        self.assertTrue(result.success)
        post.assert_not_called()

    def test_register_declares_no_home_channel_and_no_first_contact_onboarding(self):
        import dataclasses

        from gateway.platform_registry import PlatformEntry

        captured = {}

        class Ctx:
            def register_platform(self, **kwargs):
                captured.update(kwargs)

        adapter.register(Ctx())
        known = {f.name for f in dataclasses.fields(PlatformEntry)}
        if "supports_home_channel" in known:
            self.assertFalse(captured["supports_home_channel"])
        if "first_contact_onboarding" in known:
            self.assertFalse(captured["first_contact_onboarding"])


def _stream_event(
    etype="post.mention.create",
    user="alice",
    tweet_id="200",
    event_uuid="evt-200",
    conversation_id="200",
    parent=None,
):
    payload = {
        "id": tweet_id,
        "author_id": "1",
        "conversation_id": conversation_id,
        "text": "@bot hi",
    }
    includes = {"users": [{"id": "1", "username": user}]}
    if parent is not None:
        payload["referenced_tweets"] = [{"type": "replied_to", "id": parent["id"]}]
        includes["tweets"] = [parent]
    return {
        "data": {
            "event_type": etype,
            "event_uuid": event_uuid,
            "filter": {"user_id": "1"},
            "payload": payload,
            "includes": includes,
        }
    }


def _stream_cfg(**overrides):
    cfg = {
        "allowlist": ["alice"],
        "max_run": 3,
        "max_day": 20,
        "max_user_day": 1,
        "dry_run": False,
        "parent_depth": 3,
        "max_images": 4,
        "video_frames": 3,
        "allow_urls": False,
    }
    cfg.update(overrides)
    return cfg


class _FakeStreamResponse:
    def __init__(self, lines):
        self._lines = lines

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def __iter__(self):
        return iter(self._lines)


@unittest.skipUnless(HAVE_GATEWAY, "Hermes gateway package is not importable here")
class StreamAdapterTest(unittest.TestCase):
    def test_trigger_mode_defaults_to_poll_and_rejects_unknown(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("XBOT_TRIGGER_MODE", None)
            self.assertEqual(adapter._trigger_mode(), "poll")
        with patch.dict(os.environ, {"XBOT_TRIGGER_MODE": "stream"}):
            self.assertEqual(adapter._trigger_mode(), "stream")
        with patch.dict(os.environ, {"XBOT_TRIGGER_MODE": "bogus"}):
            self.assertEqual(adapter._trigger_mode(), "poll")

    def test_stream_reconcile_interval_has_floor(self):
        with patch.dict(os.environ, {"XBOT_STREAM_RECONCILE_INTERVAL": "5"}):
            self.assertEqual(adapter._stream_reconcile_interval(), 30)
        with patch.dict(os.environ, {"XBOT_STREAM_RECONCILE_INTERVAL": "broken"}):
            self.assertEqual(adapter._stream_reconcile_interval(), 300)

    def test_read_stream_once_parses_sse_and_ndjson_with_app_bearer(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        body = [
            b": keepalive\n",
            b'data: {"data":{"event_type":"post.mention.create"}}\n',
            b'{"data":{"event_type":"post.reply.create"}}\n',
        ]
        seen = []
        captured = {}

        def fake_urlopen(req, timeout=None):
            captured["authorization"] = req.get_header("Authorization")
            return _FakeStreamResponse(body)

        with patch.dict(os.environ, {"XBOT_APP_BEARER_TOKEN": "app-token"}), patch.object(
            adapter.xbot_oauth2, "get_access_token", side_effect=AssertionError("user token must not be used")
        ), patch.object(adapter, "urlopen", side_effect=fake_urlopen):
            count = instance._read_stream_once(seen.append, adapter.threading.Event())
        self.assertEqual(count, 2)
        self.assertEqual(captured["authorization"], "Bearer app-token")
        self.assertEqual([e["data"]["event_type"] for e in seen], ["post.mention.create", "post.reply.create"])

    def test_read_stream_once_requires_app_bearer(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("XBOT_APP_BEARER_TOKEN", None)
            with patch.object(adapter, "urlopen") as urlopen_mock:
                with self.assertRaises(RuntimeError) as ctx:
                    instance._read_stream_once([].append, adapter.threading.Event())
        self.assertIn("app-only bearer", str(ctx.exception))
        urlopen_mock.assert_not_called()

    def test_connect_stream_falls_back_to_poll_without_app_bearer(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())

        async def fake_poll():
            try:
                await asyncio.sleep(3600)
            except asyncio.CancelledError:
                raise

        with patch.dict(os.environ, {"XBOT_TRIGGER_MODE": "stream"}, clear=False):
            os.environ.pop("XBOT_APP_BEARER_TOKEN", None)
            with patch.object(adapter, "check_requirements", return_value=True), patch.object(
                adapter.xbot_oauth2, "has_user_token", return_value=True
            ), patch.object(adapter.xbot_oauth2, "has_app_bearer_token", return_value=False), patch.object(
                instance, "_poll_loop", side_effect=fake_poll
            ):
                async def go():
                    ok = await instance.connect()
                    mode = instance._trigger_mode
                    await instance.disconnect()
                    return ok, mode

                ok, mode = asyncio.run(go())
        self.assertTrue(ok)
        self.assertEqual(mode, "poll")

    def test_prepare_stream_event_builds_x_message_event(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {"seen_event_uuids": [], "replied_ids": [], "per_user_day": {}, "counts": {}}
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ) as save:
            message = instance._prepare_stream_event(_stream_event())
        self.assertIsNotNone(message)
        self.assertEqual(message.source.platform.value, "x")
        self.assertEqual(message.source.chat_id, "200")
        self.assertEqual(message.source.user_id, "alice")
        self.assertEqual(message.message_id, "200")
        self.assertEqual(message.text, "@bot hi")
        self.assertEqual(state["seen_event_uuids"], [])
        save.assert_not_called()

    def test_prepare_stream_event_does_not_overwrite_concurrent_state(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        original_build = instance._build_event

        def build_with_concurrent_reply(item, cfg, media_map):
            state["replied_ids"].append("100")
            state["per_user_day"]["alice"] = 1
            state["counts"]["replies"] = 1
            return original_build(item, cfg, media_map)

        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ) as save, patch.object(instance, "_build_event", side_effect=build_with_concurrent_reply):
            message = instance._prepare_stream_event(_stream_event())
        self.assertIsNotNone(message)
        save.assert_not_called()
        self.assertIn("100", state["replied_ids"])
        self.assertEqual(state["per_user_day"]["alice"], 1)
        self.assertEqual(state["counts"]["replies"], 1)

    def test_prepare_stream_event_hydrates_missing_author(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        raw = _stream_event(user="alice")
        del raw["data"]["includes"]["users"]
        state = {"seen_event_uuids": [], "replied_ids": [], "per_user_day": {}, "counts": {}}
        fetched = (
            {
                "id": "200",
                "author_id": "1",
                "conversation_id": "200",
                "text": "@bot hi",
            },
            "alice",
            {},
        )
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ), patch.object(adapter.xbot_worker, "_fetch_tweet", return_value=fetched) as fetch:
            message = instance._prepare_stream_event(raw)
        self.assertIsNotNone(message)
        self.assertEqual(message.source.user_id, "alice")
        fetch.assert_called_once_with("200")

    def test_prepare_stream_event_skips_non_allowlisted_author(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {"seen_event_uuids": [], "replied_ids": [], "per_user_day": {}, "counts": {}}
        raw = _stream_event(user="stranger")
        raw["data"]["payload"]["referenced_tweets"] = [{"type": "replied_to", "id": "400"}]
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ) as save, patch.object(adapter.xbot_worker, "_fetch_tweet") as fetch:
            message = instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        fetch.assert_not_called()
        save.assert_not_called()

    def test_prepare_stream_event_skips_owner_thread_rejection(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        raw = _stream_event(conversation_id="999")
        raw["data"]["payload"]["referenced_tweets"] = [{"type": "replied_to", "id": "999"}]
        state = {"seen_event_uuids": [], "replied_ids": [], "per_user_day": {}, "counts": {}}
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ) as save, patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=({"id": "999"}, "NASA", {})
        ), patch.dict(os.environ, {"XBOT_USER_ID": ""}):
            message = instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        save.assert_not_called()

    def test_prepare_stream_event_skips_duplicate_event_uuid(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {
            "seen_event_uuids": ["evt-200"],
            "replied_ids": [],
            "per_user_day": {},
            "counts": {},
        }
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ) as save:
            message = instance._prepare_stream_event(_stream_event())
        self.assertIsNone(message)
        save.assert_not_called()

    def test_prepare_stream_event_dry_run_does_not_dispatch_or_save(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {"seen_event_uuids": [], "replied_ids": [], "per_user_day": {}, "counts": {}}
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=_stream_cfg(dry_run=True)
        ), patch.object(adapter, "check_requirements", return_value=True), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(adapter.xbot_state, "save") as save:
            message = instance._prepare_stream_event(_stream_event())
        self.assertIsNone(message)
        save.assert_not_called()

    def test_process_stream_event_dispatches_and_records_reply_target(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ):
            asyncio.run(instance._process_stream_event(_stream_event()))
        instance.handle_message.assert_awaited_once()
        self.assertEqual(instance._last_mention["200"], "200")
        self.assertEqual(instance._authors["200"], "alice")
        self.assertIn("200", state["claims"])
        self.assertIn("evt-200", state["seen_event_uuids"])
        self.assertEqual(state["per_user_day"]["alice"], 1)

    def test_process_stream_event_duplicate_tweet_with_new_event_uuid_is_skipped(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ):
            asyncio.run(instance._process_stream_event(_stream_event(event_uuid="evt-a")))
            asyncio.run(instance._process_stream_event(_stream_event(event_uuid="evt-b")))
        instance.handle_message.assert_awaited_once()

    def test_process_stream_event_caps_second_turn_before_send(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        instance.handle_message = AsyncMock()
        with patch.object(adapter.xbot_worker, "load_config", return_value=_stream_cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ):
            asyncio.run(instance._process_stream_event(_stream_event(
                tweet_id="201", event_uuid="evt-201", conversation_id="201"
            )))
            asyncio.run(instance._process_stream_event(_stream_event(
                tweet_id="202", event_uuid="evt-202", conversation_id="202"
            )))
        instance.handle_message.assert_awaited_once()
        self.assertEqual(state["per_user_day"]["alice"], 1)

    def test_concurrent_sends_to_same_target_post_once(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        cfg = _stream_cfg()
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_state, "load", return_value=state
        ), patch.object(adapter.xbot_state, "save"), patch.object(
            adapter.xbot_xapi, "post_tweet", return_value={"data": {"id": "reply-1"}}
        ) as post:
            async def go():
                return await asyncio.gather(
                    instance.send("200", "hi", reply_to="200"),
                    instance.send("200", "hi", reply_to="200"),
                )

            results = asyncio.run(go())
        self.assertEqual(post.call_count, 1)
        self.assertEqual(sum(1 for r in results if r.success), 1)
        self.assertEqual(state["replied_ids"], ["200"])
        self.assertEqual(state["counts"]["replies"], 1)
        self.assertNotIn("200", state["claims"])

    def test_send_accepts_hermes_reply_to_message_id_metadata(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        cfg = dict(_stream_cfg(), dry_run=True)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg):
            result = asyncio.run(
                instance.send("200", "hi", metadata={"reply_to_message_id": "200"})
            )
        self.assertFalse(result.success)
        self.assertIn("dry run", result.error)

    def test_send_refuses_without_explicit_target_even_after_last_mention(self):
        instance = adapter.XbotAdapter(adapter.PlatformConfig())
        instance._last_mention["200"] = "200"
        cfg = _stream_cfg()
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            result = asyncio.run(instance.send("200", "notice"))
        self.assertFalse(result.success)
        self.assertIn("no reply target", result.error)
        post.assert_not_called()


def _approval_cfg():
    return {
        "mode": "on",
        "enabled": True,
        "valid": True,
        "errors": [],
        "targets": ("matrix",),
        "identities": {
            "matrix": {
                "platform": "matrix",
                "user_id": "@operator:test",
                "chat_id": "!ops:test",
            }
        },
        "ttl": 60,
        "max_pending": 20,
        "max_records": 1000,
        "max_audit": 5000,
    }


@unittest.skipUnless(HAVE_GATEWAY, "Hermes gateway package is not importable here")
class ApprovalAdapterTest(unittest.TestCase):
    def setUp(self):
        import tempfile

        self.td = tempfile.TemporaryDirectory()
        self.addCleanup(self.td.cleanup)
        self.env_patch = patch.dict(
            os.environ,
            {
                "XBOT_STATE_DIR": self.td.name,
                "HERMES_HOME": self.td.name,
                "XBOT_DRY_RUN": "0",
                "XBOT_ALLOWLIST": "alice",
            },
            clear=False,
        )
        self.env_patch.start()
        self.addCleanup(self.env_patch.stop)
        self.instance = adapter.XbotAdapter(adapter.PlatformConfig())
        self.approval_cfg = _approval_cfg()

    def _cfg(self, **overrides):
        cfg = _stream_cfg(
            approval_enabled=True,
            approval_config=self.approval_cfg,
        )
        cfg.update(overrides)
        return cfg

    def _broker(self):
        import xbot_approvals

        return xbot_approvals.ApprovalBroker(
            config=self.approval_cfg,
            db_path=os.path.join(self.td.name, "approvals.sqlite3"),
        )

    def _make_request(self, broker, tweet_id="700", author="stranger"):
        created = broker.create_request(
            {
                "tweet_id": tweet_id,
                "author_username": author,
                "author_id": "42",
                "conversation_id": tweet_id,
                "text": "@bot please reply",
                "source_trigger": "poll",
            },
            config=self.approval_cfg,
        )
        self.assertTrue(created["created"])
        request_id = created["request"]["request_id"]
        self.assertTrue(broker.mark_delivered(request_id, ["matrix"])["ok"])
        return request_id

    def _fresh_tweet(self, tweet_id="700", author="stranger", conversation_id=None):
        return {
            "data": {
                "id": tweet_id,
                "author_id": "42",
                "conversation_id": conversation_id or tweet_id,
                "text": "@bot please reply",
            },
            "includes": {
                "users": [{"id": "42", "username": author}],
                "tweets": [],
                "media": [],
            },
        }

    def test_non_allowlisted_stream_event_records_pending_without_turn_or_counters(self):
        import xbot_approvals

        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        raw = _stream_event(user="stranger", tweet_id="710", event_uuid="evt-710", conversation_id="710")
        with patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ) as save, patch.object(
            self.instance, "_build_event"
        ) as build, patch.object(
            self.instance, "handle_message", AsyncMock()
        ) as handle, patch.object(
            adapter.xbot_worker, "generate_reply"
        ) as llm, patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            message = self.instance._prepare_stream_event(raw)
        self.assertIsNone(message)
        build.assert_not_called()
        handle.assert_not_awaited()
        llm.assert_not_called()
        post.assert_not_called()
        save.assert_not_called()
        self.assertEqual(state["claims"], {})
        self.assertEqual(state["per_user_day"], {})
        self.assertEqual(state["counts"], {})
        self.assertEqual(state["seen_event_uuids"], [])
        pending = xbot_approvals.ApprovalBroker(
            config=self.approval_cfg,
            db_path=os.path.join(self.td.name, "approvals.sqlite3"),
        ).list_requests(limit=10)
        self.assertEqual(len(pending), 1)
        self.assertEqual(pending[0]["tweet_id"], "710")
        self.assertEqual(pending[0]["status"], "delivering")
        # Prompt delivery is private; X is still untouched.
        captured = {}

        async def deliver(channel, identity, request, prompt):
            captured.update(channel=channel, prompt=prompt)
            return {"ok": True, "message_id": "m-1"}

        with patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), patch.object(
            self.instance, "_deliver_approval_prompt_channel", side_effect=deliver
        ):
            asyncio.run(self.instance._deliver_approval_prompts())
        self.assertEqual(captured["channel"], "matrix")
        self.assertIn("UNTRUSTED TWEET TEXT", captured["prompt"])
        self.assertIn("@stranger", captured["prompt"])
        delivered = xbot_approvals.ApprovalBroker(
            config=self.approval_cfg,
            db_path=os.path.join(self.td.name, "approvals.sqlite3"),
        ).get_request(pending[0]["request_id"])
        self.assertEqual(delivered["status"], "pending")

    def test_non_allowlisted_poll_mention_records_pending_without_turn_or_counters(self):
        import xbot_approvals
        import xbot_state

        data = {
            "data": [
                {
                    "id": "715",
                    "author_id": "42",
                    "conversation_id": "715",
                    "text": "@bot poll hello",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
        }
        with patch.dict(os.environ, {"XBOT_USER_ID": "1"}, clear=False), patch.object(
            adapter.xbot_worker, "load_config", return_value=self._cfg()
        ), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(
            adapter.xbot_xapi, "get_mentions", return_value=data
        ), patch.object(
            self.instance, "handle_message", AsyncMock()
        ) as handle, patch.object(
            adapter.xbot_worker, "generate_reply"
        ) as llm, patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            events = self.instance._poll_once()
        self.assertEqual(events, [])
        handle.assert_not_awaited()
        llm.assert_not_called()
        post.assert_not_called()
        state = xbot_state.load()
        self.assertEqual(state["since_id"], "715")
        self.assertEqual(state["claims"], {})
        self.assertEqual(state["per_user_day"], {})
        self.assertEqual(state["counts"], {})
        self.assertEqual(state["seen_event_uuids"], [])
        records = xbot_approvals.ApprovalBroker(
            config=self.approval_cfg,
            db_path=os.path.join(self.td.name, "approvals.sqlite3"),
        ).list_requests(limit=10)
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["tweet_id"], "715")
        self.assertEqual(records[0]["status"], "delivering")

    def test_duplicate_stream_event_does_not_create_duplicate_request(self):
        import xbot_approvals

        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        raw = _stream_event(user="stranger", tweet_id="711", event_uuid="evt-711", conversation_id="711")
        with patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg()), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ):
            self.instance._prepare_stream_event(raw)
            self.instance._prepare_stream_event(raw)
        records = xbot_approvals.ApprovalBroker(
            config=self.approval_cfg,
            db_path=os.path.join(self.td.name, "approvals.sqlite3"),
        ).list_requests(limit=10)
        self.assertEqual(len(records), 1)

    def test_empty_allowlist_and_dry_run_do_not_create_requests(self):
        import xbot_approvals

        state = {
            "seen_event_uuids": [],
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
        }
        raw = _stream_event(user="stranger", tweet_id="712", event_uuid="evt-712", conversation_id="712")
        with patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg(allowlist=[])), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ):
            self.assertIsNone(self.instance._prepare_stream_event(raw))
        with patch.object(adapter.xbot_worker, "load_config", return_value=self._cfg(dry_run=True)), patch.object(
            adapter, "check_requirements", return_value=True
        ), patch.object(adapter.xbot_state, "load", return_value=state), patch.object(
            adapter.xbot_state, "save"
        ):
            self.assertIsNone(self.instance._prepare_stream_event(raw))
        broker = xbot_approvals.ApprovalBroker(
            config=self.approval_cfg,
            db_path=os.path.join(self.td.name, "approvals.sqlite3"),
        )
        self.assertEqual(broker.list_requests(limit=10), [])

    def test_approved_request_regates_claims_and_dispatches_once(self):
        import xbot_approvals
        import xbot_state

        broker = self._broker()
        request_id = self._make_request(broker)
        decided = broker.decide(
            request_id,
            "approve",
            {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"},
        )
        self.assertTrue(decided["ok"])
        self.instance.handle_message = AsyncMock()
        cfg = self._cfg(parent_depth=0, max_images=0, video_frames=0)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=self._fresh_tweet()
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet"
        ) as fetch:
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_awaited_once()
        fetch.assert_not_called()
        message = self.instance.handle_message.await_args.args[0]
        self.assertEqual(message.message_id, "700")
        self.assertEqual(message.source.user_id, "stranger")
        if hasattr(message.source, "role_authorized"):
            self.assertTrue(message.source.role_authorized)
        state = xbot_state.load()
        self.assertIn("700", state["claims"])
        self.assertEqual(state["counts"]["replies"], 1)
        self.assertEqual(state["per_user_day"]["stranger"], 1)
        record = broker.get_request(request_id)
        self.assertEqual(record["status"], "dispatched")
        # Replay does not dispatch a second turn.
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=self._fresh_tweet()
        ):
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_awaited_once()

    def test_approved_dispatch_rechecks_dry_run_and_allowlist(self):
        import xbot_approvals

        broker = self._broker()
        actor = {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"}
        self.instance.handle_message = AsyncMock()
        r_dry = self._make_request(broker, "720")
        broker.decide(r_dry, "approve", actor)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self._cfg(dry_run=True)
        ), patch.object(adapter.xbot_xapi, "get_tweet") as get_tweet:
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_not_awaited()
        get_tweet.assert_not_called()
        self.assertEqual(broker.get_request(r_dry)["status"], "denied")
        self.assertEqual(broker.get_request(r_dry)["reason"], "dry_run")
        r_allow = self._make_request(broker, "721")
        broker.decide(r_allow, "approve", actor)
        with patch.object(
            adapter.xbot_worker, "load_config", return_value=self._cfg(allowlist=[])
        ):
            asyncio.run(self.instance._process_approved_requests())
        self.assertEqual(broker.get_request(r_allow)["status"], "denied")
        self.assertEqual(broker.get_request(r_allow)["reason"], "empty_allowlist")
        self.instance.handle_message.assert_not_awaited()

    def test_approved_dispatch_rechecks_caps_and_owner_thread(self):
        import xbot_approvals
        import xbot_state

        broker = self._broker()
        actor = {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"}
        self.instance.handle_message = AsyncMock()
        cap_id = self._make_request(broker, "730")
        broker.decide(cap_id, "approve", actor)
        cfg = self._cfg(parent_depth=0, max_images=0, video_frames=0, max_day=1)
        state = xbot_state.load()
        state["counts"] = {"replies": 1}
        xbot_state.save(state)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=self._fresh_tweet("730")
        ), patch.object(adapter.xbot_worker, "_fetch_tweet"):
            asyncio.run(self.instance._process_approved_requests())
        self.assertEqual(broker.get_request(cap_id)["status"], "denied")
        self.assertEqual(broker.get_request(cap_id)["reason"], "dedupe_or_cap")
        self.instance.handle_message.assert_not_awaited()

        # Reset cap and test third-party thread rejection.
        state = xbot_state.load()
        state["counts"] = {"replies": 0}
        xbot_state.save(state)
        thread_id = self._make_request(broker, "731")
        broker.decide(thread_id, "approve", actor)
        thread_tweet = self._fresh_tweet("731", conversation_id="999")
        thread_tweet["data"]["referenced_tweets"] = [{"type": "replied_to", "id": "999"}]
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=thread_tweet
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet", return_value=({"id": "999"}, "other", {})
        ):
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_not_awaited()
        self.assertEqual(broker.get_request(thread_id)["status"], "denied")
        self.assertEqual(broker.get_request(thread_id)["reason"], "owner_thread")
        self.assertEqual(xbot_state.load()["counts"]["replies"], 0)

    def test_approved_dispatch_denies_when_tweet_text_changed(self):
        import xbot_approvals
        import xbot_state

        broker = self._broker()
        request_id = self._make_request(broker, "745")
        broker.decide(
            request_id,
            "approve",
            {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"},
        )
        self.instance.handle_message = AsyncMock()
        changed = self._fresh_tweet("745")
        changed["data"]["text"] = "@bot edited after prompt"
        cfg = self._cfg(parent_depth=0, max_images=0, video_frames=0)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=changed
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_not_awaited()
        post.assert_not_called()
        record = broker.get_request(request_id)
        self.assertEqual(record["status"], "denied")
        self.assertEqual(record["reason"], "mention_changed")
        state = xbot_state.load()
        self.assertEqual(state.get("claims"), {})
        self.assertEqual(state.get("counts"), {})

    def test_approved_dispatch_exception_releases_claim_and_fails_terminal(self):
        import xbot_approvals
        import xbot_state

        broker = self._broker()
        request_id = self._make_request(broker, "746")
        broker.decide(
            request_id,
            "approve",
            {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"},
        )
        self.instance.handle_message = AsyncMock(
            side_effect=RuntimeError("turn crashed")
        )
        cfg = self._cfg(parent_depth=0, max_images=0, video_frames=0)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=self._fresh_tweet("746")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post:
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_awaited_once()
        post.assert_not_called()
        record = broker.get_request(request_id)
        self.assertEqual(record["status"], "failed")
        self.assertIn("dispatch_exception", record["reason"])
        state = xbot_state.load()
        self.assertEqual(state.get("claims"), {})
        self.assertEqual(state.get("counts"), {"replies": 0})
        self.assertEqual(state.get("per_user_day"), {"stranger": 0})

    def test_send_guard_fails_closed_when_approval_disabled_or_request_not_ready(self):
        import xbot_approvals

        broker = self._broker()
        actor = {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"}
        self._make_request(broker, "741")
        disabled_cfg = dict(
            self.approval_cfg, mode="off", enabled=False, valid=False, errors=[]
        )
        cfg = self._cfg(
            approval_enabled=False,
            approval_config=disabled_cfg,
            max_images=0,
            video_frames=0,
        )
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            result = asyncio.run(
                self.instance.send("741", "public reply", reply_to="741")
            )
        self.assertFalse(result.success)
        self.assertIn("approval", result.error)
        post.assert_not_called()

        request2 = self._make_request(broker, "742")
        broker.decide(request2, "approve", actor)
        self.assertTrue(broker.claim_for_dispatch(request2, self.approval_cfg)["ok"])
        self.instance._approved_dispatch_targets["742"] = request2
        self.instance._active_approval_config = self.approval_cfg
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            result2 = asyncio.run(
                self.instance.send("742", "public reply", reply_to="742")
            )
        self.assertFalse(result2.success)
        self.assertIn("approval", result2.error)
        post.assert_not_called()

    def test_disabled_startup_cleanup_terminalizes_stale_requests(self):
        import xbot_approvals

        broker = self._broker()
        actor = {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"}
        approved_id = self._make_request(broker, "770")
        broker.decide(approved_id, "approve", actor)
        dispatching_id = self._make_request(broker, "771")
        broker.decide(dispatching_id, "approve", actor)
        self.assertTrue(
            broker.claim_for_dispatch(dispatching_id, self.approval_cfg)["ok"]
        )
        created = broker.create_request(
            {
                "tweet_id": "773",
                "author_username": "stranger",
                "author_id": "42",
                "conversation_id": "773",
                "text": "@bot delivering",
                "source_trigger": "poll",
            },
            config=self.approval_cfg,
        )
        self.assertTrue(created["created"])
        delivering_id = created["request"]["request_id"]
        disabled_cfg = dict(
            self.approval_cfg, mode="off", enabled=False, valid=False, errors=[]
        )
        asyncio.run(self.instance._recover_disabled_approvals(disabled_cfg))
        self.assertEqual(broker.get_request(approved_id)["status"], "denied")
        self.assertEqual(broker.get_request(approved_id)["reason"], "approval_disabled")
        self.assertEqual(broker.get_request(dispatching_id)["status"], "failed")
        self.assertEqual(
            broker.get_request(dispatching_id)["reason"], "interrupted_dispatch"
        )
        self.assertEqual(broker.get_request(delivering_id)["status"], "delivery_failed")
        self.assertEqual(
            broker.get_request(delivering_id)["reason"], "interrupted_delivery"
        )

    def test_pending_request_cannot_be_posted_before_approval(self):
        import xbot_approvals

        broker = self._broker()
        self._make_request(broker, "740")
        cfg = self._cfg(max_images=0, video_frames=0)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "post_tweet"
        ) as post:
            result = asyncio.run(self.instance.send("740", "public reply", reply_to="740"))
        self.assertFalse(result.success)
        self.assertIn("approval", result.error)
        post.assert_not_called()

    def test_x_failure_after_approve_is_terminal_and_not_replayed(self):
        import xbot_approvals
        import xbot_state

        broker = self._broker()
        request_id = self._make_request(broker, "750")
        broker.decide(
            request_id,
            "approve",
            {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"},
        )
        cfg = self._cfg(parent_depth=0, max_images=0, video_frames=0)
        self.instance.handle_message = AsyncMock()

        async def send_and_fail(event):
            await self.instance.send("750", "reply", reply_to="750")

        self.instance.handle_message.side_effect = send_and_fail
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=self._fresh_tweet("750")
        ), patch.object(
            adapter.xbot_worker, "_fetch_tweet"
        ), patch.object(
            adapter.xbot_xapi, "post_tweet", side_effect=RuntimeError("x api down")
        ) as post:
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_awaited_once()
        post.assert_called_once()
        record = broker.get_request(request_id)
        self.assertEqual(record["status"], "failed")
        self.assertIn("x api", record["reason"])
        state = xbot_state.load()
        self.assertIn("750", state["claims"])
        self.assertTrue(state["claims"]["750"]["send_started"])
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=self._fresh_tweet("750")
        ), patch.object(adapter.xbot_xapi, "post_tweet") as post2:
            asyncio.run(self.instance._process_approved_requests())
        self.instance.handle_message.assert_awaited_once()
        post2.assert_not_called()

    def test_approved_request_survives_restart_and_dispatches_after_reconnect(self):
        import xbot_approvals

        broker = self._broker()
        request_id = self._make_request(broker, "760")
        broker.decide(
            request_id,
            "approve",
            {"platform": "matrix", "user_id": "@operator:test", "chat_id": "!ops:test"},
        )
        fresh = adapter.XbotAdapter(adapter.PlatformConfig())
        fresh.handle_message = AsyncMock()
        cfg = self._cfg(parent_depth=0, max_images=0, video_frames=0)
        with patch.object(adapter.xbot_worker, "load_config", return_value=cfg), patch.object(
            adapter.xbot_xapi, "get_tweet", return_value=self._fresh_tweet("760")
        ), patch.object(adapter.xbot_worker, "_fetch_tweet"):
            asyncio.run(fresh._process_approved_requests())
        fresh.handle_message.assert_awaited_once()
        self.assertEqual(broker.get_request(request_id)["status"], "dispatched")


if __name__ == "__main__":
    unittest.main()
