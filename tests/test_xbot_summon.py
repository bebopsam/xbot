"""Regression tests for the #123 reply summon preflight (offline, stdlib only)."""
import asyncio
import os
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)
TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
if TESTS_DIR not in sys.path:
    sys.path.insert(0, TESTS_DIR)

import gateway_stub  # noqa: E402

gateway_stub.ensure_gateway_stub()

import xbot_approval  # noqa: E402
import xbot_dispatch  # noqa: E402
import xbot_events  # noqa: E402
import xbot_ingress  # noqa: E402
import xbot_operator_reply  # noqa: E402
import xbot_quoted  # noqa: E402
import xbot_rate_limit  # noqa: E402
import xbot_store  # noqa: E402
import xbot_summon  # noqa: E402
import xbot_worker  # noqa: E402
import xbot_xapi  # noqa: E402

try:
    import adapter  # noqa: E402
except Exception:  # pragma: no cover - depends on gateway import path
    adapter = None


class SummonUnitTest(unittest.TestCase):
    def _tweet(self, **overrides):
        tweet = {
            "id": "100",
            "author_id": "42",
            "conversation_id": "100",
            "text": "@zero_two_bot hello",
            "entities": {
                "mentions": [{"id": "999", "username": "zero_two_bot"}]
            },
        }
        tweet.update(overrides)
        return tweet

    def test_bot_author_passes(self):
        res = xbot_summon.check_target_summon(
            self._tweet(author_id="999", entities={"mentions": []}),
            bot_id="999",
            bot_name="zero_two_bot",
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["method"], "bot_author")

    def test_base_entity_mention_passes(self):
        res = xbot_summon.check_target_summon(
            self._tweet(), bot_id="999", bot_name="zero_two_bot"
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["method"], "base_mention")

    def test_note_tweet_only_mention_is_not_summoned(self):
        tweet = self._tweet(
            text="long text truncated...",
            entities={"mentions": []},
            note_tweet={
                "text": "long body ... @zero_two_bot reply please",
                "entities": {
                    "mentions": [{"id": "999", "username": "zero_two_bot"}]
                },
            },
        )
        res = xbot_summon.check_target_summon(
            tweet, bot_id="999", bot_name="zero_two_bot"
        )
        self.assertFalse(res["ok"], res)
        self.assertEqual(res["code"], xbot_summon.CODE_NOT_SUMMONED)
        self.assertEqual(res["detail"], "no_base_mention_or_quote")
        self.assertIn("base", res["guidance"].lower())
        # Read-path helpers still prefer note_tweet for detection/drafting.
        self.assertIn("@zero_two_bot", xbot_xapi.tweet_text(tweet))
        self.assertEqual(xbot_xapi.tweet_base_mentions(tweet), [])

    def test_quote_of_bot_passes_with_verified_author(self):
        tweet = self._tweet(
            entities={"mentions": []},
            referenced_tweets=[{"type": "quoted", "id": "50"}],
        )
        res = xbot_summon.check_target_summon(
            tweet,
            bot_id="999",
            bot_name="zero_two_bot",
            included_tweets={"50": {"id": "50", "author_id": "999", "text": "bot"}},
            users={"999": {"id": "999", "username": "zero_two_bot"}},
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["method"], "bot_quote")

    def test_unresolved_quote_fails_closed(self):
        tweet = self._tweet(
            entities={"mentions": []},
            referenced_tweets=[{"type": "quoted", "id": "50"}],
        )

        def failing_fetch(_tweet_id):
            raise xbot_xapi.XApiError("HTTP 404", 404)

        res = xbot_summon.check_target_summon(
            tweet,
            bot_id="999",
            bot_name="zero_two_bot",
            fetch=failing_fetch,
        )
        self.assertFalse(res["ok"], res)
        self.assertEqual(res["code"], xbot_summon.CODE_FAILED)
        self.assertIn("404", res["detail"])

    def test_quote_author_id_and_handle_conflict_fails_closed(self):
        tweet = self._tweet(
            entities={"mentions": []},
            referenced_tweets=[{"type": "quoted", "id": "50"}],
        )
        res = xbot_summon.check_target_summon(
            tweet,
            bot_id="999",
            bot_name="zero_two_bot",
            included_tweets={"50": {"id": "50", "author_id": "999", "text": "x"}},
            users={"999": {"id": "999", "username": "impostor"}},
        )
        self.assertFalse(res["ok"], res)
        self.assertEqual(res["code"], xbot_summon.CODE_FAILED)
        self.assertEqual(res["detail"], "bot_identity_mismatch")

    def test_handle_only_bot_identity_fails_closed(self):
        res = xbot_summon.check_target_summon(
            self._tweet(), bot_id="", bot_name="zero_two_bot"
        )
        self.assertFalse(res["ok"], res)
        self.assertEqual(res["detail"], "bot_identity_unavailable")

    def test_quote_of_non_bot_is_not_summoned(self):
        tweet = self._tweet(
            entities={"mentions": []},
            referenced_tweets=[{"type": "quoted", "id": "50"}],
        )
        res = xbot_summon.check_target_summon(
            tweet,
            bot_id="999",
            bot_name="zero_two_bot",
            included_tweets={"50": {"id": "50", "author_id": "43", "text": "other"}},
            users={"43": {"id": "43", "username": "stranger"}},
        )
        self.assertFalse(res["ok"], res)
        self.assertEqual(res["code"], xbot_summon.CODE_NOT_SUMMONED)

    def test_quote_transient_lookup_failure_sets_transient_flag(self):
        tweet = self._tweet(
            entities={"mentions": []},
            referenced_tweets=[{"type": "quoted", "id": "50"}],
        )

        def timeout_fetch(_tweet_id):
            raise TimeoutError("timed out")

        with patch.object(xbot_quoted.time, "sleep", return_value=None):
            res = xbot_summon.check_target_summon(
                tweet,
                bot_id="999",
                bot_name="zero_two_bot",
                fetch=timeout_fetch,
            )
        self.assertFalse(res["ok"], res)
        self.assertEqual(res["code"], xbot_summon.CODE_FAILED)
        self.assertTrue(res["transient"], res)
        self.assertEqual(res["attempts"], 2)

    def test_plain_tweet_without_entities_fails_closed(self):
        tweet = {"id": "5", "author_id": "42", "text": "hello there"}
        ok, res = xbot_summon.enforce_for_reply(
            tweet, bot_id="999", bot_name="zero_two_bot"
        )
        self.assertFalse(ok, res)
        self.assertEqual(res["code"], xbot_summon.CODE_NOT_SUMMONED)
        self.assertNotEqual(res.get("method"), "legacy_payload")

    def test_short_quote_without_entities_key_fails_closed(self):
        tweet = {
            "id": "721",
            "author_id": "42",
            "text": "quoting someone",
            "referenced_tweets": [{"type": "quoted", "id": "50"}],
        }
        ok, res = xbot_summon.enforce_for_reply(
            tweet,
            bot_id="999",
            bot_name="zero_two_bot",
            included_tweets={"50": {"id": "50", "author_id": "43", "text": "other"}},
            users={"43": {"id": "43", "username": "stranger"}},
        )
        self.assertFalse(ok, res)
        self.assertEqual(res["code"], xbot_summon.CODE_NOT_SUMMONED)

    def test_raw_text_handle_in_url_never_authorizes(self):
        tweet = {
            "id": "722",
            "author_id": "42",
            "text": "see https://x.com/@zero_two_bot",
        }
        ok, res = xbot_summon.enforce_for_reply(
            tweet, bot_id="999", bot_name="zero_two_bot"
        )
        self.assertFalse(ok, res)
        self.assertEqual(res["code"], xbot_summon.CODE_NOT_SUMMONED)

    def test_numeric_only_config_passes_bot_author_and_quote_paths(self):
        # XBOT_BOT_USERNAME is optional; a blank handle must not turn a
        # numeric-id match into a mismatch.
        bot_author = {"id": "10", "author_id": "999", "text": "hi"}
        res = xbot_summon.check_target_summon(
            bot_author,
            bot_id="999",
            bot_name="",
            users={"999": {"id": "999", "username": "zero_two_bot"}},
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["method"], "bot_author")
        quoted = {
            "id": "11",
            "author_id": "42",
            "text": "quote",
            "entities": {"mentions": []},
            "referenced_tweets": [{"type": "quoted", "id": "50"}],
        }
        res = xbot_summon.check_target_summon(
            quoted,
            bot_id="999",
            bot_name="",
            included_tweets={"50": {"id": "50", "author_id": "999", "text": "bot"}},
            users={"999": {"id": "999", "username": "zero_two_bot"}},
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["method"], "bot_quote")
        mention = {
            "id": "12",
            "author_id": "42",
            "text": "hi",
            "entities": {"mentions": [{"id": "999", "username": "zero_two_bot"}]},
        }
        res = xbot_summon.check_target_summon(
            mention, bot_id="999", bot_name=""
        )
        self.assertTrue(res["ok"], res)
        self.assertEqual(res["method"], "base_mention")

    def test_preflight_missing_credentials_fails_closed(self):
        # No fetch provided and no credentials: fail closed, never "summoned".
        with patch.dict(
            os.environ,
            {
                "HOME": "/nonexistent",
                "HERMES_HOME": "/nonexistent",
                "XBOT_TOKEN_FILE": "",
                "XBOT_ACCESS_TOKEN": "",
                "XBOT_ACCESS_SECRET": "",
                "XBOT_CONSUMER_KEY": "",
                "XBOT_CONSUMER_SECRET": "",
                "XBOT_USER_ACCESS_TOKEN": "",
                "XBOT_APP_BEARER_TOKEN": "",
                "XBOT_USER_ID": "999",
            },
            clear=False,
        ), patch.object(
            xbot_xapi, "credentials_present", return_value=False
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_tweet",
            side_effect=xbot_xapi.XApiError("missing credentials"),
        ):
            res = xbot_summon.preflight_target("123", require_credentials=True)
        self.assertFalse(res["ok"], res)
        self.assertEqual(res["code"], "summon_check_failed")
        self.assertEqual(res["detail"], "credentials_unavailable")

    def test_preflight_bot_author_and_quote_pass_with_numeric_only_env(self):
        with patch.dict(
            os.environ,
            {"XBOT_USER_ID": "999", "XBOT_BOT_USERNAME": ""},
            clear=False,
        ):
            author_res = xbot_summon.preflight_target(
                "40",
                fetch=lambda _tid: (
                    {"id": "40", "author_id": "999", "text": "bot post"},
                    "zero_two_bot",
                    {},
                ),
            )
            self.assertTrue(author_res["ok"], author_res)
            self.assertEqual(author_res["method"], "bot_author")
            quoted = {
                "id": "41",
                "author_id": "42",
                "text": "quoting the bot",
                "entities": {"mentions": []},
                "referenced_tweets": [{"type": "quoted", "id": "50"}],
            }

            def fetch(tweet_id):
                if str(tweet_id) == "41":
                    return (quoted, "alice", {})
                if str(tweet_id) == "50":
                    return (
                        {"id": "50", "author_id": "999", "text": "bot post"},
                        "zero_two_bot",
                        {},
                    )
                raise AssertionError(f"unexpected fetch {tweet_id}")

            quote_res = xbot_summon.preflight_target("41", fetch=fetch)
        self.assertTrue(quote_res["ok"], quote_res)
        self.assertEqual(quote_res["method"], "bot_quote")

    def test_rejection_records_bounded_redacted_audit_row(self):
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            res = {
                "ok": False,
                "code": "reply_not_summoned",
                "detail": "no_base_mention_or_quote",
                "transient": False,
            }
            self.assertTrue(
                xbot_summon.record_rejection(
                    store, res, tweet_id="300", path="test_path"
                )
            )
            with store.read() as conn:
                rows = conn.execute(
                    "SELECT action, detail FROM store_audit"
                    " WHERE action='summon_preflight_rejected'"
                ).fetchall()
            self.assertEqual(len(rows), 1)
            detail = rows[0]["detail"]
            self.assertIn("reply_not_summoned", detail)
            self.assertIn("guidance=", detail)
            self.assertIn(xbot_summon.GUIDANCE, detail)
            self.assertLessEqual(len(detail), xbot_summon.MAX_AUDIT_DETAIL_CHARS)

    def test_record_rejection_keeps_full_guidance_at_max_length(self):
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            res = {
                "ok": False,
                "code": "summon_check_failed",
                "detail": "target_lookup_failed",
                "transient": True,
            }
            self.assertTrue(
                xbot_summon.record_rejection(
                    store,
                    res,
                    tweet_id="1234567890123456789",
                    path="operator_prewrite",
                )
            )
            with store.read() as conn:
                rows = conn.execute(
                    "SELECT detail FROM store_audit"
                    " WHERE action='summon_preflight_rejected'"
                ).fetchall()
            self.assertEqual(len(rows), 1)
            detail = rows[0]["detail"]
            self.assertLessEqual(len(detail), xbot_summon.MAX_AUDIT_DETAIL_CHARS)
            self.assertIn(xbot_summon.GUIDANCE, detail)
            self.assertIn("path=operator_prewrite", detail)
            self.assertIn("tweet=1234567890123456789", detail)
            self.assertIn("code=summon_check_failed", detail)
            self.assertIn("transient=1", detail)
            self.assertIn("detail=", detail)
            # Guidance must never be truncated away even with the longest fields.
            self.assertTrue(detail.startswith("guidance="))
            self.assertIn(xbot_summon.GUIDANCE, detail)

    def test_record_rejection_clips_detail_not_guidance_for_long_path(self):
        with tempfile.TemporaryDirectory() as td:
            store = xbot_store.open_store(state_dir=td)
            res = {
                "ok": False,
                "code": "summon_check_failed",
                "detail": "a" * 400,
                "transient": False,
            }
            self.assertTrue(
                xbot_summon.record_rejection(
                    store,
                    res,
                    tweet_id="9" * 64,
                    path="p" * 80,
                )
            )
            with store.read() as conn:
                detail = conn.execute(
                    "SELECT detail FROM store_audit"
                    " WHERE action='summon_preflight_rejected'"
                ).fetchone()["detail"]
            self.assertLessEqual(len(detail), xbot_summon.MAX_AUDIT_DETAIL_CHARS)
            self.assertIn(xbot_summon.GUIDANCE, detail)
            self.assertIn("code=summon_check_failed", detail)


class SummonEventGateTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {
                "HOME": self.td,
                "HERMES_HOME": self.td,
                "XBOT_STATE_DIR": os.path.join(self.td, "state"),
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "zero_two_bot",
                "XBOT_OWNER_USER_IDS": "",
                "XBOT_OWNER_HANDLES": "",
                "XBOT_OPTOUT_KEYWORDS": "",
            },
            clear=False,
        )
        self._env.start()
        self._profile = patch.object(
            xbot_events.xbot_settings,
            "default_profile_home",
            return_value=os.path.join(self.td, "home"),
        )
        self._profile.start()
        self.store = xbot_store.open_store(state_dir=os.path.join(self.td, "state"))
        self.cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 1,
            "dry_run": False,
            "allow_urls": False,
        }

    def tearDown(self):
        self._profile.stop()
        self._env.stop()
        self._td.cleanup()

    def _raw(self, *, entities, note_tweet=None, author_id="42", tweet_id="300"):
        payload = {
            "id": tweet_id,
            "author_id": author_id,
            "conversation_id": tweet_id,
            "text": "@zero_two_bot hi" if entities else "long text ...",
            "entities": entities,
            "referenced_tweets": [],
        }
        if note_tweet is not None:
            payload["note_tweet"] = note_tweet
            payload["text"] = "truncated base text..."
        return {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": f"evt-{tweet_id}",
                "payload": payload,
                "includes": {
                    "users": [{"id": author_id, "username": "alice"}]
                },
            }
        }

    def test_note_tweet_only_mention_rejects_before_generate_claim_or_post(self):
        norm = xbot_events.normalize_event(
            self._raw(
                entities={"mentions": []},
                note_tweet={
                    "text": "long body mentions @zero_two_bot at the tail",
                    "entities": {
                        "mentions": [{"id": "999", "username": "zero_two_bot"}]
                    },
                },
            )
        )
        with patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            side_effect=AssertionError("no drafting/reply for unsummoned target"),
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            side_effect=AssertionError("zero X writes"),
        ) as post:
            result = xbot_events.handle_event(norm, self.cfg, store=self.store)
        self.assertFalse(result["handled"], result)
        self.assertTrue(result.get("gate_rejected"))
        self.assertIn("reply_not_summoned", result["reason"])
        self.assertEqual(result["summon_code"], "reply_not_summoned")
        post.assert_not_called()
        self.assertIsNone(self.store.get_reply_claim("300"))
        day = xbot_store.utc_day(self.store.now())
        self.assertEqual(self.store.usage_count("reply", "", day), 0)
        self.assertEqual(self.store.usage_count("reply", "42", day), 0)
        self.assertFalse(self.store.has_event("evt-300"))

    def test_base_entity_mention_keeps_reply_flow(self):
        norm = xbot_events.normalize_event(
            self._raw(
                entities={
                    "mentions": [{"id": "999", "username": "zero_two_bot"}]
                }
            )
        )
        with patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "r1"}},
        ) as post:
            result = xbot_events.handle_event(norm, self.cfg, store=self.store)
        self.assertTrue(result["handled"], result)
        self.assertTrue(result["posted"])
        post.assert_called_once_with("ok", reply_to="300")

    def test_blank_env_base_mention_keeps_reply_flow_with_cached_account_id(self):
        xbot_rate_limit.remember_account_id(os.path.join(self.td, "home"), "999")
        norm = xbot_events.normalize_event(
            self._raw(
                entities={
                    "mentions": [{"id": "999", "username": "zero_two_bot"}]
                }
            )
        )
        with patch.dict(os.environ, {"XBOT_USER_ID": ""}, clear=False), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "r1"}},
        ) as post:
            result = xbot_events.handle_event(norm, self.cfg, store=self.store)
        self.assertTrue(result["handled"], result)
        post.assert_called_once_with("ok", reply_to="300")

    def test_non_allowlisted_note_tweet_only_mention_creates_no_approval(self):
        norm = xbot_events.normalize_event(
            self._raw(
                author_id="43",
                entities={"mentions": []},
                note_tweet={
                    "text": "long body mentions @zero_two_bot at the tail",
                    "entities": {
                        "mentions": [{"id": "999", "username": "zero_two_bot"}]
                    },
                },
            )
        )
        cfg = dict(self.cfg, allowlist=["42"])
        with patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            return_value=(True, ""),
        ):
            result = xbot_events.handle_event(norm, cfg, store=self.store)
        self.assertFalse(result["handled"], result)
        self.assertTrue(result.get("gate_rejected"))
        self.assertIn("reply_not_summoned", result["reason"])
        broker = xbot_approval.ApprovalBroker(
            profile_home=os.path.join(self.td, "home")
        )
        self.assertEqual(broker.list_requests(), [])

    def _tweet_with_events(self, tweet_id="305", author_id="43", entities=None):
        return {
            "id": tweet_id,
            "author_id": author_id,
            "conversation_id": tweet_id,
            "text": "hello @zero_two_bot",
            "entities": entities if entities is not None else {"mentions": []},
        }

    def test_event_override_optout_rejection_preserves_real_reason(self):
        norm = xbot_events.normalize_event(
            self._raw(
                author_id="43",
                entities={"mentions": []},
                note_tweet={
                    "text": "long body mentions @zero_two_bot at the tail",
                    "entities": {
                        "mentions": [{"id": "999", "username": "zero_two_bot"}]
                    },
                },
            )
        )
        cfg = dict(self.cfg, allowlist=["42"])
        real_eval = xbot_events.xbot_optout.evaluate_suppression
        calls = {"n": 0}

        def eval_then_suppress(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                return {
                    "blocked": False,
                    "suppressed": False,
                    "code": "",
                    "reason": "",
                    "keyword": "",
                    "error": "",
                }
            return {
                "blocked": True,
                "suppressed": True,
                "code": "keyword",
                "reason": "opt-out keyword matched",
                "keyword": "stop",
                "error": "",
            }

        with patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            return_value=(True, ""),
        ), patch.object(
            xbot_events.xbot_optout,
            "evaluate_suppression",
            side_effect=eval_then_suppress,
        ), patch.object(
            xbot_summon,
            "enforce_for_reply",
            return_value=(True, {"ok": True, "code": "summoned", "method": "x"}),
        ):
            # The override pre-check passes; submit_reply_request then returns
            # a non-summon gate rejection (opt-out) that must not be misreported.
            result = xbot_events.handle_event(norm, cfg, store=self.store)
        self.assertFalse(result["handled"], result)
        self.assertTrue(result.get("gate_rejected"), result)
        self.assertEqual(result["reason"], "opt-out keyword matched")
        self.assertNotIn("summon_code", result)
        self.assertNotIn("guidance", result)
        self.assertEqual(result.get("optout_code"), "keyword")

    def test_event_override_summon_rejection_keeps_summon_fields(self):
        norm = xbot_events.normalize_event(
            self._raw(
                author_id="43",
                entities={"mentions": []},
                note_tweet={
                    "text": "long body mentions @zero_two_bot at the tail",
                    "entities": {
                        "mentions": [{"id": "999", "username": "zero_two_bot"}]
                    },
                },
            )
        )
        cfg = dict(self.cfg, allowlist=["42"])
        result = xbot_events.handle_event(
            norm,
            cfg,
            store=self.store,
            profile_home=os.path.join(self.td, "home"),
        )
        self.assertFalse(result["handled"], result)
        self.assertTrue(result.get("gate_rejected"), result)
        self.assertEqual(result["reason"], "reply_not_summoned: no base mention or quote")
        self.assertEqual(result["summon_code"], "reply_not_summoned")
        self.assertEqual(result["summon_detail"], "no_base_mention_or_quote")
        self.assertFalse(result["transient"])
        self.assertIn("guidance", result)
        self.assertNotIn("summon_check_failed", result["reason"])

    def test_candidate_path_records_bounded_audit_and_no_approval(self):
        data = {
            "data": [
                {
                    "id": "301",
                    "author_id": "43",
                    "conversation_id": "301",
                    "text": "truncated base...",
                    "entities": {"mentions": []},
                    "note_tweet": {
                        "text": "long body mentions @zero_two_bot at the tail",
                        "entities": {
                            "mentions": [
                                {"id": "999", "username": "zero_two_bot"}
                            ]
                        },
                    },
                }
            ],
            "includes": {"users": [{"id": "43", "username": "alice"}]},
        }
        with patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("no owner-thread lookup for unsummoned"),
        ):
            candidates = xbot_events.approval_candidates(
                self.cfg,
                self.store,
                data,
                bot_username="zero_two_bot",
                profile_home=self.td,
            )
        self.assertEqual(candidates, [])
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        detail = rows[0]["detail"]
        self.assertIn("path=approval_candidate", detail)
        self.assertIn("reply_not_summoned", detail)
        self.assertIn("guidance=", detail)
        self.assertNotIn("long body", detail)

    def test_dry_run_note_tweet_only_mention_previews_without_post_or_claim(self):
        norm = xbot_events.normalize_event(
            self._raw(
                entities={"mentions": []},
                note_tweet={
                    "text": "long body mentions @zero_two_bot at the tail",
                    "entities": {
                        "mentions": [{"id": "999", "username": "zero_two_bot"}]
                    },
                },
            )
        )
        cfg = dict(self.cfg, dry_run=True)
        with patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            side_effect=AssertionError("zero X writes"),
        ) as post:
            result = xbot_events.handle_event(norm, cfg, store=self.store)
        self.assertTrue(result["handled"], result)
        self.assertTrue(result["dry_run"])
        self.assertFalse(result["posted"])
        post.assert_not_called()
        self.assertIsNone(self.store.get_reply_claim("300"))
        self.assertEqual(
            xbot_approval.ApprovalBroker(
                profile_home=os.path.join(self.td, "home")
            ).list_requests(),
            [],
        )


class SummonDispatchGateTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {
                "HOME": self.td,
                "HERMES_HOME": self.td,
                "XBOT_STATE_DIR": self.td,
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "zero_two_bot",
                "XBOT_CONSUMER_KEY": "ck",
                "XBOT_CONSUMER_SECRET": "cs",
                "XBOT_ACCESS_TOKEN": "at",
                "XBOT_ACCESS_SECRET": "as",
            },
            clear=False,
        )
        self._env.start()
        self.store = xbot_store.open_store(profile_home=self.td)
        self.cfg = {
            "allowlist": ["42"],
            "allowlist_generation": 1,
            "dry_run": False,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "parent_depth": 0,
        }
        self.store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test", now=1000
        )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _fetch_factory(self, tweet):
        def fetch(tweet_id):
            if str(tweet_id) == str(tweet["id"]):
                return tweet, "alice", {}
            raise AssertionError(f"unexpected fetch {tweet_id}")

        return fetch

    def test_deliver_protected_reply_blocks_note_tweet_only_mention(self):
        tweet = {
            "id": "710",
            "author_id": "42",
            "conversation_id": "710",
            "text": "truncated base...",
            "entities": {"mentions": []},
            "note_tweet": {
                "text": "long body ... @zero_two_bot tail",
                "entities": {
                    "mentions": [{"id": "999", "username": "zero_two_bot"}]
                },
            },
        }
        with patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch_factory(tweet)
        ), patch.object(
            xbot_dispatch.xbot_xapi, "post_tweet"
        ) as post:
            result = xbot_dispatch.deliver_protected_reply(
                "hello",
                target="710",
                cfg=self.cfg,
                store=self.store,
                author="alice",
                author_id="42",
            )
        self.assertFalse(result["success"], result)
        self.assertEqual(result["status"], "gate_rejected")
        self.assertIn("summon preflight rejected", result["error"])
        self.assertIn("reply_not_summoned", result["error"])
        post.assert_not_called()
        self.assertIsNone(self.store.get_reply_claim("710"))
        day = xbot_store.utc_day(self.store.now())
        self.assertEqual(self.store.usage_count("reply", "", day), 0)

    def test_deliver_protected_reply_propagates_transient_quote_lookup_failure(self):
        tweet = {
            "id": "712",
            "author_id": "42",
            "conversation_id": "712",
            "text": "quoting someone",
            "entities": {"mentions": []},
            "referenced_tweets": [{"type": "quoted", "id": "55"}],
        }

        def fetch(tweet_id):
            if str(tweet_id) == "712":
                return tweet, "alice", {}
            raise TimeoutError("timed out")

        with patch("xbot_worker._fetch_tweet", side_effect=fetch), patch.object(
            xbot_quoted.time, "sleep", return_value=None
        ), patch.object(xbot_dispatch.xbot_xapi, "post_tweet") as post:
            result = xbot_dispatch.deliver_protected_reply(
                "hello",
                target="712",
                cfg=self.cfg,
                store=self.store,
                author="alice",
                author_id="42",
            )
        self.assertFalse(result["success"], result)
        self.assertEqual(result["outcome"], "transient_error")
        self.assertTrue(result["retryable"], result)
        self.assertIn("summon_check_failed", result["error"])
        post.assert_not_called()
        self.assertIsNone(self.store.get_reply_claim("712"))
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertIn("transient=1", rows[0]["detail"])
        self.assertIn("path=dispatch", rows[0]["detail"])

    def test_deliver_protected_reply_allows_base_mention(self):
        tweet = {
            "id": "711",
            "author_id": "42",
            "conversation_id": "711",
            "text": "@zero_two_bot hi",
            "entities": {
                "mentions": [{"id": "999", "username": "zero_two_bot"}]
            },
            "referenced_tweets": [],
        }
        with patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch_factory(tweet)
        ), patch.object(
            xbot_dispatch.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "r1"}},
        ) as post:
            result = xbot_dispatch.deliver_protected_reply(
                "hello",
                target="711",
                cfg=self.cfg,
                store=self.store,
                author="alice",
                author_id="42",
            )
        self.assertTrue(result["success"], result)
        post.assert_called_once_with("hello", reply_to="711")


class SummonOperatorReplyGateTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.env = {
            "HERMES_HOME": self.td,
            "XBOT_ALLOWLIST": "1001",
            "XBOT_DRY_RUN": "0",
            "XBOT_APPROVAL_MODE": "on",
            "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
            "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
            "XBOT_ALLOW_OPERATOR_REPLIES": "1",
            "XBOT_USER_ID": "999",
            "XBOT_BOT_USERNAME": "zero_two_bot",
        }
        self._env = patch.dict(os.environ, self.env, clear=True)
        self._env.start()
        self.tweets = {
            "700": (
                {
                    "id": "700",
                    "author_id": "1001",
                    "conversation_id": "700",
                    "text": "base post",
                    "entities": {
                        "mentions": [{"id": "999", "username": "zero_two_bot"}]
                    },
                },
                "alice",
                {},
            ),
            "701": (
                {
                    "id": "701",
                    "author_id": "1001",
                    "conversation_id": "701",
                    "text": "truncated...",
                    "entities": {"mentions": []},
                    "note_tweet": {
                        "text": "long body ... @zero_two_bot tail",
                        "entities": {
                            "mentions": [
                                {"id": "999", "username": "zero_two_bot"}
                            ]
                        },
                    },
                },
                "alice",
                {},
            ),
        }

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _fetch(self, tweet_id):
        return self.tweets[str(tweet_id)]

    def test_operator_reply_note_tweet_only_rejects_before_approval(self):
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "701", "text": "hello"}, profile_home=self.td
            )
        self.assertFalse(result["ok"], result)
        self.assertEqual(result["reason"], "reply_not_summoned")
        self.assertIn("guidance", result)
        self.assertEqual(
            xbot_approval.ApprovalBroker(profile_home=self.td).list_requests(),
            [],
        )

    def test_operator_reply_base_mention_still_creates_approval(self):
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "700", "text": "hello"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["status"], "pending_approval")

    def test_operator_prewrite_store_open_failure_preserves_summon_rejection(self):
        import time

        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "700", "text": "hello"}, profile_home=self.td
            )
        self.assertTrue(result["ok"], result)
        rid = result["request_id"]
        now = int(time.time())
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        self.assertIsNotNone(broker.claim_delivery(rid, "test", now=now))
        broker.attach_deliveries(
            rid,
            [
                {
                    "platform": "matrix",
                    "chat_id": "!room:s",
                    "message_id": "$evt",
                    "status": "sent",
                }
            ],
            now=now,
        )
        decided = broker.decide(
            rid,
            "approve",
            {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
            expected_delivery={
                "platform": "matrix",
                "chat_id": "!room:s",
                "message_id": "$evt",
            },
            now=now,
        )
        self.assertTrue(decided.get("ok"), decided)
        claimed = broker.claim_dispatch(rid, "gw-owner", now=now)
        self.assertIsNotNone(claimed)

        real_enforce = xbot_summon.enforce_for_reply
        real_open_store = xbot_store.open_store
        calls = {"enforce": 0, "fail_audit": False}

        def enforce_then_reject(*args, **kwargs):
            calls["enforce"] += 1
            if calls["enforce"] >= 2:
                calls["fail_audit"] = True
                return False, xbot_summon.check_target_summon(
                    {},
                    bot_id="999",
                    bot_name="zero_two_bot",
                )
            return real_enforce(*args, **kwargs)

        def open_store_or_fail(*args, **kwargs):
            if calls["fail_audit"]:
                raise RuntimeError("store unavailable during audit")
            return real_open_store(*args, **kwargs)

        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch.object(
            xbot_summon, "enforce_for_reply", side_effect=enforce_then_reject
        ), patch.object(
            xbot_store, "open_store", side_effect=open_store_or_fail
        ), patch.object(xbot_worker.xbot_xapi, "post_tweet") as post:
            executed = xbot_operator_reply.execute_approved_reply(
                claimed, profile_home=self.td, now=now
            )
        post.assert_not_called()
        self.assertEqual(executed["status"], "gate_rejected", executed)
        self.assertIn("summon preflight rejected", executed["error"])
        self.assertIn("summon_check_failed", executed["error"])
        self.assertIn("malformed payload", executed["error"])
        self.assertNotIn("gate revalidator error", executed["error"])


class SummonApprovalSubmitAuditTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {
                "HOME": self.td,
                "HERMES_HOME": self.td,
                "XBOT_STATE_DIR": self.td,
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "zero_two_bot",
            },
            clear=False,
        )
        self._env.start()
        self.cfg = {
            "allowlist": ["42"],
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
        }

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def test_submit_reply_request_rejects_note_tweet_only_with_audit_row(self):
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        tweet = {
            "id": "850",
            "author_id": "43",
            "conversation_id": "850",
            "text": "truncated base...",
            "entities": {"mentions": []},
            "note_tweet": {
                "text": "long body mentions @zero_two_bot at the tail",
                "entities": {
                    "mentions": [{"id": "999", "username": "zero_two_bot"}]
                },
            },
        }
        result = xbot_approval.submit_reply_request(
            tweet_id="850",
            author_id="43",
            author_username="alice",
            text="truncated base...",
            conversation_id="850",
            trigger="event",
            cfg=self.cfg,
            broker=broker,
            profile_home=self.td,
            tweet=tweet,
        )
        self.assertFalse(result.get("created"), result)
        self.assertTrue(result.get("gate_rejected"), result)
        self.assertEqual(result.get("reason"), "reply_not_summoned")
        self.assertIn("guidance", result)
        self.assertEqual(broker.list_requests(), [])
        store = xbot_store.open_store(profile_home=self.td)
        with store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        detail = rows[0]["detail"]
        self.assertIn("path=approval_submit", detail)
        self.assertIn("reply_not_summoned", detail)
        self.assertNotIn("long body", detail)

    def test_submit_reply_request_base_mention_passes_with_blank_env_and_cached_id(self):
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        xbot_rate_limit.remember_account_id(self.td, "999")
        tweet = {
            "id": "851",
            "author_id": "43",
            "conversation_id": "851",
            "text": "@zero_two_bot hi",
            "entities": {
                "mentions": [{"id": "999", "username": "zero_two_bot"}]
            },
        }
        with patch.dict(os.environ, {"XBOT_USER_ID": ""}, clear=False):
            result = xbot_approval.submit_reply_request(
                tweet_id="851",
                author_id="43",
                author_username="alice",
                text="@zero_two_bot hi",
                conversation_id="851",
                trigger="event",
                cfg=self.cfg,
                broker=broker,
                profile_home=self.td,
                tweet=tweet,
            )
        self.assertTrue(result.get("created"), result)


class SummonWorkerCollectGateTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {
                "HOME": self.td,
                "HERMES_HOME": self.td,
                "XBOT_STATE_DIR": self.td,
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "zero_two_bot",
            },
            clear=False,
        )
        self._env.start()
        self.store = xbot_store.open_store(profile_home=self.td)
        self.cfg = {
            "allowlist": ["42"],
            "allowlist_generation": 1,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
        }
        self.store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test", now=1000
        )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def test_collect_skips_note_tweet_only_mention_with_audit_and_no_claim(self):
        data = {
            "data": [
                {
                    "id": "860",
                    "author_id": "42",
                    "conversation_id": "860",
                    "text": "truncated base...",
                    "entities": {"mentions": []},
                    "note_tweet": {
                        "text": "long body mentions @zero_two_bot at the tail",
                        "entities": {
                            "mentions": [
                                {"id": "999", "username": "zero_two_bot"}
                            ]
                        },
                    },
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        skips = []
        actionable, _ = xbot_worker.collect_actionable(
            self.cfg, self.store, data, skips=skips
        )
        self.assertEqual(actionable, [])
        self.assertEqual(len(skips), 1)
        self.assertIn("reply_not_summoned", skips[0]["reason"])
        self.assertFalse(skips[0]["transient"])
        self.assertIsNone(self.store.get_reply_claim("860"))
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        detail = rows[0]["detail"]
        self.assertIn("path=collect_actionable", detail)
        self.assertIn("reply_not_summoned", detail)
        self.assertNotIn("long body", detail)

    def test_collect_marks_transient_quote_lookup_failure(self):
        data = {
            "data": [
                {
                    "id": "861",
                    "author_id": "42",
                    "conversation_id": "861",
                    "text": "quoting someone",
                    "entities": {"mentions": []},
                    "referenced_tweets": [{"type": "quoted", "id": "55"}],
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        skips = []
        with patch.object(
            xbot_worker,
            "_fetch_tweet",
            side_effect=TimeoutError("timed out"),
        ), patch.object(xbot_quoted.time, "sleep", return_value=None):
            actionable, _ = xbot_worker.collect_actionable(
                self.cfg, self.store, data, skips=skips
            )
        self.assertEqual(actionable, [])
        self.assertEqual(len(skips), 1)
        self.assertIn("summon_check_failed", skips[0]["reason"])
        self.assertTrue(skips[0]["transient"])
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertIn("transient=1", rows[0]["detail"])

    def test_collect_blank_env_base_mention_passes_with_cached_account_id(self):
        xbot_rate_limit.remember_account_id(self.td, "999")
        data = {
            "data": [
                {
                    "id": "862",
                    "author_id": "42",
                    "conversation_id": "862",
                    "text": "@zero_two_bot hi",
                    "entities": {
                        "mentions": [
                            {"id": "999", "username": "zero_two_bot"}
                        ]
                    },
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        skips = []
        with patch.dict(os.environ, {"XBOT_USER_ID": ""}, clear=False):
            actionable, _ = xbot_worker.collect_actionable(
                self.cfg, self.store, data, skips=skips
            )
        self.assertEqual(skips, [])
        self.assertEqual(len(actionable), 1)
        self.assertEqual(actionable[0]["tweet"]["id"], "862")


class SummonWorkerPollGateTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(
            os.environ,
            {
                "HOME": self.td,
                "HERMES_HOME": self.td,
                "XBOT_STATE_DIR": self.td,
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "zero_two_bot",
                "XBOT_DRY_RUN": "0",
                "XBOT_ALLOWLIST": "42",
            },
            clear=False,
        )
        self._env.start()
        self.cfg = {
            "allowlist": ["42"],
            "allowlist_generation": 1,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
            "parent_depth": 0,
            "max_images": 0,
        }
        store = xbot_store.open_store(profile_home=self.td)
        store.publish_allowlist_snapshot(
            ["42"], ["alice"], [], source="test", now=1000
        )

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _page(self, tweet):
        return {
            "data": [tweet],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
            "meta": {"result_count": 1},
        }

    def test_worker_poll_skips_note_tweet_only_mention_terminally_and_advances_cursor(self):
        tweet = {
            "id": "870",
            "author_id": "42",
            "conversation_id": "870",
            "text": "truncated base...",
            "entities": {"mentions": []},
            "note_tweet": {
                "text": "long body mentions @zero_two_bot at the tail",
                "entities": {
                    "mentions": [{"id": "999", "username": "zero_two_bot"}]
                },
            },
        }
        with patch.object(
            xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=self._page(tweet)
        ), patch.object(
            xbot_worker, "generate_reply",
            side_effect=AssertionError("no drafting for unsummoned"),
        ), patch.object(
            xbot_worker.xbot_xapi, "post_tweet",
            side_effect=AssertionError("zero X writes"),
        ) as post, patch.object(
            xbot_worker.xbot_approval, "submit_reply_request",
            side_effect=AssertionError("no approval request"),
        ) as submit:
            report = xbot_worker.run_once(profile_home=self.td)
        post.assert_not_called()
        submit.assert_not_called()
        self.assertEqual(report["skipped"], 1)
        self.assertEqual(report["summon_rejected"], 1)
        # The direct poll loop documents terminal skip semantics: no dead
        # transient flag is recorded; cursor advances past the rejected mention.
        self.assertNotIn("summon_transient", report)
        store = xbot_store.open_store(profile_home=self.td)
        self.assertIsNone(store.get_reply_claim("870"))
        day = xbot_store.utc_day(store.now())
        self.assertEqual(store.usage_count("reply", "", day), 0)
        queue = xbot_ingress.IngressQueue(
            profile_home=self.td, store=store
        )
        self.assertEqual(queue.get_poll_cursor(), "870")
        with store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertIn("path=worker_poll", rows[0]["detail"])
        self.assertIn("reply_not_summoned", rows[0]["detail"])
        self.assertNotIn("long body", rows[0]["detail"])

    def test_worker_poll_transient_quote_failure_is_terminal_skip(self):
        tweet = {
            "id": "871",
            "author_id": "42",
            "conversation_id": "871",
            "text": "quoting someone",
            "entities": {"mentions": []},
            "referenced_tweets": [{"type": "quoted", "id": "55"}],
        }
        with patch.object(
            xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=self._page(tweet)
        ), patch.object(
            xbot_worker, "_fetch_tweet", side_effect=TimeoutError("timed out")
        ), patch.object(xbot_quoted.time, "sleep", return_value=None), patch.object(
            xbot_worker, "generate_reply",
            side_effect=AssertionError("no drafting for unverified target"),
        ), patch.object(xbot_worker.xbot_approval, "submit_reply_request") as submit:
            report = xbot_worker.run_once(profile_home=self.td)
        submit.assert_not_called()
        self.assertEqual(report["skipped"], 1)
        self.assertEqual(report["summon_rejected"], 1)
        self.assertNotIn("summon_transient", report)
        store = xbot_store.open_store(profile_home=self.td)
        self.assertIsNone(store.get_reply_claim("871"))
        queue = xbot_ingress.IngressQueue(profile_home=self.td, store=store)
        self.assertEqual(queue.get_poll_cursor(), "871")
        with store.read() as conn:
            rows = conn.execute(
                "SELECT detail FROM store_audit"
                " WHERE action='summon_preflight_rejected'"
            ).fetchall()
        self.assertEqual(len(rows), 1)
        self.assertIn("transient=1", rows[0]["detail"])

    def test_worker_poll_blank_env_base_mention_is_not_summon_check_failed(self):
        # The poll path resolves /users/me when XBOT_USER_ID is blank; the
        # resolved numeric id must be threaded into the summon preflight.
        tweet = {
            "id": "872",
            "author_id": "42",
            "conversation_id": "872",
            "text": "@zero_two_bot hi",
            "entities": {
                "mentions": [{"id": "999", "username": "zero_two_bot"}]
            },
        }
        with patch.dict(
            os.environ, {"XBOT_USER_ID": ""}, clear=False
        ), patch.object(
            xbot_worker, "load_config", return_value=self.cfg
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "whoami",
            return_value={"data": {"id": "999"}},
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=self._page(tweet)
        ), patch.object(
            xbot_worker, "generate_reply", return_value="ok"
        ), patch.object(
            xbot_worker.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "r1"}},
        ) as post:
            report = xbot_worker.run_once(profile_home=self.td)
        post.assert_called_once_with("ok", reply_to="872")
        self.assertEqual(report["summon_rejected"] if "summon_rejected" in report else 0, 0)


@unittest.skipUnless(adapter is not None, "adapter not importable")
class SummonAdapterSendGateTest(unittest.TestCase):
    def test_send_blocks_note_tweet_only_mention_before_post(self):
        with tempfile.TemporaryDirectory() as td:
            env = {
                "HOME": td,
                "HERMES_HOME": td,
                "XBOT_STATE_DIR": td,
                "XBOT_USER_ID": "999",
                "XBOT_BOT_USERNAME": "zero_two_bot",
                "XBOT_CONSUMER_KEY": "ck",
                "XBOT_CONSUMER_SECRET": "cs",
                "XBOT_ACCESS_TOKEN": "at",
                "XBOT_ACCESS_SECRET": "as",
            }
            tweet = {
                "id": "720",
                "author_id": "42",
                "conversation_id": "720",
                "text": "truncated...",
                "entities": {"mentions": []},
                "note_tweet": {
                    "text": "long body ... @zero_two_bot tail",
                    "entities": {
                        "mentions": [{"id": "999", "username": "zero_two_bot"}]
                    },
                },
            }
            instance = adapter.XbotAdapter(
                adapter.PlatformConfig(), profile_home=td
            )
            instance._remember_direct_mention(
                "720", author="alice", author_id="42", conversation_id="720"
            )
            with patch.dict(os.environ, env, clear=False):
                store = xbot_store.open_store(profile_home=td)
                gen = store.publish_allowlist_snapshot(
                    ["42"], ["alice"], [], source="test", now=1000
                )["generation"]
            cfg = {
                "allowlist": ["42"],
                "allowlist_generation": gen,
                "dry_run": False,
                "max_day": 20,
                "max_user_day": 5,
                "allow_urls": False,
                "parent_depth": 0,
            }
            with patch.dict(os.environ, env, clear=False), patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ), patch.object(
                adapter.xbot_worker,
                "_fetch_tweet",
                return_value=(tweet, "alice", {}),
            ), patch.object(
                adapter.xbot_xapi, "post_tweet"
            ) as post:
                result = asyncio.run(
                    instance.send("1", "hello", reply_to="720")
                )
            self.assertFalse(result.success, result.error)
            self.assertIn("summon preflight rejected", result.error)
            self.assertIn("reply_not_summoned", result.error)
            post.assert_not_called()


class SummonReadHelpersTest(unittest.TestCase):
    def test_base_helpers_ignore_note_tweet_entities(self):
        tweet = {
            "text": "short",
            "entities": {"mentions": [{"id": "1", "username": "base"}]},
            "note_tweet": {
                "text": "long",
                "entities": {"mentions": [{"id": "2", "username": "note"}]},
            },
        }
        self.assertEqual(
            xbot_xapi.tweet_base_mentions(tweet),
            [{"id": "1", "username": "base"}],
        )
        # Read-path detection still prefers note_tweet.
        self.assertEqual(
            xbot_xapi.tweet_mentions(tweet),
            [{"id": "2", "username": "note"}],
        )


if __name__ == "__main__":
    unittest.main()
