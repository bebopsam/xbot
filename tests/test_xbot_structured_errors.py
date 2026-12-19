"""Tests for bounded, redacted structured X API error records on reply paths.

Covers issue #124: a JSON 403 with type/title/detail and x-request-id must be
captured in adapter.send, xbot_worker.run_once, the outbound ledger, and
operator-visible results without leaking headers, tokens, or unbounded bodies,
and without changing terminal claim/approval semantics.
"""
import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from pathlib import Path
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
import xbot_oauth2  # noqa: E402
import xbot_operator_reply  # noqa: E402
import xbot_outbound  # noqa: E402
import xbot_rate_limit  # noqa: E402
import xbot_store  # noqa: E402
import xbot_worker  # noqa: E402
import xbot_xapi  # noqa: E402

try:
    import adapter  # noqa: E402
    from gateway.config import PlatformConfig  # noqa: E402
    from gateway.platform_registry import PlatformEntry, platform_registry  # noqa: E402

    if not platform_registry.is_registered("x"):
        platform_registry.register(
            PlatformEntry(
                name="x",
                label="X (Twitter)",
                adapter_factory=lambda config: adapter.XbotAdapter(config),
                check_fn=lambda: True,
            )
        )
    HAVE_GATEWAY = True
except Exception:  # pragma: no cover - depends on local Hermes install
    adapter = None
    HAVE_GATEWAY = False


SECRET_HEADER = "Bearer SUPER-SECRET-HEADER-TOKEN-1234567890"


def _json_403_body(detail="You are not allowed to reply", problem_type="https://api.x.com/2/problems/forbidden"):
    return json.dumps({"type": problem_type, "title": "Forbidden", "detail": detail})


def _xapi_403(body=None, xrid="req-403-abcdef", **kwargs):
    return xbot_xapi.XApiError(
        "HTTP 403 on POST /tweets",
        status=403,
        body=_json_403_body() if body is None else body,
        x_request_id=xrid,
        headers={"X-Request-Id": xrid, "Authorization": SECRET_HEADER}
        if xrid
        else {"Authorization": SECRET_HEADER},
        action="post",
        mutating=True,
        after_send=True,
        phase="after_send",
        method="POST",
        endpoint="/tweets",
        **kwargs,
    )


class XApiStructuredErrorTest(unittest.TestCase):
    def test_json_403_fields_and_request_id_captured(self):
        exc = _xapi_403()
        self.assertEqual(exc.status, 403)
        self.assertEqual(exc.x_request_id, "req-403-abcdef")
        self.assertEqual(
            exc.error_fields,
            {
                "type": "https://api.x.com/2/problems/forbidden",
                "title": "Forbidden",
                "detail": "You are not allowed to reply",
            },
        )
        text = exc.format_error()
        for expected in (
            "HTTP 403 on POST /tweets",
            "reason=x_api_403",
            "x-request-id=req-403-abcdef",
            "type=https://api.x.com/2/problems/forbidden",
            "title=Forbidden",
            "detail=You are not allowed to reply",
        ):
            self.assertIn(expected, text)
        self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", text)
        self.assertNotIn("authorization", text.lower())
        self.assertLessEqual(len(text), 300)

    def test_x_errors_array_first_entry_is_parsed(self):
        body = json.dumps(
            {
                "errors": [
                    {
                        "type": "about:blank",
                        "title": "Forbidden",
                        "detail": "Missing scope tweet.write",
                    }
                ]
            }
        )
        exc = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            body=body,
            x_request_id="req-arr",
            action="post",
        )
        self.assertEqual(exc.error_fields["detail"], "Missing scope tweet.write")
        self.assertIn("detail=Missing scope tweet.write", exc.format_error())

    def test_non_json_and_oversized_body_fall_back_bounded(self):
        raw = "<html>" + ("A" * 20000) + " token=abcdef1234567890</html>"
        exc = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            body=raw,
            x_request_id="req-big",
            action="post",
            method="POST",
            endpoint="/tweets",
        )
        self.assertEqual(exc.error_fields, {})
        text = exc.format_error()
        self.assertIn("reason=x_api_403", text)
        self.assertIn("x-request-id=req-big", text)
        self.assertIn("body=", text)
        self.assertLessEqual(len(text), 300)
        self.assertNotIn("abcdef1234567890", text)
        self.assertNotIn("A" * 500, text)
        # Oversized JSON must not be parsed into unbounded fields either.
        big_json = json.dumps({"detail": "B" * 9000, "title": "T", "type": "U"})
        exc2 = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            body=big_json,
            x_request_id="req-huge-json",
            action="post",
        )
        self.assertEqual(exc2.error_fields, {})
        self.assertLessEqual(len(exc2.format_error()), 300)

    def test_missing_body_and_header_are_safe_defaults(self):
        exc = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            action="post",
            method="POST",
            endpoint="/tweets",
        )
        self.assertEqual(exc.x_request_id, "")
        self.assertEqual(exc.error_fields, {})
        text = exc.format_error()
        self.assertIn("HTTP 403 on POST /tweets", text)
        self.assertIn("reason=x_api_403", text)
        self.assertNotIn("x-request-id", text)
        self.assertNotIn("body=", text)

    def test_known_secret_echoed_in_body_is_redacted_longest_first(self):
        outer = "Zx9-Qw8-Er7-Ty6-Ui5-KnownSecretOuter"
        inner = "Zx9-Qw8-Er7"
        body = json.dumps(
            {
                "title": "Forbidden",
                "detail": f"echoed credential {outer} and nested {inner} plus tail-{inner}",
            }
        )
        with patch.dict(
            os.environ,
            {
                "XBOT_CLIENT_SECRET": outer,
                "XBOT_CONSUMER_SECRET": inner,
                "XBOT_APP_BEARER_TOKEN": "Bearer-SECRET-ABCDEF123456",
            },
            clear=False,
        ):
            exc = xbot_xapi.XApiError(
                "HTTP 403 on POST /tweets",
                status=403,
                body=body,
                x_request_id="req-secret",
                action="post",
            )
            text = exc.format_error()
            for secret in (outer, inner):
                self.assertNotIn(secret, text)
            self.assertIn("[redacted]", text)
            self.assertNotIn(outer, str(exc.body))
            self.assertNotIn(outer, exc.error_fields.get("detail", ""))
            # Known-secret redaction also applies to header-derived values.
            exc_hdr = xbot_xapi.XApiError(
                "HTTP 403 on POST /tweets",
                status=403,
                headers={"Authorization": f"Bearer {outer}"},
                action="post",
            )
            self.assertNotIn(outer, json.dumps(exc_hdr.headers))

    def test_oauth2_token_file_token_echoed_in_body_is_redacted(self):
        token = "aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789_-abcd"
        with tempfile.TemporaryDirectory() as td:
            token_file = Path(td, "xbot", "oauth2.json")
            token_file.parent.mkdir(parents=True)
            token_file.write_text(
                json.dumps(
                    {
                        "access_token": token,
                        "refresh_token": token + "-refresh",
                    }
                ),
                encoding="utf-8",
            )
            body = json.dumps(
                {
                    "title": "Forbidden",
                    "detail": f"bad auth {token} refresh {token}-refresh",
                }
            )
            with patch.dict(
                os.environ,
                {
                    "XBOT_TOKEN_FILE": str(token_file),
                    "HERMES_HOME": td,
                },
                clear=False,
            ):
                exc = xbot_xapi.XApiError(
                    "HTTP 403 on POST /tweets",
                    status=403,
                    body=body,
                    x_request_id="req-token-file",
                    action="post",
                )
                text = exc.format_error()
                self.assertNotIn(token, text)
                self.assertNotIn(token + "-refresh", text)
                self.assertIn("[redacted]", text)
                self.assertIn("reason=x_api_403", text)
                self.assertIn("x-request-id=req-token-file", text)
                self.assertNotIn(token, json.dumps(exc.error_fields))
                self.assertNotIn(token, str(exc.body))

    def test_profile_dotenv_only_secret_echoed_in_body_is_redacted(self):
        secret = "EnvOnlySecretValue1234567890"
        with tempfile.TemporaryDirectory() as td:
            Path(td, ".env").write_text(
                f"XBOT_CLIENT_SECRET={secret}\n"
                "XBOT_LLM_API_KEY='Dotenv-LLM-Key-9876543210'\n",
                encoding="utf-8",
            )
            body = json.dumps(
                {
                    "title": "Forbidden",
                    "detail": f"secret {secret} and Dotenv-LLM-Key-9876543210",
                }
            )
            env = {
                k: v
                for k, v in os.environ.items()
                if k not in ("XBOT_CLIENT_SECRET", "XBOT_LLM_API_KEY")
            }
            env["HERMES_HOME"] = td
            env["XBOT_TOKEN_FILE"] = str(Path(td, "xbot", "oauth2.json"))
            with patch.dict(os.environ, env, clear=True):
                exc = xbot_xapi.XApiError(
                    "HTTP 403 on POST /tweets",
                    status=403,
                    body=body,
                    x_request_id="req-dotenv",
                    action="post",
                )
                text = exc.format_error()
                self.assertNotIn(secret, text)
                self.assertNotIn("Dotenv-LLM-Key-9876543210", text)
                self.assertIn("[redacted]", text)
                self.assertIn("reason=x_api_403", text)

    def test_request_id_survives_long_field_truncation(self):
        exc = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            body=json.dumps(
                {
                    "type": "T" * 300,
                    "title": "t" * 300,
                    "detail": "d" * 5000,
                }
            ),
            x_request_id="req-must-survive-123",
            action="post",
            method="POST",
            endpoint="/tweets",
        )
        for limit in (300, 500, 600):
            text = exc.format_error(limit=limit)
            self.assertLessEqual(len(text), limit)
            self.assertIn("x-request-id=req-must-survive-123", text, limit)
            self.assertIn("reason=x_api_403", text, limit)

    def test_proven_reply_not_summoned_reason_requires_problem_type(self):
        proven = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            body=json.dumps(
                {
                    "type": "https://api.x.com/2/problems/reply-not-summoned",
                    "title": "Forbidden",
                    "detail": "reply not summoned",
                }
            ),
            action="post",
        )
        self.assertIn("reason=x_api_403_reply_not_summoned", proven.format_error())
        # Prose claiming the cause without the documented type must not upgrade.
        prose = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            body=json.dumps(
                {
                    "type": "https://api.x.com/2/problems/forbidden",
                    "title": "Forbidden",
                    "detail": "reply not summoned",
                }
            ),
            action="post",
        )
        text = prose.format_error()
        self.assertIn("reason=x_api_403", text)
        self.assertNotIn("reply_not_summoned", text)

    def test_reason_code_matches_rendered_reason_for_typed_errors(self):
        proven = xbot_xapi.XApiError(
            "HTTP 403 on POST /tweets",
            status=403,
            body=json.dumps(
                {
                    "type": "https://api.x.com/2/problems/reply-not-summoned",
                    "title": "Forbidden",
                    "detail": "reply not summoned",
                }
            ),
            action="post",
        )
        self.assertEqual(proven.reason_code, "x_api_403_reply_not_summoned")
        self.assertIn(
            f"[reason={proven.reason_code}]", proven.format_error()
        )
        classified = xbot_outbound.classify_write_result(proven)
        self.assertEqual(classified["reason_code"], proven.reason_code)
        self.assertIn(
            f"[reason={classified['reason_code']}]",
            classified["error_detail"],
        )
        # Subclass kind is assigned after XApiError.__init__; the persisted
        # code must still match the rendered one.
        capped = xbot_rate_limit.RateLimitError(
            "usage cap reached", kind="usage_capped", action="post"
        )
        self.assertEqual(capped.reason_code, "usage_capped")
        self.assertIn("[reason=usage_capped]", capped.format_error())
        capped_classified = xbot_outbound.classify_write_result(capped)
        self.assertEqual(capped_classified["reason_code"], "usage_capped")
        self.assertIn("[reason=usage_capped]", capped_classified["error_detail"])

    def test_safe_error_keeps_legacy_substring_compatibility(self):
        exc = _xapi_403()
        self.assertEqual(
            xbot_approval.safe_error(exc), "HTTP 403 on POST /tweets"
        )
        self.assertEqual(
            xbot_approval.format_error(exc)[:24], "HTTP 403 on POST /tweets"
        )


class _LoginFlowTest(unittest.TestCase):
    def test_xapi_request_populates_structured_error_from_raw_response(self):
        td = tempfile.mkdtemp()
        raw = xbot_oauth2.RawResponse(
            403,
            {
                "x-request-id": "req-from-header",
                "content-type": "application/json",
                "set-cookie": "sid=" + SECRET_HEADER,
            },
            _json_403_body("scope missing"),
        )
        with patch.dict(
            os.environ,
            {
                "HERMES_HOME": td,
                "XBOT_STATE_DIR": td,
                "XBOT_USER_ID": "42",
                "XBOT_USER_ACCESS_TOKEN": "tok-abc",
            },
            clear=False,
        ), patch.object(xbot_oauth2, "send_api", return_value=raw):
            with self.assertRaises(xbot_xapi.XApiError) as ctx:
                xbot_xapi.post_tweet("hello", reply_to="9", profile_home=td)
        exc = ctx.exception
        self.assertEqual(exc.status, 403)
        self.assertEqual(exc.x_request_id, "req-from-header")
        self.assertEqual(exc.method, "POST")
        self.assertEqual(exc.endpoint, "/tweets")
        self.assertEqual(exc.action, "post")
        self.assertEqual(exc.error_fields["detail"], "scope missing")
        text = exc.format_error()
        self.assertIn("x-request-id=req-from-header", text)
        self.assertIn("scope missing", text)
        self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", text)


class OutboundLedgerStructuredErrorTest(unittest.TestCase):
    def _ledger(self, td):
        return xbot_outbound.OutboundLedger(profile_home=td, now=lambda: 1700000000)

    def test_classify_and_persist_structured_fields(self):
        classified = xbot_outbound.classify_write_result(_xapi_403())
        self.assertEqual(classified["state"], "failed")
        self.assertEqual(classified["error_class"], "http_403")
        self.assertEqual(classified["http_status"], 403)
        self.assertEqual(classified["x_request_id"], "req-403-abcdef")
        self.assertEqual(classified["reason_code"], "x_api_403")
        self.assertIn("x-request-id=req-403-abcdef", classified["error_detail"])
        self.assertIn("detail=You are not allowed to reply", classified["error_detail"])
        self.assertLessEqual(len(classified["error_detail"]), 500)
        self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", classified["error_detail"])

    @unittest.skipUnless(HAVE_GATEWAY, "Hermes gateway package is not importable here")
    def test_complete_write_persists_audit_and_keeps_terminal_state(self):
        with tempfile.TemporaryDirectory() as td:
            env = {
                "XBOT_STATE_DIR": td,
                "HERMES_HOME": td,
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                "XBOT_BOT_USERNAME": "testbot",
                "XBOT_USER_ID": "999",
                "XBOT_DRY_RUN": "0",
                "XBOT_ALLOWLIST": "42",
            }
            with patch.dict(os.environ, env, clear=False):
                broker = xbot_approval.ApprovalBroker(
                    profile_home=td, now=lambda: 1700000000
                )
                created = broker.create_request(
                    "reply",
                    "500",
                    event_uuid="evt-500",
                    author_id="42",
                    author_username="stranger",
                    trigger="poll",
                    summary={"tweet_id": "500"},
                    now=1700000000,
                )
                rid = created["request"]["request_id"]
                broker.claim_delivery(rid, "test", now=1700000000)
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
                    now=1700000000,
                )
                broker.decide(
                    rid,
                    "approve",
                    {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                    expected_delivery={
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": "$m",
                    },
                    now=1700000000,
                )
                ledger = self._ledger(td)
                action = ledger.create_action(
                    action_kind="mention_reply",
                    action_source="approval",
                    request_id=rid,
                    account_id="999",
                    target_tweet_id="500",
                    author_id="42",
                    author_username="stranger",
                    conversation_id="500",
                    scope={
                        "kind": "outbound",
                        "account_id": "999",
                        "target_tweet_id": "500",
                        "author_id": "42",
                        "author_username": "stranger",
                        "conversation_id": "500",
                    },
                    args={"tweet_id": "500", "text": "hi"},
                    claim_key=f"mention_reply:500:{rid}",
                    now=1700000000,
                )
                broker.claim_dispatch(rid, "owner-1", now=1700000000)
                claimed_action = ledger.claim_dispatch(
                    action["action_id"], "owner-1", now=1700000000
                )
                self.assertIsNotNone(claimed_action)
                bound = ledger.bind_args_and_begin_write(
                    action["action_id"],
                    "owner-1",
                    claimed_action["lease_fencing_token"],
                    claimed_action["version"],
                    scope=action["scope"],
                    args=action["args"],
                    account_id="999",
                    gate_revalidator=lambda _a: True,
                    now=1700000000,
                )
                self.assertIsNotNone(bound)
                completed = ledger.complete_write(
                    action["action_id"],
                    "owner-1",
                    bound["writer_fencing_token"],
                    bound["version"],
                    _xapi_403(),
                    now=1700000000,
                )
                self.assertEqual(completed["state"], "failed")
                self.assertEqual(completed["error_class"], "http_403")
                self.assertEqual(completed["x_request_id"], "req-403-abcdef")
                self.assertIn("detail=You are not allowed to reply", completed["error_detail"])
                self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", str(completed))
                request = broker.get_request(rid)
                self.assertEqual(request["status"], "post_failed")
                self.assertIn("x-request-id=req-403-abcdef", request["error"])
                # Terminal: no replay claim is possible.
                self.assertIsNone(
                    ledger.claim_dispatch(action["action_id"], "owner-1", now=1700000010)
                )
                events = ledger.events(action["action_id"])
                self.assertTrue(
                    any("x_request_id=req-403-abcdef" in e["detail"] for e in events),
                    events,
                )


class _WorkerRunBase(unittest.TestCase):
    def _set_env(self, td):
        return patch.dict(
            os.environ,
            {
                "HERMES_HOME": td,
                "XBOT_STATE_DIR": "",
                "XBOT_DRY_RUN": "0",
                "XBOT_ALLOWLIST": "1",
                "XBOT_USER_ID": "42",
            },
            clear=False,
        )

    def run_worker(self, td, error):
        data = {
            "data": [
                {
                    "id": "10",
                    "author_id": "1",
                    "conversation_id": "10",
                    "text": "hello",
                }
            ],
            "includes": {"users": [{"id": "1", "username": "alice"}]},
        }
        page = {**data, "meta": {"result_count": 1}}
        Path(td, ".env").write_text(
            "XBOT_DRY_RUN=0\nXBOT_ALLOWLIST=1\n", encoding="utf-8"
        )
        with self._set_env(td), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value=page
        ), patch.object(
            xbot_worker.xbot_summon,
            "enforce_for_reply",
            return_value=(True, {"ok": True, "code": "summoned", "method": "base_mention"}),
        ), patch.object(
            xbot_worker, "generate_reply", return_value="hello"
        ), patch.object(
            xbot_worker.xbot_xapi, "post_tweet", side_effect=error
        ):
            return xbot_worker.run_once(profile_home=td)


class WorkerReplyStructuredErrorTest(_WorkerRunBase):
    def test_run_once_surfaces_structured_403_and_keeps_terminal_claim(self):
        with tempfile.TemporaryDirectory() as td:
            report = self.run_worker(td, _xapi_403())
            self.assertEqual(report["posted"], 0)
            post_errors = [e for e in report["errors"] if e.startswith("post 10:")]
            self.assertEqual(len(post_errors), 1, report["errors"])
            line = post_errors[0]
            for expected in (
                "reason=x_api_403",
                "x-request-id=req-403-abcdef",
                "title=Forbidden",
                "detail=You are not allowed to reply",
            ):
                self.assertIn(expected, line)
            self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", line)
            store = xbot_store.open_store(profile_home=td)
            claim = store.get_reply_claim("10")
            self.assertIsNotNone(claim)
            self.assertEqual(claim["status"], "failed")
            self.assertEqual(int(claim["send_started"]), 1)
            day = xbot_store._utc_day(store.now())
            self.assertEqual(store.usage_count("reply", "", day), 1)


@unittest.skipUnless(HAVE_GATEWAY, "Hermes gateway package is not importable here")
class AdapterReplyStructuredErrorTest(_WorkerRunBase):
    def _instance(self, td):
        return adapter.XbotAdapter(
            adapter.PlatformConfig(), profile_home=td
        )

    def test_send_direct_reply_path_surfaces_structured_403(self):
        with tempfile.TemporaryDirectory() as td:
            instance = self._instance(td)
            instance._remember_direct_mention(
                "700", author="alice", author_id="42", conversation_id="700"
            )
            cfg = {
                "allowlist": ["42"],
                "dry_run": False,
                "max_run": 3,
                "max_day": 20,
                "max_user_day": 1,
                "allow_urls": False,
            }
            with self._set_env(td), patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ), patch.object(
                adapter, "_summon_preflight_for_send",
                return_value={"ok": True, "code": "summoned", "method": "base_mention"},
            ), patch.object(
                adapter.xbot_xapi, "post_tweet", side_effect=_xapi_403()
            ):
                result = asyncio.run(instance.send("700", "hi", reply_to="700"))
            self.assertFalse(result.success)
            self.assertIn("reason=x_api_403", result.error)
            self.assertIn("x-request-id=req-403-abcdef", result.error)
            self.assertIn("detail=You are not allowed to reply", result.error)
            self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", result.error)
            store = xbot_store.open_store(profile_home=td)
            claim = store.get_reply_claim("700")
            self.assertEqual(claim["status"], "failed")
            self.assertEqual(int(claim["send_started"]), 1)
            self.assertFalse(store.release_claim("700", now=store.now()))

    def test_send_missing_body_and_header_paths_do_not_raise(self):
        with tempfile.TemporaryDirectory() as td:
            instance = self._instance(td)
            instance._remember_direct_mention(
                "701", author="alice", author_id="42", conversation_id="701"
            )
            cfg = {
                "allowlist": ["42"],
                "dry_run": False,
                "max_run": 3,
                "max_day": 20,
                "max_user_day": 1,
                "allow_urls": False,
            }
            bare = xbot_xapi.XApiError(
                "HTTP 403 on POST /tweets",
                status=403,
                action="post",
                method="POST",
                endpoint="/tweets",
            )
            with self._set_env(td), patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ), patch.object(
                adapter, "_summon_preflight_for_send",
                return_value={"ok": True, "code": "summoned", "method": "base_mention"},
            ), patch.object(
                adapter.xbot_xapi, "post_tweet", side_effect=bare
            ):
                result = asyncio.run(instance.send("701", "hi", reply_to="701"))
            self.assertFalse(result.success)
            self.assertIn("reason=x_api_403", result.error)
            self.assertNotIn("x-request-id", result.error)

    def test_send_non_json_oversized_body_is_bounded(self):
        with tempfile.TemporaryDirectory() as td:
            instance = self._instance(td)
            instance._remember_direct_mention(
                "702", author="alice", author_id="42", conversation_id="702"
            )
            cfg = {
                "allowlist": ["42"],
                "dry_run": False,
                "max_run": 3,
                "max_day": 20,
                "max_user_day": 1,
                "allow_urls": False,
            }
            exc = xbot_xapi.XApiError(
                "HTTP 403 on POST /tweets",
                status=403,
                body="<html>" + ("Q" * 12000) + " Bearer " + SECRET_HEADER + "</html>",
                x_request_id="req-nonjson",
                action="post",
                method="POST",
                endpoint="/tweets",
            )
            with self._set_env(td), patch.object(
                adapter.xbot_worker, "load_config", return_value=cfg
            ), patch.object(
                adapter, "_summon_preflight_for_send",
                return_value={"ok": True, "code": "summoned", "method": "base_mention"},
            ), patch.object(
                adapter.xbot_xapi, "post_tweet", side_effect=exc
            ):
                result = asyncio.run(instance.send("702", "hi", reply_to="702"))
            self.assertFalse(result.success)
            self.assertIn("x-request-id=req-nonjson", result.error)
            detail = result.error
            if detail.startswith("x api: "):
                detail = detail[len("x api: ") :]
            self.assertLessEqual(len(detail), 300)
            self.assertNotIn(SECRET_HEADER, result.error)
            self.assertNotIn("Bearer", result.error)

    def test_send_outbound_ledger_path_surfaces_same_structured_fields(self):
        now_ts = int(time.time())
        with tempfile.TemporaryDirectory() as td:
            env = {
                "XBOT_STATE_DIR": td,
                "HERMES_HOME": td,
                "XBOT_APPROVAL_MODE": "on",
                "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                "XBOT_BOT_USERNAME": "testbot",
                "XBOT_USER_ID": "999",
                "XBOT_DRY_RUN": "0",
                "XBOT_ALLOWLIST": "42",
                "XBOT_OWNER_USER_IDS": "",
                "XBOT_OWNER_HANDLES": "",
                "XBOT_OPTOUT_KEYWORDS": "",
            }
            environ = {
                key: value
                for key, value in os.environ.items()
                if not key.startswith("XBOT_")
            }
            environ.update(env)
            with patch.dict(os.environ, environ, clear=True):
                broker = xbot_approval.ApprovalBroker(
                    profile_home=td, now=lambda: now_ts
                )

                class FakeRuntime:
                    owner = "gw-owner"

                    def bind_adapter(self, _adapter):
                        pass

                    def wake(self):
                        pass

                    async def start(self, adapter=None):
                        pass

                    async def stop(self):
                        pass

                runtime = FakeRuntime()
                runtime.broker = broker
                instance = adapter.XbotAdapter(
                    adapter.PlatformConfig(),
                    approval_runtime=runtime,
                    profile_home=td,
                    settings={},
                )
                created = broker.create_request(
                    "reply",
                    "444",
                    event_uuid="evt-444",
                    author_id="42",
                    author_username="stranger",
                    conversation_id="444",
                    trigger="poll",
                    summary={"tweet_id": "444"},
                    now=now_ts,
                )
                rid = created["request"]["request_id"]
                broker.claim_delivery(rid, "test", now=now_ts)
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
                    now=now_ts,
                )
                broker.decide(
                    rid,
                    "approve",
                    {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                    expected_delivery={
                        "platform": "matrix",
                        "chat_id": "!room:s",
                        "message_id": "$m",
                    },
                    now=now_ts,
                )
                claimed = broker.claim_dispatch(rid, runtime.owner, now=now_ts)
                self.assertIsNotNone(claimed)
                tweet = {
                    "id": "444",
                    "author_id": "42",
                    "conversation_id": "444",
                    "text": "hi",
                }
                cfg = {
                    "allowlist": ["42"],
                    "dry_run": False,
                    "max_run": 3,
                    "max_day": 20,
                    "max_user_day": 5,
                    "allow_urls": False,
                    "parent_depth": 3,
                    "max_images": 4,
                    "video_frames": 3,
                }
                instance.handle_message = AsyncMock()
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=cfg
                ), patch.object(
                    adapter.xbot_worker,
                    "_fetch_tweet",
                    return_value=(tweet, "stranger", {}),
                ), patch.object(
                    adapter.xbot_worker,
                    "owner_thread_check",
                    return_value=(True, ""),
                ), patch.object(
                    adapter.xbot_outbound, "resolve_account_id", return_value="999"
                ):
                    asyncio.run(instance.dispatch_approved_reply(claimed))
                with patch.object(
                    adapter.xbot_worker, "load_config", return_value=cfg
                ), patch.object(
                    adapter.xbot_xapi, "post_tweet", side_effect=_xapi_403()
                ):
                    result = asyncio.run(instance.send("444", "hi", reply_to="444"))
                self.assertFalse(result.success)
                for expected in (
                    "reason=x_api_403",
                    "x-request-id=req-403-abcdef",
                    "title=Forbidden",
                    "detail=You are not allowed to reply",
                ):
                    self.assertIn(expected, result.error)
                self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", result.error)
                ledger = xbot_outbound.OutboundLedger(profile_home=td)
                actions = ledger.list_actions(request_id=rid)
                self.assertEqual(actions[0]["state"], "failed")
                self.assertEqual(actions[0]["error_class"], "http_403")
                self.assertEqual(actions[0]["x_request_id"], "req-403-abcdef")
                self.assertIn(
                    "detail=You are not allowed to reply",
                    actions[0]["error_detail"],
                )
                self.assertEqual(
                    broker.get_request(rid)["status"], "post_failed"
                )
                store = xbot_store.open_store(profile_home=td)
                claim = store.get_reply_claim("444")
                self.assertEqual(claim["status"], "failed")
                self.assertEqual(int(claim["send_started"]), 1)
                self.assertIsNone(
                    ledger.claim_dispatch(actions[0]["action_id"], "other", now=1700000100)
                )


class _OperatorReplySetup(unittest.TestCase):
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
            "100": (
                {
                    "id": "100",
                    "author_id": "1001",
                    "conversation_id": "100",
                    "text": "my operator tweet",
                },
                "alice",
                {},
            )
        }

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _fetch(self, tweet_id):
        if str(tweet_id) not in self.tweets:
            raise RuntimeError("tweet not found")
        return self.tweets[str(tweet_id)]

    def _approve_claim(self, rid):
        now = int(time.time())
        broker = xbot_approval.ApprovalBroker(profile_home=self.td)
        broker.claim_delivery(rid, "test", now=now)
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
        broker.decide(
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
        return broker.claim_dispatch(rid, "gw-owner", now=now)

    def test_operator_reply_surfaces_structured_fields_and_stays_terminal(self):
        with patch("xbot_worker._fetch_tweet", side_effect=self._fetch), patch.object(
            xbot_operator_reply.xbot_summon,
            "enforce_for_reply",
            return_value=(True, {"ok": True, "code": "summoned", "method": "base_mention"}),
        ):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100", "text": "hello there"},
                profile_home=self.td,
            )
        self.assertTrue(result["ok"], result)
        request = self._approve_claim(result["request_id"])
        with patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch
        ), patch.object(
            xbot_operator_reply.xbot_summon,
            "enforce_for_reply",
            return_value=(True, {"ok": True, "code": "summoned", "method": "base_mention"}),
        ), patch("xbot_xapi.post_tweet", side_effect=_xapi_403()):
            failed = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(failed["status"], "post_failed", failed)
        self.assertIn("reason=x_api_403", failed["error"])
        self.assertIn("x-request-id=req-403-abcdef", failed["error"])
        self.assertIn("detail=You are not allowed to reply", failed["error"])
        self.assertNotIn("SUPER-SECRET-HEADER-TOKEN", json.dumps(failed))
        ledger = xbot_outbound.OutboundLedger(profile_home=self.td)
        actions = ledger.list_actions(request_id=result["request_id"])
        self.assertEqual(actions[0]["state"], "failed")
        self.assertEqual(actions[0]["x_request_id"], "req-403-abcdef")
        self.assertIn("detail=You are not allowed to reply", actions[0]["error_detail"])
        store = xbot_store.open_store(profile_home=self.td)
        self.assertEqual(store.get_reply_claim("100")["status"], "failed")
        with patch(
            "xbot_worker._fetch_tweet", side_effect=self._fetch
        ), patch("xbot_xapi.post_tweet") as replay:
            again = xbot_operator_reply.execute_approved_reply(
                request, profile_home=self.td
            )
        self.assertEqual(again["status"], "gate_rejected")
        self.assertIn("already_claimed", again["error"])
        replay.assert_not_called()


if __name__ == "__main__":
    unittest.main()
