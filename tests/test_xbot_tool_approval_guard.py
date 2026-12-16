"""Offline tests for issue #19 Step 1: tool-argument integrity guard policy."""
import json
import os
import sqlite3
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_approval  # noqa: E402
import xbot_settings  # noqa: E402
import xbot_tool_approval  # noqa: E402
import xbot_tools  # noqa: E402


def _env(td, **overrides):
    env = {
        "XBOT_STATE_DIR": td,
        "HERMES_HOME": td,
        "HERMES_SESSION_PLATFORM": "x",
        "HERMES_SESSION_CHAT_ID": "200",
        "HERMES_SESSION_MESSAGE_ID": "100",
        "HERMES_SESSION_KEY": "agent:main:x:group:200",
        "HERMES_SESSION_USER_NAME": "alice",
        "HERMES_SESSION_USER_ID": "42",
        "XBOT_APPROVAL_MODE": "on",
        "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
        "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
        "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
        "XBOT_APPROVAL_TELEGRAM_USER_ID": "",
        "XBOT_APPROVAL_CLI_UID": "",
        "XBOT_APPROVAL_TTL_SECONDS": "3600",
        "XBOT_APPROVAL_DISPATCH_TTL_SECONDS": "300",
        "XBOT_APPROVAL_MAX_PENDING": "20",
        "XBOT_APPROVAL_AUDIT_MAX": "500",
        "XBOT_TOOL_APPROVAL_MODE": "on",
        "XBOT_TOOL_APPROVAL_TTL_SECONDS": "300",
        "XBOT_TOOL_APPROVAL_MAX_ARGS_CHARS": "1000",
        "XBOT_TOOL_APPROVAL_MAX_CONTEXT_CHARS": "1000",
        "XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS": "2000",
        "XBOT_DRY_RUN": "0",
        "XBOT_ALLOWLIST": "alice",
    }
    env.update(overrides)
    return {key: value for key, value in env.items() if value is not None}


class GuardDetectionTest(unittest.TestCase):
    def test_default_detection_is_truthfully_unavailable(self):
        guard = xbot_tool_approval.detect_args_binding_guard()
        self.assertEqual(
            guard,
            {
                "status": "unavailable",
                "contract": "",
                "source": "documented-api",
            },
        )
        self.assertNotEqual(guard["status"], "verified")

    def test_detection_uses_no_private_hermes_introspection(self):
        with patch(
            "builtins.__import__", side_effect=AssertionError("must not import")
        ), patch("builtins.open", side_effect=AssertionError("must not read files")):
            guard = xbot_tool_approval.detect_args_binding_guard()
        self.assertEqual(guard["status"], "unavailable")
        self.assertEqual(guard["contract"], "")
        self.assertEqual(guard["source"], "documented-api")

    def test_future_contract_shape_names_are_prepared(self):
        self.assertEqual(
            set(xbot_tool_approval.ARGS_BINDING_GUARD_CONTRACTS),
            {"modify_rejection", "final_args_binding", "pre_dispatch_hook"},
        )
        self.assertEqual(
            xbot_tool_approval.POST_TOOL_MISMATCH_CONTAINMENT_STATUS,
            "best_effort_not_verified",
        )

    def test_guard_result_normalization_never_fakes_verified(self):
        with patch.object(
            xbot_tool_approval,
            "detect_args_binding_guard",
            side_effect=RuntimeError("detection failed"),
        ):
            guard = xbot_tool_approval._safe_detect_args_binding_guard()
        self.assertEqual(guard["status"], "unknown")
        self.assertEqual(guard["contract"], "")

        cases = (
            {"status": "bogus", "contract": "", "source": "documented-api"},
            {"status": "verified", "contract": "made_up", "source": "documented-api"},
            {"status": "verified", "contract": "", "source": "documented-api"},
            {"status": "verified", "contract": "modify_rejection", "source": "private"},
            # No contract adapter is implemented in Step 1, so even a named
            # documented contract cannot be trusted as verified yet.
            {"status": "verified", "contract": "modify_rejection", "source": "documented-api"},
            {"status": "verified", "contract": "final_args_binding", "source": "documented-api"},
            "not-a-dict",
        )
        for value in cases:
            with self.subTest(value=value), patch.object(
                xbot_tool_approval,
                "detect_args_binding_guard",
                lambda value=value: value,
            ):
                guard = xbot_tool_approval._safe_detect_args_binding_guard()
                self.assertNotEqual(guard["status"], "verified")
                self.assertEqual(guard["contract"], "")
                self.assertEqual(guard["source"], "documented-api")


class GuardPolicyConfigTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(os.environ, _env(self.td), clear=False)
        self._env.start()
        os.environ.pop("XBOT_TOOL_APPROVAL_GUARD_POLICY", None)

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def test_default_is_warn_and_choices_parse(self):
        cfg = xbot_settings.PluginConfig(
            settings={}, profile_home=self.td
        ).tool_approval_cfg()
        self.assertEqual(cfg["guard_policy"], "warn")
        for raw, expected in (
            ("warn", "warn"),
            ("STRICT", "strict"),
            ("  warn  ", "warn"),
            ("", "warn"),
            ("bogus", "strict"),
            ("0", "strict"),
            ("TRUE", "strict"),
        ):
            with self.subTest(raw=raw):
                with patch.dict(
                    os.environ, {"XBOT_TOOL_APPROVAL_GUARD_POLICY": raw}, clear=False
                ):
                    cfg = xbot_settings.PluginConfig(
                        settings={}, profile_home=self.td
                    ).tool_approval_cfg()
                self.assertEqual(cfg["guard_policy"], expected)

    def test_settings_and_env_precedence(self):
        saved = os.environ.pop("XBOT_TOOL_APPROVAL_GUARD_POLICY", None)
        try:
            cfg = xbot_settings.PluginConfig(
                settings={"tool_approval_guard_policy": "strict"},
                profile_home=self.td,
            ).tool_approval_cfg()
            self.assertEqual(cfg["guard_policy"], "strict")
            cfg = xbot_settings.PluginConfig(
                settings={"tool_approval_guard_policy": "nonsense"},
                profile_home=self.td,
            ).tool_approval_cfg()
            self.assertEqual(cfg["guard_policy"], "strict")
            with patch.dict(
                os.environ, {"XBOT_TOOL_APPROVAL_GUARD_POLICY": "warn"}, clear=False
            ):
                cfg = xbot_settings.PluginConfig(
                    settings={"tool_approval_guard_policy": "strict"},
                    profile_home=self.td,
                ).tool_approval_cfg()
            self.assertEqual(cfg["guard_policy"], "warn")
        finally:
            if saved is not None:
                os.environ["XBOT_TOOL_APPROVAL_GUARD_POLICY"] = saved


class GuardPolicyBehaviorTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self.clock = int(time.time())
        self._env = patch.dict(os.environ, _env(self.td), clear=False)
        self._env.start()
        os.environ.pop("XBOT_TOOL_APPROVAL_GUARD_POLICY", None)
        self.broker = xbot_approval.ApprovalBroker(now=lambda: self.clock)
        self.controller = xbot_tool_approval.ToolApprovalController(
            settings={}, profile_home=self.td, broker=self.broker
        )
        self.controller.clear_mention_contexts()
        self.controller.clear_pending_state()
        self.controller.remember_mention_context(
            tweet_id="100",
            conversation_id="200",
            author="alice",
            author_id="42",
            text="please look up the latest docs",
            channel_context="Parent thread: @alice: hello",
        )
        self.gateway_calls = []
        self.controller._gate_ready_error = lambda session_key: ""
        self.controller._resolve_gateway = self._fake_resolve_gateway

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()
        self.controller.clear_mention_contexts()
        self.controller.clear_pending_state()

    def _fake_resolve_gateway(self, session_key, choice, request_id, reason=""):
        self.gateway_calls.append((session_key, choice, request_id, reason))
        return 1

    def _audit_rows(self):
        path = os.path.join(self.td, "xbot.sqlite3")
        if not os.path.exists(path):
            return []
        conn = sqlite3.connect(path)
        try:
            table = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table'"
                " AND name='approval_audit'"
            ).fetchone()
            if table is None:
                return []
            return [
                (row[0], row[1])
                for row in conn.execute(
                    "SELECT action, detail FROM approval_audit ORDER BY id ASC"
                ).fetchall()
            ]
        finally:
            conn.close()

    def _pre_call(self, *, tool_name="x_search", args=None, call_id="call-1"):
        return self.controller.pre_tool_call(
            tool_name=tool_name,
            args=args if args is not None else {"query": "release notes"},
            task_id="task-1",
            session_id="sess-1",
            tool_call_id=call_id,
            turn_id="turn-1",
        )

    def test_strict_blocks_pre_gate_without_token_request_gate_or_execution(self):
        with patch.dict(
            os.environ, {"XBOT_TOOL_APPROVAL_GUARD_POLICY": "strict"}, clear=False
        ):
            blocked = self._pre_call()
        self.assertEqual(blocked["action"], "block")
        self.assertIn("DENIED", blocked["message"])
        self.assertIn("args_integrity_guard_unverified", blocked["message"])
        self.assertEqual(self.broker.list_requests(), [])
        self.assertEqual(self.controller._pending, {})
        self.assertEqual(self.controller._executions, {})
        self.assertEqual(self.gateway_calls, [])
        actions = self._audit_rows()
        self.assertEqual(actions[-1][0], "tool_blocked")
        self.assertIn("reason=args_integrity_guard_unverified", actions[-1][1])
        self.assertIn("guard_policy=strict", actions[-1][1])
        self.assertIn("args_binding_guard_status=unavailable", actions[-1][1])

    def test_invalid_policy_fails_closed_to_strict(self):
        with patch.dict(
            os.environ, {"XBOT_TOOL_APPROVAL_GUARD_POLICY": "bogus"}, clear=False
        ):
            blocked = self._pre_call(call_id="call-invalid-policy")
        self.assertEqual(blocked["action"], "block")
        self.assertIn("args_integrity_guard_unverified", blocked["message"])
        self.assertEqual(self.broker.list_requests(), [])
        self.assertEqual(self.controller._pending, {})
        self.assertEqual(self.controller._executions, {})

    def test_strict_blocks_unknown_guard_status_too(self):
        with patch.dict(
            os.environ, {"XBOT_TOOL_APPROVAL_GUARD_POLICY": "strict"}, clear=False
        ), patch.object(
            xbot_tool_approval,
            "detect_args_binding_guard",
            lambda: {
                "status": "unknown",
                "contract": "",
                "source": "documented-api",
            },
        ):
            blocked = self._pre_call(call_id="call-unknown-guard")
        self.assertEqual(blocked["action"], "block")
        self.assertIn("args_integrity_guard_unverified", blocked["message"])
        self.assertEqual(self.broker.list_requests(), [])
        self.assertEqual(self.controller._pending, {})
        self.assertEqual(self.controller._executions, {})

    def test_warn_default_preserves_gate_and_post_tool_containment(self):
        hook = self._pre_call(call_id="call-warn")
        self.assertEqual(hook.get("action"), "approve")
        token = xbot_tool_approval._token_from_text(hook.get("message"))
        self.assertTrue(token)
        self.assertEqual(self.broker.list_requests(), [])
        self.assertIn(token, self.controller._pending)
        meta = self.controller._pending[token]
        self.assertEqual(meta["guard_policy"], "warn")
        self.assertEqual(meta["args_binding_guard"]["status"], "unavailable")
        self.assertEqual(meta["args_hash"], xbot_tool_approval.canonical_args_hash({"query": "release notes"}))
        self.assertEqual(self.gateway_calls, [])

        mutated = {"query": "different query"}
        key = self.controller._exec_key("sess-1", "turn-1", "call-warn", "x_search")
        self.controller.post_tool_call(
            tool_name="x_search",
            args=mutated,
            result="mutated result",
            task_id="task-1",
            session_id="sess-1",
            tool_call_id="call-warn",
            turn_id="turn-1",
            status="ok",
        )
        actions = [action for action, _ in self._audit_rows()]
        self.assertIn("tool_args_mismatch", actions)
        self.assertIn(key, self.controller._withheld_results)
        wrapped = self.controller.transform_tool_result(
            tool_name="x_search",
            args=mutated,
            result="mutated result",
            task_id="task-1",
            session_id="sess-1",
            tool_call_id="call-warn",
            turn_id="turn-1",
        )
        self.assertIsNotNone(wrapped)
        self.assertIn("DENIED", wrapped)
        self.assertIn("withheld", wrapped)

    def test_strict_and_warn_do_not_touch_non_x_sessions(self):
        with patch.dict(os.environ, {"HERMES_SESSION_PLATFORM": "telegram"}), patch.dict(
            os.environ, {"XBOT_TOOL_APPROVAL_GUARD_POLICY": "strict"}, clear=False
        ):
            self.assertIsNone(self._pre_call(call_id="call-non-x"))
        self.assertEqual(self.broker.list_requests(), [])
        self.assertEqual(self.controller._pending, {})
        self.assertEqual(self._audit_rows(), [])


class GuardPolicyDoctorTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name
        self._env = patch.dict(os.environ, _env(self.td), clear=False)
        self._env.start()
        os.environ.pop("XBOT_TOOL_APPROVAL_GUARD_POLICY", None)

    def tearDown(self):
        self._env.stop()
        self._td.cleanup()

    def _doctor(self):
        return json.loads(
            xbot_tools._tool_doctor(_settings={}, _profile_home=self.td)
        )

    def test_doctor_reports_policy_guard_and_warning_without_secrets(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_CLIENT_SECRET": "SUPERSECRET_CLIENT",
                "XBOT_LLM_API_KEY": "SUPERSECRET_LLM",
            },
            clear=False,
        ), patch.object(
            xbot_tool_approval,
            "_hermes_pre_tool_call_hook_inventory",
            lambda: None,
        ):
            info = self._doctor()
        ta = info["tool_approval"]
        self.assertEqual(ta["guard_policy"], "warn")
        self.assertEqual(
            ta["args_binding_guard"],
            {
                "status": "unavailable",
                "contract": "",
                "source": "documented-api",
            },
        )
        self.assertEqual(ta["readiness"]["upstream_guard"], "unavailable")
        self.assertEqual(
            ta["readiness"]["post_tool_mismatch_containment"],
            "best_effort_not_verified",
        )
        self.assertIn(
            xbot_tool_approval.TOOL_APPROVAL_GUARD_WARNING, info["warnings"]
        )
        warning = xbot_tool_approval.TOOL_APPROVAL_GUARD_WARNING
        self.assertIn("warn", warning)
        self.assertIn("not verified", warning)
        rendered = json.dumps({"tool_approval": ta, "warnings": info["warnings"]})
        self.assertNotIn("SUPERSECRET_CLIENT", rendered)
        self.assertNotIn("SUPERSECRET_LLM", rendered)
        self.assertNotIn("alice", rendered)
        self.assertNotIn("!room:s", rendered)

    def test_doctor_strict_has_no_warn_warning_and_mode_off_is_quiet(self):
        with patch.dict(
            os.environ, {"XBOT_TOOL_APPROVAL_GUARD_POLICY": "strict"}, clear=False
        ):
            info = self._doctor()
        ta = info["tool_approval"]
        self.assertEqual(ta["guard_policy"], "strict")
        self.assertEqual(ta["args_binding_guard"]["status"], "unavailable")
        self.assertNotIn(
            xbot_tool_approval.TOOL_APPROVAL_GUARD_WARNING, info["warnings"]
        )

        with patch.dict(
            os.environ,
            {"XBOT_TOOL_APPROVAL_MODE": "off"},
            clear=False,
        ):
            os.environ.pop("XBOT_TOOL_APPROVAL_GUARD_POLICY", None)
            info_off = self._doctor()
        self.assertEqual(info_off["tool_approval"]["mode"], "off")
        self.assertEqual(info_off["tool_approval"]["guard_policy"], "warn")
        self.assertEqual(
            info_off["tool_approval"]["args_binding_guard"]["status"], "unavailable"
        )
        self.assertNotIn(
            xbot_tool_approval.TOOL_APPROVAL_GUARD_WARNING, info_off["warnings"]
        )

    def test_doctor_config_failure_keeps_guard_fields_truthful(self):
        with patch.object(
            xbot_settings.PluginConfig,
            "tool_approval_cfg",
            side_effect=RuntimeError("config read failed"),
        ):
            info = self._doctor()
        ta = info["tool_approval"]
        self.assertIsNone(ta["guard_policy"])
        self.assertEqual(ta["args_binding_guard"]["status"], "unavailable")
        self.assertEqual(ta["args_binding_guard"]["contract"], "")
        self.assertEqual(ta["args_binding_guard"]["source"], "documented-api")
        self.assertNotIn(
            xbot_tool_approval.TOOL_APPROVAL_GUARD_WARNING, info["warnings"]
        )


if __name__ == "__main__":
    unittest.main()
