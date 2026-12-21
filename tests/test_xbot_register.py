"""Tests that the plugin registers the expected client tools with bare schemas.

Mirrors the Hermes platform-plugin contract: tools.py exposes register_tools(ctx),
and every schema is a bare {name, description, parameters} object.
"""
import dataclasses
import importlib.util
import json
import os
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

EXPECTED_HOOKS = (
    "pre_tool_call",
    "post_tool_call",
    "transform_tool_result",
    "post_approval_response",
    "transform_llm_output",
    "pre_gateway_dispatch",
)

EXPECTED_TOOLS = {
    "xbot_doctor",
    "xbot_whoami",
    "xbot_mentions",
    "xbot_watch_once",
    "xbot_process_event",
    "xbot_post_original",
    "xbot_like",
    "xbot_reply",
}


def _load_tools():
    path = os.path.join(HERE, "xbot_tools.py")
    spec = importlib.util.spec_from_file_location("xbot_tools_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _gateway_stubs():
    """Minimal stand-ins for the Hermes gateway package so adapter imports bare."""
    gateway = types.ModuleType("gateway")
    gateway.__path__ = []
    config = types.ModuleType("gateway.config")

    class Platform(str):
        pass

    class PlatformConfig:
        def __init__(self, *args, **kwargs):
            pass

    config.Platform = Platform
    config.PlatformConfig = PlatformConfig

    platforms = types.ModuleType("gateway.platforms")
    platforms.__path__ = []
    base = types.ModuleType("gateway.platforms.base")

    class BasePlatformAdapter:
        def __init__(self, config=None, platform=None):
            self.config = config
            self.platform = platform

    class SendResult:
        def __init__(self, success=False, message_id="", error=""):
            self.success = success
            self.message_id = message_id
            self.error = error

    base.BasePlatformAdapter = BasePlatformAdapter
    base.SendResult = SendResult

    event = types.ModuleType("gateway.platforms.event")

    class MessageType:
        TEXT = "text"

    class SessionSource:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class MessageEvent:
        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    event.MessageType = MessageType
    event.SessionSource = SessionSource
    event.MessageEvent = MessageEvent

    registry = types.ModuleType("gateway.platform_registry")

    @dataclasses.dataclass
    class PlatformEntry:
        name: str = ""
        label: str = ""
        adapter_factory: object = None
        check_fn: object = None

    registry.PlatformEntry = PlatformEntry

    gateway.config = config
    gateway.platforms = platforms
    platforms.base = base
    platforms.event = event
    return {
        "gateway": gateway,
        "gateway.config": config,
        "gateway.platforms": platforms,
        "gateway.platforms.base": base,
        "gateway.platforms.event": event,
        "gateway.platform_registry": registry,
    }


def _manifest():
    """Read plugin.yaml version and provides_hooks without a YAML dependency."""
    with open(os.path.join(HERE, "plugin.yaml"), encoding="utf-8") as fh:
        lines = fh.read().splitlines()
    version = None
    hooks = []
    in_hooks = False
    for line in lines:
        if line.startswith("version:"):
            version = line.split(":", 1)[1].strip().strip('"').strip("'")
        elif line.startswith("provides_hooks:"):
            in_hooks = True
        elif in_hooks:
            if line.startswith("  - "):
                hooks.append(line.split("-", 1)[1].strip())
            elif line.strip() and not line.startswith(" "):
                in_hooks = False
    return version, hooks


class FakeCtx:
    def __init__(self):
        self.tools = {}
        self.toolsets = {}
        self.skills = {}

    def register_tool(self, name, schema=None, **kwargs):
        self.tools[name] = schema
        self.toolsets[name] = kwargs.get("toolset")

    def register_skill(self, name, path, description="", frontmatter=None):
        self.skills[name] = {"path": path, "description": description, "frontmatter": frontmatter}


class PluginRegisterTest(unittest.TestCase):
    def _load_plugin(self):
        path = os.path.join(HERE, "__init__.py")
        spec = importlib.util.spec_from_file_location("xbot_plugin_under_test", path)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    def _ctx(self, register_hook=None):
        class Ctx:
            def __init__(self):
                self.platforms = []
                self.tools = {}
                self.hooks = {}
                self.platform_handlers = []

            def register_platform(self, **kwargs):
                self.platforms.append(kwargs)

            def register_platform_handler(self, platform, factory):
                self.platform_handlers.append(platform)

            def register_tool(self, name, schema=None, **kwargs):
                self.tools[name] = schema

            def register_skill(self, *args, **kwargs):
                pass

            def get_config(self, key, default=None):
                return default

            def register_hook(self, name, callback):
                if register_hook is not None:
                    return register_hook(name, callback)
                self.hooks[name] = callback

        return Ctx()

    def test_missing_register_hook_disables_platform_fail_closed(self):
        plugin = self._load_plugin()
        ctx = self._ctx()
        ctx.register_hook = None
        plugin.register(ctx)
        self.assertEqual(ctx.platforms, [])

    def test_register_hook_failure_disables_platform_fail_closed(self):
        plugin = self._load_plugin()

        def fail_hook(name, callback):
            if name == "pre_tool_call":
                raise RuntimeError("hook registration failed")

        ctx = self._ctx(register_hook=fail_hook)
        plugin.register(ctx)
        self.assertEqual(ctx.platforms, [])

    def test_transform_llm_output_hook_registered_and_trims_x_reply(self):
        plugin = self._load_plugin()
        ctx = self._ctx()
        fake_adapter = types.SimpleNamespace(register=lambda *args, **kwargs: None)
        with patch.dict(sys.modules, {"adapter": fake_adapter}):
            plugin.register(ctx)
        self.assertIn("transform_llm_output", ctx.hooks)
        hook = ctx.hooks["transform_llm_output"]
        self.assertTrue(callable(hook))
        overlong = "First complete sentence here. " + ("padding words " * 40)
        trimmed = hook(overlong, platform="x")
        self.assertIsNotNone(trimmed)
        self.assertLessEqual(len(trimmed), 280)
        self.assertTrue(trimmed.endswith("."))
        self.assertIsNone(hook(overlong, platform="matrix"))

    def test_registered_hint_and_hook_bind_custom_profile_signature(self):
        plugin = self._load_plugin()
        ctx = self._ctx()
        with tempfile.TemporaryDirectory() as tmp:
            with open(os.path.join(tmp, ".env"), "w", encoding="utf-8") as fh:
                fh.write("XBOT_REPLY_SIGNATURE=AI\n")
            with patch.dict(
                os.environ,
                {"HERMES_HOME": tmp, "XBOT_STATE_DIR": os.path.join(tmp, "state")},
                clear=False,
            ):
                os.environ.pop("XBOT_REPLY_SIGNATURE", None)
                with patch.dict(sys.modules, _gateway_stubs()):
                    plugin.register(ctx)
            hint = ctx.platforms[0].get("platform_hint", "")
            self.assertIn("at most 277 weighted characters", hint)
            hook = ctx.hooks["transform_llm_output"]
            trimmed = hook("word " * 100, platform="x")
            self.assertIsNotNone(trimmed)
            self.assertLessEqual(len(trimmed), 277)

    def test_any_hook_registration_failure_disables_platform(self):
        plugin = self._load_plugin()
        for failing in EXPECTED_HOOKS:
            with self.subTest(hook=failing):
                def fail_hook(name, callback, _failing=failing):
                    if name == _failing:
                        raise RuntimeError("hook registration failed")

                ctx = self._ctx(register_hook=fail_hook)
                plugin.register(ctx)
                self.assertEqual(ctx.platforms, [])

    def test_register_registers_exact_hooks_and_platform(self):
        plugin = self._load_plugin()
        ctx = self._ctx()
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(
                os.environ,
                {"HERMES_HOME": tmp, "XBOT_STATE_DIR": os.path.join(tmp, "state")},
            ):
                with patch.dict(sys.modules, _gateway_stubs()):
                    plugin.register(ctx)
            self.assertFalse(os.path.exists(os.path.join(tmp, "state")))
        for required in EXPECTED_HOOKS:
            self.assertIn(required, ctx.hooks)
        for name, callback in ctx.hooks.items():
            self.assertEqual(getattr(callback, "__name__", ""), name)
        self.assertEqual([entry.get("name") for entry in ctx.platforms], ["x"])
        self.assertEqual(sorted(ctx.platform_handlers), ["matrix", "telegram"])

    def test_manifest_hooks_match_registered_hooks(self):
        plugin = self._load_plugin()
        ctx = self._ctx()
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(
                os.environ,
                {"HERMES_HOME": tmp, "XBOT_STATE_DIR": os.path.join(tmp, "state")},
            ):
                with patch.dict(sys.modules, _gateway_stubs()):
                    plugin.register(ctx)
        _, hooks = _manifest()
        self.assertEqual(hooks, list(ctx.hooks))
        for required in EXPECTED_HOOKS:
            self.assertIn(required, hooks)

    def test_pre_gateway_dispatch_hook_skips_only_approval_room_commands(self):
        plugin = self._load_plugin()
        with tempfile.TemporaryDirectory() as tmp:
            with patch.dict(
                os.environ,
                {
                    "HERMES_HOME": tmp,
                    "XBOT_STATE_DIR": os.path.join(tmp, "state"),
                    "XBOT_APPROVAL_MATRIX_ROOM_ID": "!room:s",
                    "XBOT_APPROVAL_MATRIX_USER_ID": "@op:s",
                    "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "123",
                    "XBOT_APPROVAL_TELEGRAM_USER_ID": "456",
                },
            ):
                with patch.dict(sys.modules, _gateway_stubs()):
                    ctx = self._ctx()
                    plugin.register(ctx)
                    hook = ctx.hooks["pre_gateway_dispatch"]
                    approval_event = types.SimpleNamespace(
                        text="xbot approve r1",
                        source=types.SimpleNamespace(
                            platform="matrix", chat_id="!room:s"
                        ),
                    )
                    self.assertEqual(
                        hook(event=approval_event),
                        {"action": "skip", "reason": "xbot approval command"},
                    )
                    other_room = types.SimpleNamespace(
                        text="xbot approve r1",
                        source=types.SimpleNamespace(
                            platform="matrix", chat_id="!other:s"
                        ),
                    )
                    self.assertIsNone(hook(event=other_room))
                    self.assertIsNone(
                        hook(
                            event=types.SimpleNamespace(
                                text="/stop",
                                source=types.SimpleNamespace(
                                    platform="matrix", chat_id="!room:s"
                                ),
                            )
                        )
                    )
                    self.assertIsNone(hook(event=None))

    def test_manifest_version_matches_user_agent_versions(self):
        version, _ = _manifest()
        self.assertTrue(version)
        pattern = re.compile(r"hermes-xbot/(\d+\.\d+\.\d+)")
        observed = {}
        for name in os.listdir(HERE):
            if not name.endswith(".py"):
                continue
            with open(os.path.join(HERE, name), encoding="utf-8") as fh:
                for match in pattern.finditer(fh.read()):
                    observed.setdefault(name, set()).add(match.group(1))
        self.assertTrue(observed, "expected at least one hermes-xbot user agent")
        for name, versions in observed.items():
            with self.subTest(file=name):
                self.assertEqual(versions, {version})


class RegisterTest(unittest.TestCase):
    def setUp(self):
        self.ctx = FakeCtx()
        _load_tools().register_tools(self.ctx)

    def test_all_expected_tools_registered(self):
        self.assertEqual(EXPECTED_TOOLS, set(self.ctx.tools))
        self.assertNotIn("xbot_webhook_crc", self.ctx.tools)

    def test_schemas_are_bare_function_objects(self):
        for name, schema in self.ctx.tools.items():
            with self.subTest(tool=name):
                self.assertEqual(schema.get("name"), name)
                self.assertIn("parameters", schema)
                self.assertNotIn("function", schema)
                self.assertNotEqual(schema.get("type"), "function")

    def test_reply_tool_is_gated_in_reactor_toolset(self):
        self.assertIn("xbot_reply", self.ctx.tools)
        self.assertEqual(self.ctx.toolsets["xbot_reply"], "xbot_reactor")
        self.assertNotEqual(self.ctx.toolsets["xbot_reply"], "xbot")
        schema = self.ctx.tools["xbot_reply"]
        self.assertEqual(schema["name"], "xbot_reply")
        self.assertEqual(
            set(schema["parameters"]["required"]), {"tweet_id"}
        )
        self.assertIn("text", schema["parameters"]["properties"])

    def test_original_post_uses_its_own_toolset(self):
        self.assertEqual(self.ctx.toolsets["xbot_post_original"], "xbot_poster")
        self.assertEqual(self.ctx.toolsets["xbot_doctor"], "xbot")

    def test_like_uses_its_own_reactor_toolset(self):
        self.assertEqual(self.ctx.toolsets["xbot_like"], "xbot_reactor")
        self.assertNotEqual(self.ctx.toolsets["xbot_like"], "xbot")
        self.assertEqual(self.ctx.toolsets["xbot_reply"], "xbot_reactor")

    def test_bundled_skill_registered(self):
        self.assertIn("operate", self.ctx.skills)
        path = self.ctx.skills["operate"]["path"]
        self.assertTrue(os.path.exists(path))
        with open(path, encoding="utf-8") as fh:
            self.assertIn("Operating xbot", fh.read())


class PostOriginalToolProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.tools = _load_tools()

    def test_schema_accepts_optional_public_safe_provenance_object(self):
        self.ctx = FakeCtx()
        self.tools.register_tools(self.ctx)
        schema = self.ctx.tools["xbot_post_original"]
        self.assertEqual(set(schema["parameters"]["required"]), {"text"})
        props = schema["parameters"]["properties"]
        self.assertIn("provenance", props)
        prov = props["provenance"]
        self.assertEqual(prov["type"], "object")
        self.assertFalse(prov.get("additionalProperties", True))
        self.assertEqual(
            set(prov["properties"]),
            {
                "subject",
                "claim",
                "source_name",
                "source_url",
                "source_tweet_id",
                "draft_summary",
            },
        )
        description = (schema["description"] + " " + prov["description"]).lower()
        self.assertIn("public-safe", description)
        self.assertIn("never include private session", description)
        self.assertIn("ranking/claim", schema["description"].lower())
        self.assertIn("no deterministic claim gate", description)
        self.assertIn("best-effort screening", description)
        self.assertIn("not a guarantee", description)
        self.assertIn("operators remain responsible", description)
        self.assertIn("ipv6 literals", prov["properties"]["source_url"]["description"].lower())
        self.assertIn(
            "never raw session ids, hostnames, paths, transcripts, or credentials",
            prov["properties"]["draft_summary"]["description"].lower(),
        )

    def test_handler_forwards_provenance_and_profile_home(self):
        provenance = {
            "subject": "DeepSeek V4.1 Flash 1214",
            "claim": "#2 on the board",
            "source_url": "https://example.com/board",
        }
        with patch.object(
            self.tools.xbot_original,
            "post_original",
            return_value={"posted": False, "dry_run": True, "provenance_recorded": False},
        ) as post:
            raw = self.tools._tool_post_original(
                {"text": "A ranking post.", "provenance": provenance},
                _profile_home="/tmp/profile",
            )
        post.assert_called_once_with(
            "A ranking post.",
            profile_home="/tmp/profile",
            provenance=provenance,
        )
        self.assertIn('"dry_run": true', raw)

    def test_handler_without_provenance_preserves_old_call_shape(self):
        with patch.object(
            self.tools.xbot_original,
            "post_original",
            return_value={"posted": False, "dry_run": True, "provenance_recorded": False},
        ) as post:
            self.tools._tool_post_original({"text": "A plain post."})
        post.assert_called_once_with(
            "A plain post.",
            profile_home=None,
            provenance=None,
        )

    def test_handler_rejects_missing_text_before_calling_original(self):
        with patch.object(self.tools.xbot_original, "post_original") as post:
            self.assertEqual(
                self.tools._tool_post_original({"provenance": {"subject": "x"}}),
                "error: text is required",
            )
        post.assert_not_called()

    def _profile_env(self, root, *, dry_run):
        home = Path(root, "home")
        hermes = Path(root, "hermes")
        profile = Path(root, "profile")
        for path in (home, hermes, profile):
            path.mkdir(parents=True, exist_ok=True)
        dry = "1" if dry_run else "0"
        (profile / ".env").write_text(
            f"XBOT_DRY_RUN={dry}\nXBOT_ALLOW_ORIGINALS={'0' if dry_run else '1'}\n",
            encoding="utf-8",
        )
        env = {
            "HOME": str(home),
            "HERMES_HOME": str(hermes),
            "XBOT_STATE_DIR": "",
            "XBOT_USER_ID": "42",
            "XBOT_DRY_RUN": dry,
            "XBOT_ALLOW_ORIGINALS": "0" if dry_run else "1",
            "XBOT_MAX_ORIGINALS_DAILY": "20",
            "XBOT_MIN_ORIGINAL_INTERVAL": "0",
            "XBOT_ALLOWLIST": "alice",
            "XBOT_OWNER_USER_IDS": "",
            "XBOT_OWNER_HANDLES": "",
        }
        return home, hermes, profile, env

    def test_handler_dry_run_forwards_provenance_without_writing_state(self):
        provenance = {
            "subject": "DeepSeek V4.1 Flash 1214",
            "claim": "Ranks #2 on the Artificial Analysis Intelligence Index",
            "source_name": "Artificial Analysis",
            "source_url": "https://artificialanalysis.ai/leaderboards/models",
        }
        with tempfile.TemporaryDirectory() as td:
            home, hermes, profile, env = self._profile_env(td, dry_run=True)
            with patch.dict(os.environ, env, clear=False):
                raw = self.tools._tool_post_original(
                    {
                        "text": "A downloadable model just landed #2 on the board.",
                        "provenance": provenance,
                    },
                    _profile_home=str(profile),
                )
            out = json.loads(raw)
            self.assertFalse(out["posted"])
            self.assertTrue(out["dry_run"])
            self.assertFalse(out["provenance_recorded"])
            self.assertEqual(out["provenance"]["subject"], provenance["subject"])
            self.assertEqual(list(Path(td).rglob("state.json")), [])
            self.assertFalse((profile / "xbot").exists())
            self.assertFalse((home / ".hermes").exists())

    def test_handler_live_scopes_provenance_to_captured_profile_state(self):
        provenance = {
            "subject": "DeepSeek V4.1 Flash 1214",
            "claim": "Ranks #2 on the Artificial Analysis Intelligence Index",
            "source_name": "Artificial Analysis",
            "source_url": "https://artificialanalysis.ai/leaderboards/models",
            "source_tweet_id": "1234567890123456789",
            "draft_summary": "Open-weights model scored #2 behind the top model",
        }
        with tempfile.TemporaryDirectory() as td:
            home, hermes, profile, env = self._profile_env(td, dry_run=False)
            ambient_subject = "Ambient conflicting model"
            with patch.dict(os.environ, env, clear=False):
                self.tools.xbot_store.open_store(
                    profile_home=str(hermes)
                ).remember_provenance("4242", {"subject": ambient_subject}, now=1)
                with patch.object(
                    self.tools.xbot_original.xbot_xapi,
                    "get_user_tweets",
                    return_value={"data": []},
                ), patch.object(
                    self.tools.xbot_original.xbot_xapi,
                    "post_tweet",
                    return_value={"data": {"id": "4242"}},
                ) as post:
                    raw = self.tools._tool_post_original(
                        {
                            "text": "A downloadable model just landed #2 on the board.",
                            "provenance": provenance,
                        },
                        _profile_home=str(profile),
                    )
                self.assertEqual(post.call_count, 1)
                out = json.loads(raw)
                self.assertTrue(out["posted"])
                self.assertTrue(out["provenance_recorded"])
                self.assertEqual(out["tweet_id"], "4242")
                self.assertEqual(out["provenance"]["subject"], provenance["subject"])
                profile_entries = self.tools.xbot_store.open_store(
                    profile_home=str(profile)
                ).lookup_provenance(["4242"])
                self.assertEqual(profile_entries[0]["subject"], provenance["subject"])
                ambient_entries = self.tools.xbot_store.open_store(
                    profile_home=str(hermes)
                ).lookup_provenance(["4242"])
                self.assertEqual(ambient_entries[0]["subject"], ambient_subject)
                self.assertFalse((home / ".hermes").exists())
                self.assertEqual(list(Path(td).rglob("state.json")), [])


if __name__ == "__main__":
    unittest.main()
