"""Tests that the plugin registers the expected client tools with bare schemas.

Mirrors the Hermes platform-plugin contract: tools.py exposes register_tools(ctx),
and every schema is a bare {name, description, parameters} object.
"""
import dataclasses
import importlib.util
import os
import re
import sys
import tempfile
import types
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

EXPECTED_HOOKS = (
    "pre_tool_call",
    "post_tool_call",
    "transform_tool_result",
    "post_approval_response",
)

EXPECTED_TOOLS = {
    "xbot_doctor",
    "xbot_whoami",
    "xbot_mentions",
    "xbot_watch_once",
    "xbot_process_event",
    "xbot_webhook_crc",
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


if __name__ == "__main__":
    unittest.main()
