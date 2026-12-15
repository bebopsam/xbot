"""Tests that the plugin registers the expected client tools with bare schemas.

Mirrors the Hermes platform-plugin contract: tools.py exposes register_tools(ctx),
and every schema is a bare {name, description, parameters} object.
"""
import importlib.util
import os
import sys
import types
import unittest
from unittest.mock import patch

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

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

            def register_platform(self, **kwargs):
                self.platforms.append(kwargs)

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
