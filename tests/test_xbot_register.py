"""Tests that the plugin registers the expected client tools with bare schemas.

Mirrors the Hermes platform-plugin contract: tools.py exposes register_tools(ctx),
and every schema is a bare {name, description, parameters} object.
"""
import importlib.util
import os
import unittest

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

EXPECTED_TOOLS = {
    "xbot_doctor",
    "xbot_whoami",
    "xbot_mentions",
    "xbot_watch_once",
    "xbot_process_event",
    "xbot_webhook_crc",
    "xbot_post_original",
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

    def test_manual_reply_tool_is_gone(self):
        self.assertNotIn("xbot_reply", self.ctx.tools)

    def test_original_post_uses_its_own_toolset(self):
        self.assertEqual(self.ctx.toolsets["xbot_post_original"], "xbot_poster")
        self.assertEqual(self.ctx.toolsets["xbot_doctor"], "xbot")

    def test_bundled_skill_registered(self):
        self.assertIn("operate", self.ctx.skills)
        path = self.ctx.skills["operate"]["path"]
        self.assertTrue(os.path.exists(path))
        with open(path, encoding="utf-8") as fh:
            self.assertIn("Operating xbot", fh.read())


class PackageRegisterTest(unittest.TestCase):
    def test_tools_only_context_still_registers_pre_dispatch_hook(self):
        import importlib.util

        spec = importlib.util.spec_from_file_location(
            "xbot_package_under_test", os.path.join(HERE, "__init__.py")
        )
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        class ToolsOnlyCtx(FakeCtx):
            def __init__(self):
                super().__init__()
                self.hooks = {}

            def register_hook(self, name, fn):
                self.hooks[name] = fn

        ctx = ToolsOnlyCtx()
        module.register(ctx)
        self.assertIn("pre_gateway_dispatch", ctx.hooks)
        self.assertEqual(EXPECTED_TOOLS, set(ctx.tools))


if __name__ == "__main__":
    unittest.main()
