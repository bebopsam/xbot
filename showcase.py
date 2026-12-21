"""Showcase: register the xbot plugin into a fake ctx and exercise every tool.

Runs fully offline. Tools that need credentials fail closed with a clear error;
that is the point. dry-run is forced on so nothing can post.
"""
from __future__ import annotations

import importlib.util
import json
import os
import sys
import tempfile

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)


def load():
    spec = importlib.util.spec_from_file_location("xbot_showcase", os.path.join(HERE, "__init__.py"))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class Ctx:
    def __init__(self):
        self.tools = {}

    def register_tool(self, name, schema=None, **kw):
        self.tools[name] = kw.get("handler")

    def register_hook(self, *a, **k):
        pass


def section(title):
    print("\n=== %s ===" % title)


def main():
    with tempfile.TemporaryDirectory(prefix="xbot-showcase-") as tmp_dir:
        os.environ["HERMES_HOME"] = tmp_dir
        os.environ["XBOT_STATE_DIR"] = os.path.join(tmp_dir, "xbot")
        os.environ["XBOT_DRY_RUN"] = "1"
        os.environ["XBOT_ALLOWLIST"] = "42"
        os.environ.setdefault("XBOT_WEBHOOK_SECRET", "test_secret_not_real")
        os.environ["XBOT_LIKE_MODE"] = "off"
        os.environ["XBOT_APPROVAL_MODE"] = "off"

        plugin = load()
        ctx = Ctx()
        plugin.register(ctx)

        section("registered tools")
        for name in sorted(ctx.tools):
            print("  -", name)

        section("xbot_doctor")
        print(ctx.tools["xbot_doctor"](tool_input={}, context=None))

        section("xbot_whoami (no real credentials -> fail closed)")
        print(ctx.tools["xbot_whoami"](tool_input={}, context=None))

        section("xbot_mentions (no real credentials -> fail closed)")
        print(ctx.tools["xbot_mentions"](tool_input={"limit": 5}, context=None))

        section("xbot_watch_once (no credentials -> report)")
        print(ctx.tools["xbot_watch_once"](tool_input={}, context=None))

        section("xbot_post_original (dry-run preview)")
        print(
            ctx.tools["xbot_post_original"](
                tool_input={"text": "hello from the bot"}, context=None
            )
        )

        section("xbot_process_event (allowlisted mention -> actionable)")
        mention = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-1",
                "filter": {"user_id": "1"},
                "payload": {
                    "id": "111",
                    "author_id": "42",
                    "text": "@yourbot what do you think?",
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        print(ctx.tools["xbot_process_event"](tool_input={"event": json.dumps(mention)}, context=None))

        section("xbot_process_event (plain post -> not actionable)")
        plain = json.loads(json.dumps(mention))
        plain["data"]["event_type"] = "post.create"
        print(ctx.tools["xbot_process_event"](tool_input={"event": json.dumps(plain)}, context=None))

        section("xbot_like (default off -> fail closed, no network)")
        print(ctx.tools["xbot_like"](tool_input={"tweet_id": "123"}, context=None))

        section("xbot_reply (default off -> fail closed, no network)")
        print(ctx.tools["xbot_reply"](tool_input={"tweet_id": "123"}, context=None))


if __name__ == "__main__":
    main()
