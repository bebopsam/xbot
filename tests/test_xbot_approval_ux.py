"""Focused offline tests for approval inbox UX issues #97-#100.

Covers pre_gateway_dispatch suppression, explicit command acknowledgements
and digest refresh, Matrix HTML preservation on m.replace edits, and compact
new-request push notifications with dedupe and binding preservation.
"""
from __future__ import annotations

import asyncio
import os
import types
import unittest
from unittest.mock import patch

import xbot_approval_gateway

from tests.test_xbot_approval_inbox import (
    InboxTestBase,
    MATRIX_OP,
    MATRIX_ROOM,
    SECRET,
    TELEGRAM_CHAT,
    TELEGRAM_OP,
    _matrix_visible_sends,
)


def _hook_event(
    text,
    *,
    platform="matrix",
    chat_id=MATRIX_ROOM,
    user_id=MATRIX_OP,
    reply_to="",
    thread=False,
    mentions=False,
    relates=None,
):
    content = {"body": text}
    if relates is None and reply_to:
        if thread:
            content["m.relates_to"] = {
                "rel_type": "m.thread",
                "event_id": "$thread-root",
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": reply_to},
            }
        else:
            content["m.relates_to"] = {"m.in_reply_to": {"event_id": reply_to}}
    elif relates is not None:
        content["m.relates_to"] = relates
    if mentions:
        content["m.mentions"] = {"user_ids": ["@testbot:s"]}
    source = types.SimpleNamespace(
        platform=platform, chat_id=chat_id, user_id=user_id
    )
    return types.SimpleNamespace(
        text=text,
        source=source,
        raw_message=content,
        message_id="$hook-msg",
        reply_to_message_id=reply_to,
    )


def _matrix_event(
    text,
    *,
    room=MATRIX_ROOM,
    sender=MATRIX_OP,
    reply_to="",
    thread=False,
    mentions=True,
    event_id="$cmd",
):
    content = {"body": text}
    if reply_to:
        if thread:
            content["m.relates_to"] = {
                "rel_type": "m.thread",
                "event_id": "$thread-root",
                "is_falling_back": True,
                "m.in_reply_to": {"event_id": reply_to},
            }
        else:
            content["m.relates_to"] = {"m.in_reply_to": {"event_id": reply_to}}
    if mentions:
        content["m.mentions"] = {"user_ids": ["@testbot:s"]}
    return types.SimpleNamespace(
        room_id=room,
        sender=sender,
        event_id=event_id,
        content=content,
    )


def _replace_events(client):
    out = []
    for _room, _event_type, content in client.events:
        relates = content.get("m.relates_to") if isinstance(content, dict) else None
        if isinstance(relates, dict) and relates.get("rel_type") == "m.replace":
            out.append(content)
    return out


class ApprovalDispatchHookTest(InboxTestBase):
    def _hook(self, event):
        return xbot_approval_gateway.pre_gateway_dispatch(
            event, settings={}, profile_home=self.profile_home
        )

    def test_direct_and_thread_reply_shapes_with_mentions_skip(self):
        for thread in (False, True):
            with self.subTest(thread=thread):
                event = _hook_event(
                    "xbot approve r_bound",
                    reply_to="$digest",
                    thread=thread,
                    mentions=True,
                )
                self.assertEqual(
                    self._hook(event),
                    {"action": "skip", "reason": "xbot approval command"},
                )
        for command in (
            "xbot list",
            "xbot show r_bound",
            "xbot deny r_bound",
            "xbot help",
            "XBOT APPROVE r_bound",
        ):
            with self.subTest(command=command):
                event = _hook_event(
                    command,
                    reply_to="$digest",
                    thread=True,
                    mentions=True,
                )
                self.assertEqual(
                    self._hook(event),
                    {"action": "skip", "reason": "xbot approval command"},
                )
        # Unbound command in the exact approval room is also suppressed.
        self.assertEqual(
            self._hook(_hook_event("xbot approve r_bound")),
            {"action": "skip", "reason": "xbot approval command"},
        )
        self.assertEqual(
            self._hook(
                _hook_event(
                    "xbot deny r_bound",
                    platform="telegram",
                    chat_id=TELEGRAM_CHAT,
                    user_id=TELEGRAM_OP,
                )
            ),
            {"action": "skip", "reason": "xbot approval command"},
        )

    def test_non_command_chat_and_other_rooms_still_dispatch(self):
        cases = [
            _hook_event("/stop"),
            _hook_event("hello there"),
            _hook_event("xbot is a cool bot"),
            _hook_event("please xbot approve r_bound"),
            _hook_event("xbot approve r_bound", chat_id="!other:s"),
            _hook_event(
                "xbot approve r_bound",
                platform="telegram",
                chat_id="999",
                user_id=TELEGRAM_OP,
            ),
            _hook_event("xbot approve r_bound", platform="discord"),
        ]
        for index, event in enumerate(cases):
            with self.subTest(index=index, text=event.text):
                self.assertIsNone(self._hook(event))
        with patch.dict(os.environ, {"XBOT_APPROVAL_MATRIX_ROOM_ID": ""}):
            self.assertIsNone(self._hook(_hook_event("xbot approve r_bound")))

    def test_hook_fails_open_on_malformed_event_and_errors(self):
        class BadEvent:
            @property
            def text(self):
                raise RuntimeError("boom")

        self.assertIsNone(self._hook(BadEvent()))
        self.assertIsNone(self._hook(None))
        self.assertIsNone(
            self._hook(
                types.SimpleNamespace(
                    text="xbot approve r_bound", source=None
                )
            )
        )


class InboxCommandAcknowledgementTest(InboxTestBase):
    def test_matrix_commands_get_ack_and_refresh_active_digest(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_NOTIFY_MODE": "digest"}):
            first = self.make_reply(tweet_id="2201", text="first pending")
            second = self.make_reply(tweet_id="2202", text="second pending")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            mid = str(active["message_id"])
            initial_replaces = len(_replace_events(matrix_client))
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        f"xbot approve {first}",
                        reply_to=mid,
                        mentions=True,
                    )
                )
            )
            self.assertEqual(self.broker.get_request(first)["status"], "approved")
            self.assertTrue(
                any(
                    first in entry[1] and "Approved" in entry[1]
                    for entry in matrix_adapter.sent
                ),
                matrix_adapter.sent,
            )
            replaces = _replace_events(matrix_client)
            self.assertEqual(len(replaces), initial_replaces + 1)
            edit = replaces[-1]
            self.assertIn(second, edit["m.new_content"]["body"])
            self.assertNotIn(first, edit["m.new_content"]["body"])
            self.assertIn(second, edit["body"])
            self.assertNotIn(first, edit["body"])
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        f"xbot deny {second}",
                        reply_to=mid,
                        thread=True,
                        mentions=True,
                    )
                )
            )
            self.assertEqual(self.broker.get_request(second)["status"], "denied")
            self.assertTrue(
                any(
                    second in entry[1] and "Denied" in entry[1]
                    for entry in matrix_adapter.sent
                ),
                matrix_adapter.sent,
            )
            final_edit = _replace_events(matrix_client)[-1]
            self.assertIn("0 pending", final_edit["m.new_content"]["body"])
            self.assertNotIn(first, final_edit["m.new_content"]["body"])
            self.assertNotIn(second, final_edit["m.new_content"]["body"])
            active_after = self.active_inbox_message("matrix")
            self.assertEqual(str(active_after["message_id"]), mid)
            self.assertEqual(active_after["status"], "active")
            for rid, action in ((first, "approve"), (second, "deny")):
                rows = self.db_rows(
                    "SELECT action FROM approval_audit WHERE request_id=?"
                    " AND action LIKE 'decided_%'",
                    (rid,),
                )
                self.assertEqual([row["action"] for row in rows], [f"decided_{action}"])

    def test_rapid_back_to_back_commands_each_ack_and_map_exactly(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2210", text="rapid one")
            second = self.make_reply(tweet_id="2211", text="rapid two")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            sent_before = len(matrix_adapter.sent)

            async def scenario():
                await asyncio.gather(
                    runtime._handle_matrix_message(
                        _matrix_event(
                            f"xbot approve {first}",
                            reply_to=mid,
                            event_id="$cmd-a",
                        )
                    ),
                    runtime._handle_matrix_message(
                        _matrix_event(
                            f"xbot deny {second}",
                            reply_to=mid,
                            event_id="$cmd-b",
                        )
                    ),
                )

            asyncio.run(scenario())
            self.assertEqual(self.broker.get_request(first)["status"], "approved")
            self.assertEqual(self.broker.get_request(second)["status"], "denied")
            acks = [entry[1] for entry in matrix_adapter.sent[sent_before:]]
            self.assertTrue(any(first in text and "Approved" in text for text in acks), acks)
            self.assertTrue(any(second in text and "Denied" in text for text in acks), acks)
            self.assertEqual(len(acks), 2, acks)
            for rid, action in ((first, "approve"), (second, "deny")):
                rows = self.db_rows(
                    "SELECT action FROM approval_audit WHERE request_id=?"
                    " AND action LIKE 'decided_%'",
                    (rid,),
                )
                self.assertEqual([row["action"] for row in rows], [f"decided_{action}"])

    def test_rejections_disabled_terminal_and_expired_return_text(self):
        with patch.dict(os.environ, {"XBOT_APPROVAL_NOTIFY_MODE": "digest"}):
            first = self.make_reply(tweet_id="2220", text="ack target")
            second = self.make_reply(
                tweet_id="2221",
                text="expires soon",
                expires_at=self.clock + 10,
            )
            runtime, _bot, _tg, _matrix, _client = self.make_runtime()
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            # Created after the digest delivery: pending_delivery, not bound.
            third = self.make_reply(tweet_id="2222", text="not on digest")
            rejected_cases = [
                (dict(text="xbot"), "missing"),
                (dict(text="xbot frobnicate"), "unknown"),
                (dict(text=f"xbot approve {first}", user_id="@other:s"), "identity"),
                (dict(text=f"xbot approve {first}", reply_to_message_id=""), "binding"),
                (dict(text=f"xbot approve {first}", reply_to_message_id="999999"), "binding"),
                (dict(text=f"xbot approve {third}", reply_to_message_id=mid), "bound"),
            ]
            for overrides, needle in rejected_cases:
                args = dict(
                    platform="matrix",
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                )
                args.update(overrides)
                result = self.run_command(runtime, **args)
                self.assertFalse(result.get("ok"), (overrides, result))
                text = str(result.get("text") or "")
                self.assertTrue(text, (overrides, result))
                self.assertIn(needle, text.lower())
                self.assertLessEqual(len(text), 3500)
                self.assertNotIn(SECRET, text)
            with patch.dict(os.environ, {"XBOT_APPROVAL_COMMANDS": "off"}):
                disabled = self.run_command(
                    runtime,
                    platform="matrix",
                    text=f"xbot approve {first}",
                    reply_to_message_id=mid,
                )
            self.assertFalse(disabled.get("ok"))
            self.assertIn("disabled", str(disabled.get("text") or "").lower())
            self.assertEqual(self.broker.get_request(first)["status"], "pending")

            approved = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {first}",
                reply_to_message_id=mid,
            )
            self.assertTrue(approved.get("ok"), approved)
            approved_text = str(approved.get("text") or "")
            self.assertIn("approved", approved_text.lower())
            self.assertIn(first, approved_text)
            replay = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {first}",
                reply_to_message_id=mid,
            )
            self.assertTrue(replay.get("ok"), replay)
            self.assertEqual(replay.get("outcome"), "already_decided")
            self.assertIn("already", str(replay.get("text") or "").lower())
            conflict = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot deny {first}",
                reply_to_message_id=mid,
            )
            self.assertFalse(conflict.get("ok"), conflict)
            self.assertEqual(conflict.get("outcome"), "conflict")
            self.assertIn("already", str(conflict.get("text") or "").lower())
            self.assertIn("no change", str(conflict.get("text") or "").lower())
            self.clock += 11
            expired = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {second}",
                reply_to_message_id=mid,
            )
            self.assertFalse(expired.get("ok"), expired)
            self.assertEqual(expired.get("outcome"), "expired")
            self.assertIn("expired", str(expired.get("text") or "").lower())
            terminal = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {second}",
                reply_to_message_id=mid,
            )
            self.assertFalse(terminal.get("ok"), terminal)
            self.assertEqual(terminal.get("outcome"), "terminal")
            self.assertIn("terminal", str(terminal.get("text") or "").lower())
            self.assertEqual(self.broker.get_request(second)["status"], "expired")

    def test_matrix_handler_sends_rejection_and_respects_room_scope(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            first = self.make_reply(tweet_id="2230", text="scope target")
            runtime, _bot, _tg, matrix_adapter, _client = self.make_runtime()
            self.run_once(runtime)
            mid = str(self.active_inbox_message("matrix")["message_id"])
            sent_before = len(matrix_adapter.sent)
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(
                        f"xbot approve {first}",
                        room="!other:s",
                        reply_to=mid,
                    )
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_before)
            self.assertEqual(self.broker.get_request(first)["status"], "pending")
            asyncio.run(
                runtime._handle_matrix_message(
                    _matrix_event(f"xbot approve {first}", reply_to=mid)
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_before + 1)
            self.assertIn(first, matrix_adapter.sent[-1][1])
            self.assertIn("approved", matrix_adapter.sent[-1][1].lower())
            self.assertEqual(self.broker.get_request(first)["status"], "approved")


class MatrixDigestHtmlAndNotificationTest(InboxTestBase):
    def test_edit_preserves_formatted_html_in_top_level_and_new_content(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            self.make_reply(
                tweet_id="2301",
                text="first <script>alert(1)</script> Authorization: Bearer "
                + SECRET,
            )
            self.make_reply(
                tweet_id="2302",
                text="second **not-markdown** `inline`",
            )
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            third = self.make_reply(
                tweet_id="2303", text="third **inside fence**"
            )
            self.run_once(runtime)
            replaces = _replace_events(matrix_client)
            self.assertTrue(replaces, matrix_client.events)
            edit = replaces[-1]
            for payload in (edit, edit["m.new_content"]):
                self.assertEqual(payload["format"], "org.matrix.custom.html")
                self.assertIsInstance(payload.get("formatted_body"), str)
                self.assertTrue(payload["formatted_body"])
                self.assertIsInstance(payload.get("body"), str)
                self.assertIn(third, payload["body"])
                self.assertNotIn(SECRET, payload["body"])
                self.assertNotIn("<script>", payload["formatted_body"])
                self.assertIn("&lt;script&gt;", payload["formatted_body"])
                self.assertNotIn(SECRET, payload["formatted_body"])
            html = edit["formatted_body"]
            for tag in (
                "<h1",
                "<h2",
                "<strong>",
                "<ul>",
                "<li>",
                "<hr>",
                "<pre><code",
                "<code>",
            ):
                self.assertIn(tag, html)
            self.assertNotIn("<strong>not-markdown</strong>", html)
            self.assertNotIn("<strong>inside fence</strong>", html)
            self.assertEqual(edit["body"], edit["m.new_content"]["body"])
            self.assertEqual(
                html, edit["m.new_content"]["formatted_body"]
            )

    def test_build_matrix_text_content_uses_adapter_and_escapes_fallback(self):
        markdown = (
            "# Head\n\n"
            "> quoted <x>\n\n"
            "- **bold** and `code`\n\n"
            "```text\n<script>alert(1)</script>\n```"
        )
        content = xbot_approval_gateway.build_matrix_text_content(markdown)
        self.assertEqual(content["format"], "org.matrix.custom.html")
        html = content["formatted_body"]
        self.assertIn("<h1>Head</h1>", html)
        self.assertIn("<blockquote>quoted &lt;x&gt;</blockquote>", html)
        self.assertIn("<strong>bold</strong>", html)
        self.assertIn("<code>code</code>", html)
        self.assertIn(
            '<pre><code class="language-text">&lt;script&gt;alert(1)&lt;/script&gt;</code></pre>',
            html,
        )
        self.assertNotIn("<script>", html)

        class Adapter:
            def _markdown_to_html(self, text):
                return f"<p>converted {len(text)}</p>"

        adapted = xbot_approval_gateway.build_matrix_text_content(
            "raw", adapter=Adapter()
        )
        self.assertEqual(adapted["body"], "raw")
        self.assertEqual(adapted["format"], "org.matrix.custom.html")
        self.assertTrue(adapted["formatted_body"].startswith("<p>converted"))

    def test_new_request_notification_one_per_request_bound_and_deduped(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_APPROVAL_NOTIFY_MODE": "digest",
                "XBOT_APPROVAL_TELEGRAM_CHAT_ID": "",
            },
        ):
            self.make_reply(tweet_id="2310", text="initial one")
            self.make_reply(tweet_id="2311", text="initial two")
            runtime, _bot, _tg, matrix_adapter, matrix_client = (
                self.make_runtime()
            )
            self.run_once(runtime)
            active = self.active_inbox_message("matrix")
            mid = str(active["message_id"])
            self.assertEqual(len(matrix_adapter.sent), 1)
            self.assertEqual(_matrix_visible_sends(matrix_adapter, matrix_client), 1)
            old_replaces = len(_replace_events(matrix_client))
            third = self.make_reply(
                tweet_id="2312",
                text="third pending Authorization: Bearer " + SECRET,
            )
            fourth = self.make_reply(tweet_id="2313", text="fourth pending")
            self.run_once(runtime)
            self.assertEqual(len(_replace_events(matrix_client)), old_replaces + 1)
            self.assertEqual(len(matrix_adapter.sent), 3, matrix_adapter.sent)
            notifications = [entry[1] for entry in matrix_adapter.sent[1:]]
            self.assertTrue(any(third in text for text in notifications), notifications)
            self.assertTrue(any(fourth in text for text in notifications), notifications)
            for text in notifications:
                self.assertIn("new xbot approval request", text.lower())
                self.assertIn("reply", text.lower())
                self.assertIn("approve", text.lower())
                self.assertIn("deny", text.lower())
                self.assertIn("active digest", text.lower())
                self.assertNotIn(SECRET, text)
                self.assertNotIn(MATRIX_ROOM, text)
                self.assertLessEqual(len(text), 600)
            active_after = self.active_inbox_message("matrix")
            self.assertEqual(str(active_after["message_id"]), mid)
            self.assertEqual(active_after["status"], "active")
            # Digest remains canonical and bound; compact notifications are not.
            self.assertFalse(
                self.broker.resolve_command_binding(
                    "matrix", MATRIX_ROOM, "$evt2"
                )["ok"]
            )
            approved = self.run_command(
                runtime,
                platform="matrix",
                text=f"xbot approve {third}",
                reply_to_message_id=mid,
            )
            self.assertTrue(approved.get("ok"), approved)
            self.assertEqual(self.broker.get_request(third)["status"], "approved")
            self.assertEqual(
                self.broker.get_request(fourth)["status"], "pending"
            )
            sent_count = len(matrix_adapter.sent)
            self.assertTrue(
                self.broker.inbox_notification_sent(
                    "matrix", MATRIX_ROOM, third
                )
            )
            asyncio.run(
                runtime._notify_matrix_new_request(
                    MATRIX_ROOM,
                    {"request_id": third, "kind": "reply"},
                    self.clock + 10,
                )
            )
            self.assertEqual(len(matrix_adapter.sent), sent_count)
            self.run_once(runtime)
            self.assertEqual(len(matrix_adapter.sent), sent_count)


if __name__ == "__main__":
    unittest.main()
