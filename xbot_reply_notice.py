"""Best-effort, informational operator notices for confirmed mention replies."""
from __future__ import annotations

import hashlib
import logging

import xbot_approval
import xbot_settings
import xbot_store

log = logging.getLogger(__name__)


def target(cfg):
    targets = xbot_settings.approval_delivery_targets(cfg)
    return targets[-1] if targets else ("", "")


def _opaque_ref(value):
    if not isinstance(value, str) or not 0 < len(value) <= 512 or not value.strip():
        return ""
    # Session keys may encode private routing data; request IDs are approval tokens.
    return "ref-" + hashlib.sha256(value.encode("utf-8", errors="replace")).hexdigest()[:16]


def confirmed_reply_id(response):
    if not isinstance(response, dict) or response.get("errors"):
        return ""
    data = response.get("data")
    if isinstance(data, dict) and "id" not in data and not data.get("errors"):
        data = data.get("data")
    reply_id = data.get("id") if isinstance(data, dict) and not data.get("errors") else None
    if type(reply_id) is int and 0 < reply_id < 10**19:
        reply_id = str(reply_id)
    return reply_id if xbot_store.reply_notice_id(reply_id) else ""


def enqueue(store, recorded, tweet_id, reply_id, *, settings, request_id="", metadata=None):
    try:
        if not recorded or not recorded.get("ok") or xbot_settings.reply_outcome_notice_mode(settings) != "on":
            return None
        if not xbot_store.reply_notice_id(tweet_id) or not xbot_store.reply_notice_id(reply_id):
            return None
        config = xbot_settings.PluginConfig(settings=settings, profile_home=store.profile_home)
        platform, _ = target(config.approval_cfg())
        md = metadata if isinstance(metadata, dict) else {}
        refs = tuple(_opaque_ref(ref) for ref in (request_id, md.get("turn_id"), md.get("session_key")))
        return store.enqueue_reply_notice(tweet_id, reply_id, platform, refs=refs)
    except Exception:
        log.warning("xbot reply outcome notice enqueue failed: reason=store_or_config_error")
        return None


def render(payload):
    source = payload.get("source_tweet_id")
    reply = payload.get("reply_id")
    if payload.get("outcome") != "posted" or not (
        xbot_store.reply_notice_id(source) and xbot_store.reply_notice_id(reply)
    ):
        return ""
    stamp = xbot_approval._utc(payload.get("created_at"))
    if stamp == "unknown":
        return ""
    lines = [
        "X reply outcome: posted",
        f"Source tweet: {source} (https://x.com/i/status/{source})",
        f"Posted reply: {reply} (https://x.com/i/status/{reply})",
        f"Recorded at (UTC): {stamp}",
    ]
    for label, key in (("Request", "request_ref"), ("Turn", "turn_ref"), ("Session", "session_ref")):
        ref = xbot_store.reply_notice_ref(payload.get(key))
        if ref:
            lines.append(f"{label} correlation: {ref}")
    return "\n".join(lines)


def doctor_summary(config, tool_input):
    mode = xbot_settings.reply_outcome_notice_mode(config.settings)
    platform, _ = target(config.approval_cfg())
    reply_id = tool_input.get("reply_id") if isinstance(tool_input, dict) else None
    summary = {"mode": mode, "target": platform or "none"}
    lookup = reply_id if mode == "on" and xbot_store.reply_notice_id(reply_id) else ""
    try:
        summary.update(xbot_store.reply_notice_status(config.state_dir, lookup))
    except Exception:
        summary["counts"] = None
        summary["reason"] = "store_unavailable"
        if lookup:
            summary["lookup"] = {"status": "unavailable"}
    if reply_id is not None:
        if mode == "off":
            summary["lookup"] = {"status": "disabled"}
        elif not xbot_store.reply_notice_id(reply_id):
            summary["lookup"] = {"status": "invalid_reply_id"}
    return summary
