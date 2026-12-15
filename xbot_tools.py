"""xbot client tools: diagnostics, read-only checks, and the manual dry-run cycle.

These tools are registered in every Hermes process (CLI, TUI, gateway). The live
mention trigger and the only automatic write path live in adapter.py, not here.
"""
from __future__ import annotations

import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_events
import xbot_oauth2
import xbot_original
import xbot_webhook
import xbot_worker
import xbot_xapi


def _env_bool(name, default=False):
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def _tool_doctor(tool_input=None, context=None, **_kwargs):
    allow = [h for h in os.environ.get("XBOT_ALLOWLIST", "").split(",") if h.strip()]
    trigger_mode = (os.environ.get("XBOT_TRIGGER_MODE", "poll") or "poll").strip().lower()
    if trigger_mode not in ("poll", "stream"):
        trigger_mode = "poll"
    try:
        import xbot_approvals
        approval_cfg = xbot_approvals.load_config()
        approval_info = {
            "mode": approval_cfg.get("mode"),
            "enabled": approval_cfg.get("enabled"),
            "valid": approval_cfg.get("valid"),
            "targets": list(approval_cfg.get("targets") or ()),
            "identities_configured": sorted(
                (approval_cfg.get("identities") or {}).keys()
            ),
            "ttl_seconds": approval_cfg.get("ttl"),
            "errors": list(approval_cfg.get("errors") or ()),
        }
        if approval_cfg.get("enabled"):
            broker = xbot_approvals.ApprovalBroker(config=approval_cfg)
            approval_info["pending"] = len(broker.list_pending())
            approval_info["approved"] = len(broker.list_approved())
    except Exception:
        approval_info = {"enabled": False, "errors": ["load_failed"]}
    info = {
        "credentials_present": xbot_xapi.credentials_present(),
        "dry_run": _env_bool("XBOT_DRY_RUN", True),
        "allowlist": allow,
        "trigger_mode": trigger_mode,
        "stream_reconcile_interval": os.environ.get("XBOT_STREAM_RECONCILE_INTERVAL", "300"),
        "max_replies_per_run": os.environ.get("XBOT_MAX_REPLIES_PER_RUN", "3"),
        "max_daily_replies": os.environ.get("XBOT_MAX_DAILY_REPLIES", "20"),
        "max_replies_per_user_day": os.environ.get("XBOT_MAX_REPLIES_PER_USER_DAY", "1"),
        "allow_originals": _env_bool("XBOT_ALLOW_ORIGINALS", False),
        "max_originals_daily": os.environ.get("XBOT_MAX_ORIGINALS_DAILY", "20"),
        "min_original_interval": os.environ.get("XBOT_MIN_ORIGINAL_INTERVAL", "3600"),
        "api_base": xbot_xapi.API_BASE,
        "auth_mode": xbot_xapi.auth_mode(),
        "oauth2_token_present": xbot_oauth2.has_user_token(),
        "app_bearer_present": bool(os.environ.get("XBOT_APP_BEARER_TOKEN")),
        "webhook_signing_secret_present": bool(
            os.environ.get("XBOT_WEBHOOK_SECRET") or os.environ.get("XBOT_CONSUMER_SECRET")
        ),
        "llm_configured": bool(
            os.environ.get("XBOT_LLM_BASE_URL") and os.environ.get("XBOT_LLM_MODEL")
        ),
        "unit_costs_usd": xbot_xapi.COSTS,
        "approval": approval_info,
        "note": "Writes are disabled unless XBOT_DRY_RUN=0. Auto-replies only go to allowlisted accounts; non-allowlisted mentions need opt-in operator approval.",
    }
    return json.dumps(info, indent=2)


def _tool_whoami(tool_input=None, context=None, **_kwargs):
    try:
        return json.dumps(xbot_xapi.whoami(), indent=2)
    except xbot_xapi.XApiError as exc:
        return f"error: {exc}\n{getattr(exc, 'body', '') or ''}"


def _tool_mentions(tool_input=None, context=None, **_kwargs):
    ti = tool_input or {}
    limit = ti.get("limit", 5)
    since_id = ti.get("since_id")
    try:
        user_id = os.environ.get("XBOT_USER_ID", "").strip()
        if not user_id:
            user_id = str(xbot_xapi.whoami()["data"]["id"])
        data = xbot_xapi.get_mentions(user_id, since_id=since_id, max_results=limit)
        count = len(data.get("data") or [])
        data["_est_read_cost_usd"] = xbot_xapi.estimate_cost(reads=count)
        return json.dumps(data, indent=2)
    except xbot_xapi.XApiError as exc:
        return f"error: {exc}\n{getattr(exc, 'body', '') or ''}"


def _tool_watch_once(tool_input=None, context=None, **_kwargs):
    try:
        return json.dumps(xbot_worker.run_once(), indent=2)
    except xbot_xapi.XApiError as exc:
        return f"error: {exc}\n{getattr(exc, 'body', '') or ''}"


def _tool_post_original(tool_input=None, context=None, **_kwargs):
    """Publish one original top-level post (dry run returns a preview)."""
    ti = tool_input or {}
    text = ti.get("text")
    if not isinstance(text, str):
        return "error: text is required"
    try:
        result = xbot_original.post_original(text)
    except xbot_xapi.XApiError as exc:
        return f"error: {exc}"
    return json.dumps(result, indent=2)


def _tool_process_event(tool_input=None, context=None, **_kwargs):
    """Dry-run the decision for a raw X Activity API event (showcase/debug)."""
    ti = tool_input or {}
    raw = ti.get("event")
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError as exc:
            return f"error: event is not valid JSON: {exc}"
    if not isinstance(raw, dict):
        return "error: pass an `event` object or JSON string"
    cfg = xbot_worker.load_config()
    norm = xbot_events.normalize_event(raw)
    ok, reason = xbot_events.is_actionable(norm, cfg)
    out = {
        "normalized": {k: v for k, v in norm.items() if k != "raw"},
        "actionable": ok,
        "reason": reason,
        "approval_candidate": xbot_events.is_approval_candidate(norm, cfg),
    }
    if ok:
        try:
            draft = xbot_worker.generate_reply(norm["text"], norm["author_username"])
        except RuntimeError as exc:
            draft = None
            out["error"] = str(exc)
        if draft:
            out["draft"] = xbot_worker.sanitize(draft, cfg["allow_urls"])
    return json.dumps(out, indent=2)


def _tool_webhook_crc(tool_input=None, context=None, **_kwargs):
    """Compute the CRC response token for a crc_token (for testing the webhook)."""
    ti = tool_input or {}
    token = (ti.get("crc_token") or "").strip()
    if not token:
        return "error: crc_token is required"
    secret = os.environ.get("XBOT_WEBHOOK_SECRET") or os.environ.get("XBOT_CONSUMER_SECRET", "")
    if not secret:
        return "error: set XBOT_WEBHOOK_SECRET or XBOT_CONSUMER_SECRET"
    try:
        response = xbot_webhook.crc_response(token, secret)
    except ValueError as exc:
        return f"error: {exc}"
    return json.dumps({"response_token": response}, indent=2)


def register_tools(ctx):
    """Register xbot client tools with Hermes."""
    ctx.register_tool(
        name="xbot_doctor",
        toolset="xbot",
        schema={
            "name": "xbot_doctor",
            "description": "Show xbot configuration: credentials present, dry-run state, allowlist, limits, and unit costs. No network calls.",
            "parameters": {"type": "object", "properties": {}},
        },
        handler=_tool_doctor,
        description="xbot configuration and safety status",
    )
    ctx.register_tool(
        name="xbot_whoami",
        toolset="xbot",
        schema={
            "name": "xbot_whoami",
            "description": "Verify the configured bot credentials by calling GET /2/users/me. Returns the authenticated account.",
            "parameters": {"type": "object", "properties": {}},
        },
        handler=_tool_whoami,
        description="Verify bot credentials",
    )
    ctx.register_tool(
        name="xbot_mentions",
        toolset="xbot",
        schema={
            "name": "xbot_mentions",
            "description": "Read recent mentions of the bot account. Each returned post costs about 0.5 cents.",
            "parameters": {
                "type": "object",
                "properties": {
                    "limit": {
                        "type": "integer",
                        "description": "How many mentions to fetch (5 to 100). Default 5.",
                    },
                    "since_id": {
                        "type": "string",
                        "description": "Only return mentions newer than this tweet id.",
                    },
                },
            },
        },
        handler=_tool_mentions,
        description="Read recent mentions",
    )
    ctx.register_tool(
        name="xbot_watch_once",
        toolset="xbot",
        schema={
            "name": "xbot_watch_once",
            "description": "Run one poll-and-reply cycle: fetch mentions, apply the allowlist, operator-thread, dedupe and cap gates, draft replies with parent context and images, and post (or preview in dry-run). Returns a report with estimated cost.",
            "parameters": {"type": "object", "properties": {}},
        },
        handler=_tool_watch_once,
        description="Run one mention-and-reply cycle",
    )
    ctx.register_tool(
        name="xbot_post_original",
        toolset="xbot_poster",
        schema={
            "name": "xbot_post_original",
            "description": "Publish ONE original top-level post as the X bot account: no reply field, no URLs, no @mentions, max 280 chars, no repeat of recent posts. Enforces dry run, XBOT_ALLOW_ORIGINALS, minimum interval and daily cap. Returns a dry-run preview or the posted tweet id.",
            "parameters": {
                "type": "object",
                "properties": {
                    "text": {
                        "type": "string",
                        "description": "The original post text (max 280 chars, no URLs or @mentions).",
                    }
                },
                "required": ["text"],
            },
        },
        handler=_tool_post_original,
        description="Publish an original X post (dry-run by default)",
    )
    ctx.register_tool(
        name="xbot_process_event",
        toolset="xbot",
        schema={
            "name": "xbot_process_event",
            "description": "Normalize a raw X Activity API event and dry-run the decision: is it actionable, and what reply would be drafted. No network post.",
            "parameters": {
                "type": "object",
                "properties": {
                    "event": {
                        "type": "string",
                        "description": "Raw XAA event JSON (the documented envelope: data.event_type, data.payload, optional data.includes.users).",
                    }
                },
                "required": ["event"],
            },
        },
        handler=_tool_process_event,
        description="Dry-run an Activity API event",
    )
    ctx.register_tool(
        name="xbot_webhook_crc",
        toolset="xbot",
        schema={
            "name": "xbot_webhook_crc",
            "description": "Compute the CRC response token for a webhook crc_token using the configured secret, so you can verify the webhook handshake locally.",
            "parameters": {
                "type": "object",
                "properties": {
                    "crc_token": {
                        "type": "string",
                        "description": "The crc_token query parameter from the CRC GET request.",
                    }
                },
                "required": ["crc_token"],
            },
        },
        handler=_tool_webhook_crc,
        description="Compute a webhook CRC response token",
    )

    register_skill = getattr(ctx, "register_skill", None)
    skill_path = os.path.join(_HERE, "skills", "operate", "SKILL.md")
    if register_skill and os.path.exists(skill_path):
        register_skill(
            "operate",
            skill_path,
            "Set up, run, and debug xbot safely: the X platform adapter, dry-run checks, "
            "Activity subscriptions, triggers, and troubleshooting.",
            {"name": "operate"},
        )
