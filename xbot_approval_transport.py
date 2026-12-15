"""xbot_approval_transport: gateway-facing approval prompts and decisions.

This module never creates a Matrix or Telegram client. It reuses the live
adapters owned by the running Hermes gateway:

- Matrix: text prompt to the configured operator room; decisions arrive as
  ``approve <id>`` / ``deny <id>`` in that room, intercepted by the
  ``pre_gateway_dispatch`` plugin hook before the message can become an agent
  turn.
- Telegram: prompt with inline Approve/Deny buttons when PTB is available, plus
  the same text command fallback. Button callbacks are registered through the
  platform's public plugin-handler factory, pattern-scoped to ``xba:`` so core
  button flows are untouched.
- CLI: has no push transport; the shared broker state is read by
  ``xbot_approval.py``.

Fail closed everywhere: unauthorized/forged/stale/malformed inputs never change
broker state; delivery errors are reported to the coordinator, which records a
terminal delivery failure. No prompt or decision is ever posted on X.
"""
from __future__ import annotations

import asyncio
import inspect
import logging
import os
import weakref
from typing import Any, Optional

import xbot_approvals

log = logging.getLogger("plugins.platforms.xbot.approvals")

_ADAPTERS: dict[tuple[str, str], weakref.ReferenceType] = {}


def parse_decision_command(text: Any) -> Optional[tuple[str, str]]:
    """Parse an exact ``approve <id>`` / ``deny <id>`` operator message."""
    if not isinstance(text, str):
        return None
    stripped = text.strip()
    if not stripped or len(stripped) > 128 or "\n" in stripped or "\r" in stripped:
        return None
    match = xbot_approvals.DECISION_RE.fullmatch(stripped)
    if not match:
        return None
    action = match.group(1).lower()
    request_id = match.group(2)
    if not xbot_approvals.REQUEST_ID_RE.fullmatch(request_id):
        return None
    return action, request_id


def telegram_callback_data(action: str, request_id: str) -> str:
    """Encode a Telegram callback payload; Telegram caps callback_data at 64 bytes."""
    action_clean = str(action or "").strip().lower()
    if action_clean not in ("approve", "deny"):
        raise ValueError("invalid action")
    if not xbot_approvals.REQUEST_ID_RE.fullmatch(str(request_id or "")):
        raise ValueError("invalid request id")
    token = "a" if action_clean == "approve" else "d"
    data = f"{xbot_approvals.CALLBACK_PREFIX}{token}:{request_id}"
    if len(data.encode("utf-8")) > 64:
        raise ValueError("callback data exceeds Telegram's 64-byte limit")
    return data


def parse_telegram_callback_data(data: Any) -> Optional[tuple[str, str]]:
    if not isinstance(data, str) or not data.startswith(xbot_approvals.CALLBACK_PREFIX):
        return None
    if len(data.encode("utf-8")) > 64:
        return None
    tail = data[len(xbot_approvals.CALLBACK_PREFIX):]
    parts = tail.split(":", 1)
    if len(parts) != 2:
        return None
    token, request_id = parts
    if token not in ("a", "d"):
        return None
    if not xbot_approvals.REQUEST_ID_RE.fullmatch(request_id):
        return None
    return ("approve" if token == "a" else "deny"), request_id


def _platform_name(platform: Any) -> str:
    value = getattr(platform, "value", platform)
    return str(value or "").strip().lower()


def process_text_decision(
    text: Any,
    platform: Any,
    user_id: Any,
    chat_id: Any,
    broker: Optional[xbot_approvals.ApprovalBroker] = None,
    config: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Pure decision processing for text-channel commands (Matrix/Telegram)."""
    parsed = parse_decision_command(text)
    if parsed is None:
        return {"matched": False}
    cfg = config if config is not None else xbot_approvals.load_config()
    if not cfg.get("enabled") or not cfg.get("valid", False):
        return {"matched": False, "reason": "approval_disabled"}
    broker = broker or xbot_approvals.ApprovalBroker(config=cfg)
    platform_name = _platform_name(platform)
    chat = str(chat_id or "").strip()
    if not platform_name or not broker.is_operator_chat(platform_name, chat, cfg):
        return {"matched": False, "reason": "not_operator_chat"}
    action, request_id = parsed
    actor = {"platform": platform_name, "user_id": str(user_id or "").strip(), "chat_id": chat}
    result = broker.decide(request_id, action, actor, config=cfg)
    ack = xbot_approvals.format_decision_ack(action, result)
    return {
        "matched": True,
        "action": action,
        "request_id": request_id,
        "result": result,
        "ack": ack,
    }


def process_telegram_callback(
    data: Any,
    user_id: Any,
    chat_id: Any,
    broker: Optional[xbot_approvals.ApprovalBroker] = None,
    config: Optional[dict[str, Any]] = None,
) -> dict[str, Any]:
    """Pure processing for a Telegram inline-button callback (no PTB required)."""
    if not isinstance(data, str) or not data.startswith(xbot_approvals.CALLBACK_PREFIX):
        return {"matched": False}
    parsed = parse_telegram_callback_data(data)
    if parsed is None:
        return {
            "matched": True,
            "result": {"ok": False, "error": "malformed_callback"},
            "answer": "Xbot approval rejected: malformed callback.",
            "alert": True,
            "edit_text": None,
        }
    cfg = config if config is not None else xbot_approvals.load_config()
    if not cfg.get("enabled") or not cfg.get("valid", False):
        return {
            "matched": True,
            "result": {"ok": False, "error": "approval_disabled"},
            "answer": "Xbot approvals are disabled.",
            "alert": True,
            "edit_text": None,
        }
    broker = broker or xbot_approvals.ApprovalBroker(config=cfg)
    action, request_id = parsed
    actor = {
        "platform": "telegram",
        "user_id": str(user_id or "").strip(),
        "chat_id": str(chat_id or "").strip(),
    }
    result = broker.decide(request_id, action, actor, config=cfg)
    answer = xbot_approvals.format_decision_ack(action, result)
    if len(answer) > 190:
        answer = answer[:187] + "..."
    status = result.get("status")
    edit_text = None
    if result.get("error") not in ("unauthorized", "malformed_request_id"):
        if result.get("ok"):
            if status == "approved":
                edit_text = f"Xbot approval {request_id}: APPROVED (queued for gate re-check)."
            elif status == "denied":
                edit_text = f"Xbot approval {request_id}: DENIED."
            elif status in ("dispatched", "failed", "dispatching"):
                edit_text = f"Xbot approval {request_id}: already decided ({status})."
            else:
                edit_text = answer
        elif result.get("error") == "already_decided":
            edit_text = f"Xbot approval {request_id}: already decided ({status or 'terminal'})."
        elif result.get("error") in ("expired", "gate_rejected", "not_found", "not_ready"):
            edit_text = answer
    return {
        "matched": True,
        "result": result,
        "answer": answer,
        "alert": bool(result.get("error") == "unauthorized"),
        "edit_text": edit_text,
    }


def _profile_key() -> str:
    try:
        from hermes_constants import hermes_home_key
        from hermes_cli.config import get_hermes_home
        return str(hermes_home_key(get_hermes_home()))
    except Exception:
        return os.path.abspath(os.path.expanduser(
            os.environ.get("HERMES_HOME") or "~/.hermes"
        ))


def _remember_adapter(platform: str, adapter: Any) -> None:
    try:
        _ADAPTERS[(_profile_key(), platform)] = weakref.ref(adapter)
    except TypeError:
        pass


def _remembered_adapter(platform: str) -> Any:
    ref = _ADAPTERS.get((_profile_key(), platform))
    if ref is None:
        return None
    try:
        return ref()
    except Exception:
        return None


def resolve_live_adapter(platform: str, chat_id: str = "") -> Any:
    """Resolve the live adapter captured from the public plugin handler factory.

    Hermes invokes ``register_platform_handler`` factories with the live native
    client and adapter when a platform connects (and re-wires them when a
    plugin loads late). If that public seam is unavailable in an older core,
    this returns None and approval prompt delivery fails closed.
    """
    platform_name = str(platform or "").strip().lower()
    adapter = _remembered_adapter(platform_name)
    if adapter is not None:
        try:
            if getattr(adapter, "is_connected", False):
                return adapter
        except Exception:
            pass
    return None


def _build_telegram_keyboard(request_id: str):
    try:
        from telegram import InlineKeyboardButton, InlineKeyboardMarkup
    except Exception:
        return None
    try:
        approve_data = telegram_callback_data("approve", request_id)
        deny_data = telegram_callback_data("deny", request_id)
    except ValueError:
        return None
    return InlineKeyboardMarkup(
        [[
            InlineKeyboardButton("Approve", callback_data=approve_data),
            InlineKeyboardButton("Deny", callback_data=deny_data),
        ]]
    )


async def _send_via_adapter(adapter: Any, chat_id: str, text: str, *, keyboard: Any = None):
    if keyboard is not None:
        control = getattr(adapter, "_send_control_message", None)
        if callable(control):
            try:
                message = await control(
                    str(chat_id),
                    text,
                    parse_mode=None,
                    thread_id=None,
                    metadata=None,
                    reply_markup=keyboard,
                    reply_to_mode="off",
                )
                if message is not None:
                    message_id = getattr(message, "message_id", None)
                    return {
                        "ok": True,
                        "message_id": str(message_id) if message_id is not None else "",
                    }
            except Exception as exc:  # noqa: BLE001 - fall back to plain text command prompt
                log.debug("xbot approval Telegram button send failed: %s", type(exc).__name__)
    result = await adapter.send(str(chat_id), text)
    if getattr(result, "success", False):
        return {
            "ok": True,
            "message_id": str(getattr(result, "message_id", "") or ""),
        }
    return {
        "ok": False,
        "error": xbot_approvals._redact_error(getattr(result, "error", "") or "send_failed"),
    }


async def deliver_prompt(
    channel: str,
    identity: dict[str, Any],
    request: dict[str, Any],
    prompt_text: str,
) -> dict[str, Any]:
    """Deliver one approval prompt through an existing live gateway adapter."""
    channel_name = str(channel or "").strip().lower()
    if channel_name == "cli":
        return {"ok": True, "message_id": "cli"}
    if channel_name not in ("matrix", "telegram"):
        return {"ok": False, "error": "unsupported_channel"}
    chat_id = str((identity or {}).get("chat_id") or "")
    if not chat_id:
        return {"ok": False, "error": "missing_chat_id"}
    adapter = resolve_live_adapter(channel_name, chat_id)
    if adapter is None:
        return {"ok": False, "error": "adapter_unavailable"}
    keyboard = None
    if channel_name == "telegram":
        keyboard = _build_telegram_keyboard(str(request.get("request_id") or ""))
    try:
        return await _send_via_adapter(adapter, chat_id, prompt_text, keyboard=keyboard)
    except asyncio.CancelledError:
        raise
    except Exception as exc:  # noqa: BLE001 - coordinator records delivery_failed
        return {"ok": False, "error": type(exc).__name__}


def _event_source_parts(event: Any) -> tuple[str, str, str]:
    source = getattr(event, "source", None)
    platform = _platform_name(getattr(source, "platform", None)) if source is not None else ""
    user_id = str(getattr(source, "user_id", "") or "") if source is not None else ""
    chat_id = str(getattr(source, "chat_id", "") or "") if source is not None else ""
    return platform, user_id, chat_id


async def _send_ack(gateway: Any, event: Any, platform: str, chat_id: str, text: str) -> None:
    adapter = None
    source = getattr(event, "source", None)
    if gateway is not None and source is not None:
        resolve = getattr(gateway, "_delivery_adapter_for", None)
        if callable(resolve):
            try:
                adapter = resolve(source)
            except Exception:
                adapter = None
    if adapter is None:
        try:
            from gateway.config import Platform
            adapters = getattr(gateway, "adapters", None) if gateway is not None else None
            if isinstance(adapters, dict):
                adapter = adapters.get(Platform(platform))
        except Exception:
            adapter = None
    if adapter is None:
        adapter = resolve_live_adapter(platform, chat_id)
    if adapter is None:
        return
    try:
        await adapter.send(str(chat_id), text)
    except Exception:  # noqa: BLE001 - ack failure must not reopen the message
        log.debug("xbot approval ack send failed", exc_info=True)


async def _pre_gateway_dispatch_hook(event=None, gateway=None, session_store=None, **kwargs):
    """Consume authenticated operator approval commands before any agent turn."""
    try:
        text = getattr(event, "text", "") if event is not None else ""
        parsed = parse_decision_command(text)
        if parsed is None:
            return None
        cfg = xbot_approvals.load_config()
        if not cfg.get("enabled") or not cfg.get("valid", False):
            return None
        platform, user_id, chat_id = _event_source_parts(event)
        if not platform or not user_id or not chat_id:
            return None
        broker = xbot_approvals.ApprovalBroker(config=cfg)
        if not broker.is_operator_chat(platform, chat_id, cfg):
            return None
        outcome = process_text_decision(
            text, platform, user_id, chat_id, broker=broker, config=cfg
        )
        ack = outcome.get("ack")
        if ack:
            await _send_ack(gateway, event, platform, chat_id, ack)
        return {"action": "skip", "reason": "xbot-approval"}
    except Exception:  # noqa: BLE001 - never let a plugin bug fail open on approval commands
        log.warning("xbot approval command handling failed; consuming message", exc_info=True)
        try:
            text = getattr(event, "text", "") if event is not None else ""
            if parse_decision_command(text) is not None:
                return {"action": "skip", "reason": "xbot-approval-error"}
        except Exception:
            pass
        return None


def _wire_matrix(native, adapter) -> None:
    _remember_adapter("matrix", adapter)


def _wire_telegram(native, adapter) -> None:
    _remember_adapter("telegram", adapter)
    try:
        from telegram.ext import CallbackQueryHandler
    except Exception:
        return

    async def _on_callback(update, context):
        query = getattr(update, "callback_query", None)
        if query is None:
            return
        data = getattr(query, "data", "") or ""
        if not data.startswith(xbot_approvals.CALLBACK_PREFIX):
            return
        message = getattr(query, "message", None)
        chat_id = getattr(message, "chat_id", None)
        if chat_id is None:
            chat_id = getattr(query, "chat_id", None)
        user = getattr(query, "from_user", None)
        user_id = getattr(user, "id", None)
        try:
            cfg = xbot_approvals.load_config()
            broker = xbot_approvals.ApprovalBroker(config=cfg)
            outcome = process_telegram_callback(
                data, user_id, chat_id, broker=broker, config=cfg
            )
        except Exception:
            log.warning("xbot approval Telegram callback failed", exc_info=True)
            outcome = {
                "matched": True,
                "answer": "Xbot approval failed closed; no decision recorded.",
                "alert": True,
                "edit_text": None,
            }
        if not outcome.get("matched"):
            return
        answer = str(outcome.get("answer") or "Xbot approval")[:200]
        alert = bool(outcome.get("alert"))
        try:
            answered = query.answer(text=answer, show_alert=alert)
            if inspect.isawaitable(answered):
                await answered
        except Exception:
            log.debug("xbot approval callback answer failed", exc_info=True)
        edit_text = outcome.get("edit_text")
        if edit_text and message is not None:
            try:
                edited = query.edit_message_text(text=str(edit_text), reply_markup=None)
                if inspect.isawaitable(edited):
                    await edited
            except Exception:
                log.debug("xbot approval callback edit failed", exc_info=True)

    try:
        native.add_handler(CallbackQueryHandler(_on_callback, pattern=r"^xba:"))
    except Exception:
        log.warning("xbot approval Telegram callback handler failed to register", exc_info=True)


def register(ctx) -> None:
    """Register the decision hook and native platform handler factories.

    Registration is cheap and unconditional; every callback checks the opt-in
    approval mode at call time. Older Hermes cores without a surface simply
    lack that decision channel (approval mode then fails closed at prompt
    delivery/decision time).
    """
    register_hook = getattr(ctx, "register_hook", None)
    if callable(register_hook):
        register_hook("pre_gateway_dispatch", _pre_gateway_dispatch_hook)
    register_platform_handler = getattr(ctx, "register_platform_handler", None)
    if callable(register_platform_handler):
        register_platform_handler("telegram", _wire_telegram)
        register_platform_handler("matrix", _wire_matrix)
