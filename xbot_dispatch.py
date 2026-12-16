"""xbot_dispatch: shared protected final-reply delivery pipeline.

Both the Hermes X adapter's ``send`` path and the standalone durable-queue
consumer use this module so there is exactly one final-only public reply path:
interim/approval-prompt/notice sends are suppressed, the allowlist and dry-run
gates run, reply text is sanitized and capped, a single send claim is adopted
or created atomically, one official ``POST /2/tweets`` reply is attempted, and
X failures are terminal.
"""
from __future__ import annotations

import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_approval
import xbot_moderation
import xbot_rate_limit
import xbot_reply_length
import xbot_worker
import xbot_xapi

HERMES_NOTICE_PREFIXES = (
    "⚠️ Hermes ",
    "⏳ Hermes ",
    "⏳ Gateway is ",
    "⏳ Too many messages are already waiting",
    "⏳ Your message is saved",
    "⏸️ This conversation is paused:",
)


def _result(
    outcome,
    *,
    success=False,
    status="post_failed",
    message_id="",
    error="",
    text="",
    retryable=False,
):
    return {
        "outcome": outcome,
        "success": bool(success),
        "status": status,
        "message_id": str(message_id or ""),
        "error": str(error or ""),
        "text": str(text or ""),
        "retryable": bool(retryable),
    }


def _release_pre_send_claim(store, target, event_uuid, lease=None):
    """Roll back the unsent reply claim after a pre-send rate/lease failure."""
    release = getattr(store, "release_claim", None)
    if not callable(release):
        return False
    kwargs = {"event_uuid": str(event_uuid or ""), "allow_send_started": True}
    if lease is not None:
        try:
            queue_id, owner, token = lease
        except (TypeError, ValueError):
            return False
        kwargs.update(
            lease_queue_id=queue_id,
            lease_owner=owner,
            lease_fencing_token=token,
            allow_dispatched=True,
        )
    try:
        return bool(release(target, **kwargs))
    except TypeError:
        try:
            return bool(release(target, event_uuid=str(event_uuid or "")))
        except Exception:  # noqa: BLE001 - rollback best effort; retry fails closed
            return False
    except Exception:  # noqa: BLE001 - rollback best effort; retry fails closed
        return False


def _deliver_protected_reply(
    content,
    *,
    target="",
    cfg=None,
    store=None,
    author="",
    metadata=None,
    replied=None,
    event_uuid="",
    lease=None,
):
    """Deliver exactly one sanitized final public reply or fail closed."""
    cfg = cfg if isinstance(cfg, dict) else {}
    md = metadata if isinstance(metadata, dict) else {}
    target = str(
        target
        or md.get("reply_to_message_id")
        or md.get("reply_to_tweet_id")
        or ""
    )
    if md.get("_interim_send") or md.get("is_approval_prompt"):
        return _result(
            "suppressed_interim",
            success=True,
            status="suppressed",
            message_id="suppressed-interim",
        )
    raw_content = str(content or "").lstrip()
    if raw_content.startswith(HERMES_NOTICE_PREFIXES):
        return _result(
            "notice_suppressed",
            success=True,
            status="dispatch_failed",
            message_id="suppressed",
            error="gateway notice suppressed",
        )
    if not cfg.get("allowlist"):
        return _result(
            "allowlist_empty",
            error="xbot allowlist is empty; refusing to post",
        )
    if xbot_reply_length.is_abstain(content):
        if target and not cfg.get("dry_run"):
            if store is None:
                return _result(
                    "store_unavailable",
                    error="xbot state unavailable",
                    retryable=True,
                )
            try:
                store.record_abstain(target, now=None)
            except Exception as exc:  # noqa: BLE001 - fail closed, retry transient store errors
                safe = xbot_approval.safe_error(exc)
                transient = isinstance(exc, (TimeoutError, OSError)) or any(
                    term in safe.lower()
                    for term in ("timeout", "lock", "temporarily", "unavailable", "network", "store")
                )
                return _result(
                    "transient_error" if transient else "claim_failed",
                    error=safe,
                    retryable=transient,
                )
        return _result(
            "reply_abstained",
            success=True,
            status="gate_rejected",
            message_id="abstained",
        )
    text = xbot_worker.sanitize_public_reply(
        content,
        cfg["allowlist"],
        allow_urls=cfg.get("allow_urls", False),
        signature=xbot_reply_length.resolve_signature(cfg),
    )
    if not text:
        return _result("reply_empty", error="reply empty after sanitize")
    if not target:
        return _result("no_target", error="no reply target tweet")
    if replied is not None and target in replied:
        return _result("already_replied", error="already replied to this mention")
    if cfg.get("dry_run"):
        return _result("dry_run", error="dry run; reply not posted")
    if store is None:
        return _result(
            "store_unavailable", error="xbot state unavailable", retryable=True
        )
    moderation = xbot_moderation.moderate_outbound(
        text, profile_home=getattr(store, "profile_home", None)
    )
    if moderation["blocked"]:
        code = str(moderation.get("reason") or "config_error")
        return _result(
            "moderation_blocked",
            error=f"moderation blocked: {code}",
            status="gate_rejected",
        )
    eid = str(event_uuid or "")
    try:
        try:
            ok, reason = store.ensure_send_claim(
                target,
                author=str(author or "").lower(),
                max_day=cfg.get("max_day", 20),
                max_user_day=cfg.get("max_user_day", 1),
                event_uuid=eid,
            )
        except TypeError:
            ok, reason = store.ensure_send_claim(
                target,
                author=str(author or "").lower(),
                max_day=cfg.get("max_day", 20),
                max_user_day=cfg.get("max_user_day", 1),
            )
    except Exception as exc:  # noqa: BLE001 - claim failure fails closed
        safe = xbot_approval.safe_error(exc)
        transient = isinstance(exc, (TimeoutError, OSError)) or any(
            term in safe.lower()
            for term in ("timeout", "lock", "temporarily", "unavailable", "network", "store")
        )
        return _result(
            "transient_error" if transient else "claim_failed",
            error=safe,
            retryable=transient,
        )
    if not ok:
        return _result("claim_failed", error=str(reason or "claim rejected"))
    try:
        response = xbot_xapi.post_tweet(text, reply_to=target)
    except Exception as exc:  # noqa: BLE001 - classify pre-send vs attempted send
        detail = xbot_approval.safe_error(exc)
        if xbot_rate_limit.pre_send_deferrable(exc):
            _release_pre_send_claim(store, target, eid, lease=lease)
            return _result(
                "transient_error",
                error=f"x api: {detail}",
                retryable=True,
            )
        return _result("x_api_failed", error=f"x api: {detail}")
    data = response.get("data") if isinstance(response, dict) else None
    message_id = str((data or {}).get("id") or "") if isinstance(data, dict) else ""
    if not message_id:
        return _result(
            "x_api_failed",
            error="x api: malformed response (missing data.id)",
        )
    xbot_moderation.record_posted_outbound(
        text, profile_home=getattr(store, "profile_home", None)
    )
    if replied is not None:
        replied.add(target)
    if eid and callable(getattr(store, "remember_event", None)):
        try:
            store.remember_event(eid, now=None)
        except Exception:
            pass
    try:
        store.record_reply(
            target,
            author=str(author or "").lower(),
            reply_id=message_id,
            now=None,
        )
    except Exception as exc:  # noqa: BLE001 - post already happened; report safely
        return {
            "outcome": "dispatched_record_error",
            "success": True,
            "status": "dispatched",
            "message_id": message_id or target,
            "error": "",
            "warning": xbot_approval.safe_error(exc),
            "text": text,
        }
    return _result(
        "dispatched",
        success=True,
        status="dispatched",
        message_id=message_id or target,
        text=text,
    )


def deliver_protected_reply(
    content,
    *,
    target="",
    cfg=None,
    store=None,
    author="",
    metadata=None,
    replied=None,
    event_uuid="",
    lease=None,
):
    """Deliver exactly one sanitized final public reply or fail closed."""
    profile_home = getattr(store, "profile_home", None)
    with xbot_rate_limit.profile_scope(profile_home):
        return _deliver_protected_reply(
            content,
            target=target,
            cfg=cfg,
            store=store,
            author=author,
            metadata=metadata,
            replied=replied,
            event_uuid=event_uuid,
            lease=lease,
        )
