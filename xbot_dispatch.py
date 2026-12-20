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

import xbot_allowlist
import xbot_approval
import xbot_identity
import xbot_moderation
import xbot_outbound
import xbot_rate_limit
import xbot_reply_length
import xbot_reply_notice
import xbot_summon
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
    author_id="",
    metadata=None,
    replied=None,
    event_uuid="",
    lease=None,
    outbound=None,
    settings=None,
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
    allow_ids = xbot_allowlist.allowlist_ids(cfg)
    if not allow_ids:
        return _result(
            "allowlist_empty",
            error="xbot allowlist is empty or unresolved; refusing to post",
        )

    def _abstain_result():
        if target and not cfg.get("dry_run"):
            if store is None:
                return _result(
                    "store_unavailable",
                    error="xbot state unavailable",
                    retryable=True,
                )
            try:
                recorded = store.record_abstain(
                    target,
                    author=str(author or "").lower(),
                    event_uuid=str(event_uuid or ""),
                    now=None,
                )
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
            if not recorded:
                return _result(
                    "claim_failed",
                    status="gate_rejected",
                    error="reply already attempted; cannot abstain",
                )
        return _result(
            "reply_abstained",
            success=True,
            status="gate_rejected",
            message_id="abstained",
        )

    if xbot_reply_length.is_abstain(content):
        return _abstain_result()
    signature = xbot_reply_length.resolve_signature(
        cfg, profile_home=getattr(store, "profile_home", None)
    )
    text = xbot_worker.sanitize_public_reply(
        content,
        xbot_allowlist.allowlist_handles(cfg),
        allow_urls=cfg.get("allow_urls", False),
        signature=signature,
    )
    if not text:
        return _result("reply_empty", error="reply empty after sanitize")
    if xbot_reply_length.is_abstain_reply(text, signature):
        return _abstain_result()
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
    summon = xbot_summon.preflight_target(
        target, profile_home=getattr(store, "profile_home", None)
    )
    if not summon.get("ok"):
        xbot_summon.record_rejection(
            store, summon, tweet_id=target, path="dispatch"
        )
        return _result(
            "transient_error" if summon.get("transient") else "gate_rejected",
            status="gate_rejected",
            error=f"summon preflight rejected: {xbot_summon.gate_error(summon)}",
            retryable=bool(summon.get("transient")),
        )
    eid = str(event_uuid or "")

    def _gate_rejected(error):
        try:
            xbot_outbound.fail_prewrite_reply_claim(
                store, target, now=store.now()
            )
        except Exception:  # noqa: BLE001 - rejection still fails closed
            pass
        return _result(
            "gate_rejected",
            status="gate_rejected",
            error=error,
        )

    try:
        claim_row = store.get_reply_claim(target)
    except Exception:  # noqa: BLE001 - fence lookup fails closed
        claim_row = None
    resolved_author_id = xbot_identity.normalize_user_id(
        author_id or (claim_row or {}).get("author_id")
    )
    if not resolved_author_id and isinstance(outbound, dict):
        ob_req = outbound.get("request")
        if isinstance(ob_req, dict):
            resolved_author_id = xbot_identity.normalize_user_id(
                ob_req.get("author_id")
            )
    if not resolved_author_id:
        return _gate_rejected("author id unavailable; refusing to post")
    approval_request_id = ""
    approval_conversation = ""
    if isinstance(outbound, dict) and isinstance(outbound.get("request"), dict):
        req_approval = outbound["request"]
        approval_request_id = str(req_approval.get("request_id") or "")
        approval_conversation = str(req_approval.get("conversation_id") or "")
    if not approval_request_id and claim_row is not None:
        approval_request_id = str(claim_row.get("request_id") or "")
    try:
        current_generation = int(store.get_allowlist_generation())
    except Exception:  # noqa: BLE001 - fence unavailable fails closed
        return _gate_rejected("allowlist generation unavailable; refusing to post")
    expected_generations = []
    if isinstance(cfg, dict) and "allowlist_generation" in cfg:
        expected_generations.append(cfg.get("allowlist_generation"))
    if claim_row is not None:
        expected_generations.append(claim_row.get("allowlist_generation"))
    if isinstance(outbound, dict) and isinstance(outbound.get("request"), dict):
        req_ob = outbound["request"]
        expected_generations.append(req_ob.get("allowlist_generation"))
        for container in (req_ob.get("summary"), req_ob.get("meta")):
            if isinstance(container, dict) and "allowlist_generation" in container:
                expected_generations.append(container.get("allowlist_generation"))
    fence_error = xbot_allowlist.generation_fence_error(
        current_generation, expected_generations
    )
    if fence_error == "invalid":
        return _gate_rejected("allowlist generation invalid; refusing to post")
    if fence_error:
        return _gate_rejected("allowlist changed; refusing to post")
    if resolved_author_id not in allow_ids:
        approval_ok = False
        if approval_request_id:
            try:
                approval_ok = bool(
                    store.verify_dispatching_reply_approval(
                        approval_request_id,
                        target,
                        resolved_author_id,
                        generation=current_generation,
                        conversation_id=approval_conversation,
                    )
                )
            except Exception:  # noqa: BLE001 - fail closed
                approval_ok = False
        if not approval_ok:
            return _gate_rejected("author not allowlisted; refusing to post")
    try:
        try:
            ok, reason = store.ensure_send_claim(
                target,
                author=str(author or "").lower(),
                author_id=resolved_author_id,
                max_day=cfg.get("max_day", 20),
                max_user_day=cfg.get("max_user_day", 1),
                event_uuid=eid,
                allowlist_generation=current_generation,
                approval_request_id=approval_request_id,
                conversation_id=approval_conversation,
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
        if reason == "allowlist_changed":
            return _gate_rejected("allowlist changed; refusing to post")
        return _result("claim_failed", error=str(reason or "claim rejected"))

    if outbound is not None and not isinstance(outbound, dict):
        return _gate_rejected("outbound context unavailable")
    ob = outbound if isinstance(outbound, dict) else None
    ob_ledger = ob.get("ledger") if ob else None
    ob_request = ob.get("request") if ob else None
    ob_action = None
    ob_owner = ""
    ob_bound = None
    if ob is not None:
        if ob_ledger is None:
            return _gate_rejected("outbound ledger unavailable")
        if not isinstance(ob_request, dict):
            return _gate_rejected("outbound request binding unavailable")
    if ob_ledger is not None and isinstance(ob_request, dict):
        try:
            stamp = ob_ledger.now()
            account_id = str(
                ob.get("account_id")
                or xbot_outbound.resolve_account_id(
                    getattr(ob_ledger, "profile_home", None)
                    or ob.get("profile_home"),
                    now=stamp,
                    allow_network=True,
                )
                or ""
            )[:64]
            if not account_id:
                return _gate_rejected("bot account binding missing")
            scope = {
                "kind": "outbound",
                "account_id": account_id,
                "target_tweet_id": str(target),
                "author_id": str(ob_request.get("author_id") or ""),
                "author_username": str(ob_request.get("author_username") or "").strip().lower().lstrip("@"),
                "conversation_id": str(ob_request.get("conversation_id") or target),
            }
            action, _created = ob_ledger.ensure_action_for_request(
                ob_request,
                action_kind="mention_reply",
                account_id=account_id,
                scope=scope,
                args={"text": text, "tweet_id": str(target)},
                allow_dispatching=True,
                now=stamp,
            )
            ob_owner = str(ob_request.get("dispatch_owner") or ob.get("owner") or "")[:256] or f"dispatch:{os.getpid()}"
            if str(action.get("state") or "") == "approved":
                claimed_action = ob_ledger.claim_dispatch(
                    action["action_id"], ob_owner, now=stamp
                )
                if claimed_action is None:
                    return _gate_rejected("outbound action could not be claimed")
                action = claimed_action
            elif str(action.get("state") or "") != "dispatching":
                return _result(
                    "already_dispatched",
                    status=str(action.get("state") or "terminal"),
                    error="outbound action is already terminal; no replay",
                )
            if str(action.get("lease_owner") or "") != ob_owner:
                ob_owner = str(action.get("lease_owner") or ob_owner)
            action = ob_ledger.get_action(action["action_id"]) or action
            gate = ob.get("gate_revalidate")
            if not callable(gate):
                return _gate_rejected("pre-write gate revalidator unavailable")

            def _final_gate(bound_action):
                bound_args = (
                    bound_action.get("args")
                    if isinstance(bound_action.get("args"), dict)
                    else {}
                )
                if (
                    str(bound_args.get("text") or "") != text
                    or str(bound_args.get("tweet_id") or "") != str(target)
                ):
                    return {"ok": False, "reason": "bound final reply mismatch"}
                try:
                    live_generation = int(store.get_allowlist_generation())
                except Exception:  # noqa: BLE001 - fence unavailable fails closed
                    return {"ok": False, "reason": "allowlist generation unavailable"}
                if xbot_allowlist.generation_fence_error(
                    live_generation, [current_generation]
                ):
                    return {"ok": False, "reason": "allowlist changed"}
                return gate(bound_action)

            bound = ob_ledger.bind_args_and_begin_write(
                action["action_id"],
                ob_owner,
                action["lease_fencing_token"],
                action["version"],
                scope=action.get("scope"),
                args=action.get("args"),
                account_id=account_id,
                gate_revalidator=_final_gate,
                now=stamp,
            )
            if bound is None:
                return _gate_rejected("outbound action stale or unavailable")
            if str(bound.get("state") or "") != "dispatching":
                return _gate_rejected(
                    str(bound.get("error_detail") or "gate rejected")
                )
            ob_action = action
            ob_bound = bound
        except xbot_outbound.OutboundError as exc:
            return _gate_rejected(xbot_approval.safe_error(exc))
    try:
        live_generation = int(store.get_allowlist_generation())
    except Exception:  # noqa: BLE001 - fence unavailable fails closed
        return _gate_rejected("allowlist generation unavailable; refusing to post")
    if xbot_allowlist.generation_fence_error(
        live_generation, [current_generation]
    ):
        if ob_bound is not None:
            try:
                ob_ledger.abort_prewrite_gate(
                    ob_action["action_id"],
                    ob_owner,
                    ob_bound.get("lease_fencing_token")
                    or ob_action.get("lease_fencing_token"),
                    ob_bound["version"],
                    reason="allowlist changed; refusing to post",
                    now=ob_ledger.now(),
                )
            except Exception:  # noqa: BLE001 - rejection still fails closed
                pass
        return _gate_rejected("allowlist changed; refusing to post")
    try:
        response = xbot_xapi.post_tweet(text, reply_to=target)
    except Exception as exc:  # noqa: BLE001 - classify pre-send vs attempted send
        if ob_bound is not None:
            response = exc
        else:
            detail = xbot_approval.format_error(exc)
            if xbot_rate_limit.pre_send_deferrable(exc):
                _release_pre_send_claim(store, target, eid, lease=lease)
                return _result(
                    "transient_error",
                    error=f"x api: {detail}",
                    retryable=True,
                )
            return _result("x_api_failed", error=f"x api: {detail}")
    if ob_bound is not None:
        if isinstance(response, BaseException):
            write_result = response
        elif isinstance(response, dict) and (
            response.get("status") is not None or response.get("headers") is not None
        ):
            write_result = response
        else:
            write_result = {"status": 200, "headers": {}, "data": response}
        completed = ob_ledger.complete_write(
            ob_action["action_id"],
            ob_owner,
            ob_bound.get("writer_fencing_token") or ob_bound["lease_fencing_token"],
            ob_bound["version"],
            write_result,
            now=ob_ledger.now(),
        )
        final_state = str((completed or {}).get("state") or "unknown")
        detail = xbot_approval.safe_error((completed or {}).get("error_detail") or "")
        if final_state == "failed":
            return _result(
                "x_api_failed",
                status="post_failed",
                error=f"x api: {detail}" if detail else "x api failed",
            )
        if final_state == "unknown":
            return _result(
                "x_api_unknown",
                status="unknown",
                error=detail or "unknown X outcome",
            )
        if final_state != "posted":
            return _result(
                "gate_rejected",
                status="gate_rejected",
                error=detail or "dispatch rejected",
            )
        message_id = str((completed or {}).get("post_id") or "")
    else:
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
        recorded = store.record_reply(
            target,
            author=str(author or "").lower(),
            author_id=resolved_author_id,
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
    xbot_reply_notice.enqueue(
        store, recorded, target, xbot_reply_notice.confirmed_reply_id(response), settings=settings,
        request_id=approval_request_id, metadata=metadata,
    )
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
    author_id="",
    metadata=None,
    replied=None,
    event_uuid="",
    lease=None,
    outbound=None,
    settings=None,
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
            author_id=author_id,
            metadata=metadata,
            replied=replied,
            event_uuid=event_uuid,
            lease=lease,
            outbound=outbound,
            settings=settings,
        )
