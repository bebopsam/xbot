"""xbot_stream: consume the X Activity API persistent stream.

Holds an outbound GET /2/activity/stream open with the app bearer token, parses
SSE or newline-delimited JSON events into the durable profile ingress queue, and
drains that queue continuously in a worker with the shared protected final-reply
sender and the #27 admission seam. One leader holds the
``stream_leader:<account_id>`` store lease, renewed independently at half TTL;
lease loss or store errors stop the reader fail-closed. No inbound port needed.

Run: python3 xbot_stream.py [--once] [--timeout 20] [--max-events 1]
"""
from __future__ import annotations

import json
import os
import random
import sys
import threading
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_admission
import xbot_approval
import xbot_dispatch
import xbot_events
import xbot_ingress
import xbot_oauth2
import xbot_rate_limit
import xbot_settings
import xbot_store
import xbot_worker
import xbot_xapi

STREAM_URL = os.environ.get("XBOT_STREAM_URL", "https://api.x.com/2/activity/stream")
BACKOFF_CAP = xbot_settings.STREAM_BACKOFF_MAX
_WORKER_SHUTDOWN_WAIT_SECONDS = 2.0
_WORKER_SHUTDOWN_JOIN_SECONDS = 2.0

_OUT_LOCK = threading.Lock()


def backoff_delay(backoff, rng=None):
    base = max(1.0, min(float(backoff), float(BACKOFF_CAP)))
    rng = rng or random
    jitter = rng.uniform(0.0, min(1.0, base * 0.1))
    return min(float(BACKOFF_CAP), base + jitter)


def stream_read_timeout():
    """Shared finite+bounded socket timeout (min of read timeout and idle watchdog)."""
    return xbot_settings.stream_socket_timeout()


class _ProducerError(RuntimeError):
    """Stream producer failed; the reader reconnects/backs off."""


def _iter_events(resp, on_reject=None):
    """Yield JSON objects from an SSE or newline-delimited stream."""
    yield from xbot_events.iter_stream_events(resp, on_reject=on_reject)


def _access_token() -> str:
    token = xbot_oauth2.get_app_bearer_token()
    if not token:
        raise RuntimeError("no X app-only bearer token; set XBOT_APP_BEARER_TOKEN")
    return token


def _lease_name() -> str:
    return xbot_ingress.stream_lease_name()


def _resolve_bot_user_id() -> str:
    user_id = os.environ.get("XBOT_USER_ID", "").strip()
    resolved = False
    if not user_id:
        me = xbot_xapi.whoami()
        data = me.get("data") if isinstance(me, dict) else None
        user_id = (
            str((data or {}).get("id") or "").strip()
            if isinstance(data, dict)
            else ""
        )
        if not user_id:
            raise xbot_ingress.PollIdentityError(
                "invalid_resolved_bot_identity"
            )
        resolved = True
    if not (
        user_id.isascii()
        and user_id.isdigit()
        and len(user_id) <= 32
    ):
        raise xbot_ingress.PollIdentityError("invalid_bot_identity")
    if resolved:
        # Cache the resolved id for write-authorization preflights that run
        # with a blank XBOT_USER_ID.
        try:
            xbot_rate_limit.remember_account_id(
                xbot_settings.default_profile_home(), user_id
            )
        except Exception:  # noqa: BLE001 - cache optional; identity resolved
            pass
    return user_id


def _enforce_stream_poll_identity(queue, cfg):
    configured_user_id = os.environ.get("XBOT_USER_ID", "").strip()
    dry_run = bool(cfg.get("dry_run", True))
    try:
        try:
            user_id = _resolve_bot_user_id()
        except xbot_ingress.PollIdentityError:
            raise
        except Exception as exc:  # noqa: BLE001
            if configured_user_id or queue.has_poll_state(include_bot_id=False):
                raise xbot_ingress.PollIdentityError(
                    "identity_resolution_failed"
                ) from exc
            return None
        return queue.ensure_poll_identity(
            user_id, allow_mutation=not dry_run
        )
    except Exception as exc:  # noqa: BLE001 - identity refusal boundary
        reason = str(
            getattr(exc, "reason", "") or xbot_approval.safe_error(exc)
        )
        _emit(
            {"stream_identity_refused": reason[:128]},
            stream=sys.stderr,
        )
        return {"status": "refused", "reason": reason[:128]}


def _claim_args(claim):
    data = dict(claim or {})
    return (
        data.get("queue_id"),
        data.get("lease_owner", ""),
        data.get("fencing_token", 0),
    )


def _emit(payload, *, stream=None):
    with _OUT_LOCK:
        print(
            json.dumps(payload, ensure_ascii=False, sort_keys=True),
            file=stream or sys.stdout,
            flush=True,
        )


def _safe_summary(event_type, *, handled=False, posted=False, status="skipped", reason=""):
    """Bounded, redacted result summary; never includes reply or tweet text."""
    return {
        "event_type": xbot_approval.clip_untrusted(event_type or "", 64),
        "result": {
            "handled": bool(handled),
            "posted": bool(posted),
            "status": xbot_approval.clip_untrusted(status or "", 64),
            "reason": xbot_approval.clip_untrusted(reason or "", 160),
        },
    }


def _safe_queue_call(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except Exception as exc:  # noqa: BLE001 - lifecycle failure must not kill worker
        _emit(
            {"queue_error": xbot_approval.safe_error(exc)},
            stream=sys.stderr,
        )
        return None


def _record_queue_failure(queue, *, source, reason_code, detail, payload_bytes=0):
    try:
        queue.record_error(
            source=source,
            reason_code=reason_code,
            detail=detail,
            payload_bytes=payload_bytes,
        )
    except Exception as exc:  # noqa: BLE001 - audit best effort
        _emit(
            {
                "audit_error": xbot_approval.safe_error(exc),
                "reason_code": xbot_approval.safe_error(reason_code, 64),
            },
            stream=sys.stderr,
        )


def _is_transient_error(exc) -> bool:
    typed = xbot_rate_limit.transient_error_decision(exc)
    if typed is not None:
        return typed
    if isinstance(exc, xbot_store.StoreError):
        return True
    if isinstance(exc, (TimeoutError, OSError)):
        return True
    if isinstance(exc, xbot_xapi.XApiError):
        status = getattr(exc, "status", None)
        try:
            code = int(status) if status is not None else None
        except (TypeError, ValueError):
            code = None
        if code in (408, 425, 429):
            return True
        if code is not None and code >= 500:
            return True
        if code in (400, 401, 403, 404, 409, 410, 422):
            return False
        text = xbot_approval.safe_error(exc).lower()
        if any(
            term in text
            for term in (
                "missing credentials",
                "not authorized",
                "forbidden",
                "not found",
                "invalid",
            )
        ):
            return False
        return True
    return _is_transient_reason(exc)


def _is_transient_reason(value) -> bool:
    text = xbot_approval.safe_error(value).lower()
    if any(
        term in text
        for term in ("not found", "404", "forbidden", "401", "403", "unauthorized", "invalid")
    ):
        return False
    return any(
        term in text
        for term in (
            "timeout",
            "temporarily",
            "rate limit",
            "429",
            "500",
            "502",
            "503",
            "504",
            "network",
            "connection reset",
            "unavailable",
            "store lock",
            "paused",
            "quota_paused",
            "retry-after",
            "lookup failed",
            "writer lease",
            "writer_lease_busy",
            "writer_lease_lost",
            "store_unavailable",
        )
    )


_DETERMINISTIC_PRE_WRITE_OUTCOMES = {
    "allowlist_empty",
    "reply_empty",
    "no_target",
    "already_replied",
    "dry_run",
    "claim_failed",
    "gate_rejected",
    "suppressed_interim",
    "notice_suppressed",
}


def _claim_lease_seconds(settings, profile_home, override=None) -> float:
    if override is not None:
        try:
            return max(0.05, float(override))
        except (TypeError, ValueError):
            pass
    try:
        return float(
            xbot_settings.PluginConfig(
                settings=settings, profile_home=profile_home
            ).ingress_cfg().get("claim_lease_seconds", 120)
        )
    except Exception:  # noqa: BLE001
        return 120.0


class _ClaimRenewer:
    """Keep renewing a claimed queue-row lease until stopped."""

    def __init__(self, queue, qid, owner_s, token, lease_seconds):
        self.queue = queue
        self.qid = qid
        self.owner_s = owner_s
        self.token = token
        self.lease_seconds = lease_seconds
        self.stop = threading.Event()
        self.lost = threading.Event()
        self._thread = None

    def start(self):
        self._thread = threading.Thread(
            target=self._run, name="xbot-claim-renew", daemon=True
        )
        self._thread.start()
        return self

    def _run(self):
        interval = max(0.02, float(self.lease_seconds) / 2.0)
        while not self.stop.wait(interval):
            try:
                ok = self.queue.renew(
                    self.qid, self.owner_s, self.token, self.lease_seconds
                )
            except Exception as exc:  # noqa: BLE001 - lease renewal must fail closed
                self.lost.set()
                _emit(
                    {"claim_renew_error": xbot_approval.safe_error(exc)},
                    stream=sys.stderr,
                )
                return
            if not ok:
                self.lost.set()
                return

    def stop_and_join(self):
        self.stop.set()
        thread = self._thread
        if thread is None:
            return
        thread.join(timeout=1.0)
        if thread.is_alive():
            self.lost.set()


@xbot_rate_limit.scoped_profile_kwarg("profile_home")
def _process_claim(
    queue,
    store,
    cfg,
    claim,
    *,
    bot,
    settings,
    profile_home,
    lease_seconds=None,
):
    """Prepare one claimed row, then mark dispatch immediately before public write."""
    qid, owner_s, token = _claim_args(claim)
    seconds = _claim_lease_seconds(settings, profile_home, lease_seconds)
    renewer = _ClaimRenewer(queue, qid, owner_s, token, seconds)
    renewer.start()
    try:
        return _process_claim_inner(
            queue,
            store,
            cfg,
            claim,
            bot=bot,
            settings=settings,
            profile_home=profile_home,
            lease_seconds=seconds,
            renewer=renewer,
        )
    finally:
        renewer.stop_and_join()


def _process_claim_inner(
    queue,
    store,
    cfg,
    claim,
    *,
    bot,
    settings,
    profile_home,
    lease_seconds,
    renewer,
):
    qid, owner_s, token = _claim_args(claim)
    try:
        payload = json.loads(str((claim or {}).get("payload_json") or "{}"))
    except (TypeError, ValueError):
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="invalid_payload")
        return _safe_summary("", status="skipped", reason="invalid_payload")
    event_type = ""
    if isinstance(payload, dict):
        inner = payload.get("data") if isinstance(payload.get("data"), dict) else payload
        if isinstance(inner, dict):
            event_type = str(inner.get("event_type") or "")
    prep_state = {"norm": None}

    def _prepare_event():
        try:
            decision = xbot_admission.evaluate(
                event=payload,
                cfg=cfg,
                profile_home=profile_home,
                now=time.time(),
            )
        except Exception as exc:  # noqa: BLE001 - admission fails closed
            return ("admission_exception", exc)
        if not isinstance(decision, dict):
            return ("admission_invalid", None)
        action = str(decision.get("action") or "proceed").strip().lower()
        if not bool(decision.get("allowed")) or action == "skip":
            reason = xbot_approval.safe_error(
                str(decision.get("reason_code") or "admission_denied"), 64
            )
            return ("admission_denied", reason)
        norm = xbot_events.normalize_event(payload)
        prep_state["norm"] = norm
        try:
            result = xbot_events.handle_event(
                norm,
                cfg,
                bot_username=bot,
                settings=settings,
                profile_home=profile_home,
                store=store,
                deliver=False,
            )
        except Exception as exc:  # noqa: BLE001 - pre-dispatch failure classification
            return ("handle_exception", exc)
        return ("result", result)

    try:
        prep_pair = _prepare_event()
        prep_error = None
    except Exception as exc:  # noqa: BLE001 - classified below
        prep_pair = None
        prep_error = exc
    if renewer.lost.is_set():
        return _safe_summary(
            event_type, status="retry_scheduled", reason="lease_lost"
        )
    if prep_error is not None:
        safe = xbot_approval.safe_error(prep_error)
        if _is_transient_error(prep_error):
            _safe_queue_call(
                queue.fail, qid, owner_s, token, error=safe, retryable=True
            )
            return _safe_summary(
                event_type, status="retry_scheduled", reason=safe
            )
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="gate_rejected")
        return _safe_summary(
            event_type, status="skipped", reason="gate_rejected"
        )
    if not isinstance(prep_pair, tuple) or len(prep_pair) != 2:
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="gate_rejected")
        return _safe_summary(event_type, status="skipped", reason="gate_rejected")
    prep_kind, prep_value = prep_pair
    if prep_kind == "admission_exception":
        _emit(
            {"admission_error": xbot_approval.safe_error(prep_value)},
            stream=sys.stderr,
        )
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="admission_error")
        return _safe_summary(event_type, status="skipped", reason="admission_error")
    if prep_kind == "admission_invalid":
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="admission_invalid")
        return _safe_summary(event_type, status="skipped", reason="admission_invalid")
    if prep_kind == "admission_denied":
        reason = str(prep_value or "admission_denied")
        _safe_queue_call(queue.skip, qid, owner_s, token, reason=reason)
        return _safe_summary(event_type, status="skipped", reason=reason)
    norm = prep_state["norm"] or {}
    if prep_kind == "handle_exception":
        exc = prep_value
        safe = xbot_approval.safe_error(exc)
        transient = _is_transient_error(exc)
        if transient:
            _safe_queue_call(
                queue.fail, qid, owner_s, token, error=safe, retryable=True
            )
            return _safe_summary(
                norm.get("event_type", ""), status="retry_scheduled", reason=safe
            )
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="gate_rejected")
        return _safe_summary(
            norm.get("event_type", ""), status="skipped", reason="gate_rejected"
        )
    result = prep_value
    if not isinstance(result, dict) or not result.get("handled"):
        reason = xbot_approval.safe_error(
            str((result or {}).get("reason") or "skipped"), 128
        )
        explicit_transient = result.get("transient") if isinstance(result, dict) else None
        transient = (
            bool(explicit_transient)
            if explicit_transient is not None
            else _is_transient_reason(reason)
        )
        if transient:
            _safe_queue_call(
                queue.fail, qid, owner_s, token, error=reason, retryable=True
            )
            return _safe_summary(
                norm.get("event_type", ""), status="retry_scheduled", reason=reason
            )
        _safe_queue_call(queue.skip, qid, owner_s, token, reason=reason)
        return _safe_summary(
            norm.get("event_type", ""), status="skipped", reason=reason
        )
    if cfg.get("dry_run") or result.get("dry_run"):
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="dry_run")
        return _safe_summary(
            norm.get("event_type", ""), status="skipped", reason="dry_run"
        )
    text = result.get("text")
    target = str(
        result.get("in_reply_to") or (claim or {}).get("tweet_id") or ""
    )
    if not text:
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="reply_empty")
        return _safe_summary(
            norm.get("event_type", ""), status="skipped", reason="reply_empty"
        )
    if not target:
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="no_target")
        return _safe_summary(
            norm.get("event_type", ""), status="skipped", reason="no_target"
        )

    if renewer.lost.is_set():
        return _safe_summary(
            norm.get("event_type", ""),
            status="retry_scheduled",
            reason="lease_lost",
        )
    try:
        started = queue.mark_dispatch_started(qid, owner_s, token)
    except Exception as exc:  # noqa: BLE001 - pre-write transition failure
        safe = xbot_approval.safe_error(exc)
        if _is_transient_error(exc):
            _safe_queue_call(
                queue.fail, qid, owner_s, token, error=safe, retryable=True
            )
            return _safe_summary(
                norm.get("event_type", ""), status="retry_scheduled", reason=safe
            )
        _safe_queue_call(queue.skip, qid, owner_s, token, reason="gate_rejected")
        return _safe_summary(
            norm.get("event_type", ""), status="skipped", reason="gate_rejected"
        )
    if not started:
        return None
    if renewer.lost.is_set():
        retry_fn = getattr(queue, "retry_pre_dispatch", None)
        if callable(retry_fn):
            _safe_queue_call(
                retry_fn,
                qid,
                owner_s,
                token,
                error="claim lease lost before dispatch",
            )
        return _safe_summary(
            norm.get("event_type", ""),
            status="retry_scheduled",
            reason="lease_lost",
        )

    event_uuid = str(
        norm.get("event_uuid") or (claim or {}).get("event_uuid") or ""
    )
    try:
        delivered = xbot_dispatch.deliver_protected_reply(
            text,
            target=target,
            cfg=cfg,
            store=store,
            author=str(result.get("to") or ""),
            author_id=str(
                result.get("author_id")
                or norm.get("author_id")
                or (claim or {}).get("author_id")
                or ""
            ),
            metadata=None,
            event_uuid=event_uuid,
            settings=settings,
        )
    except Exception as exc:  # noqa: BLE001 - classify pre-send vs post-attempt failure
        safe = xbot_approval.safe_error(exc)
        if xbot_rate_limit.pre_send_deferrable(exc):
            try:
                store.release_claim(
                    target,
                    event_uuid=event_uuid,
                    allow_send_started=True,
                )
            except Exception:  # noqa: BLE001 - rollback best effort; retry fails closed
                pass
            retry_fn = getattr(queue, "retry_pre_dispatch", None)
            if callable(retry_fn):
                _safe_queue_call(retry_fn, qid, owner_s, token, error=safe)
            else:
                _safe_queue_call(
                    queue.fail, qid, owner_s, token, error=safe, retryable=True
                )
            return _safe_summary(
                norm.get("event_type", ""),
                status="retry_scheduled",
                reason=safe,
            )
        _safe_queue_call(
            queue.fail, qid, owner_s, token, error=safe, retryable=False
        )
        return _safe_summary(
            norm.get("event_type", ""),
            status="failed",
            reason="dispatch_outcome_unknown",
        )
    if delivered.get("success"):
        completed = _safe_queue_call(
            queue.complete, qid, owner_s, token, reason="handled"
        )
        if not completed:
            return _safe_summary(
                norm.get("event_type", ""),
                handled=False,
                status="failed",
                reason="lease_lost",
            )
        return _safe_summary(
            norm.get("event_type", ""),
            handled=True,
            posted=bool(delivered.get("status") == "dispatched"),
            status=str(delivered.get("status") or "dispatched"),
        )
    outcome = str(delivered.get("outcome") or "")
    reason = xbot_approval.safe_error(
        str(delivered.get("error") or outcome or "delivery_failed"), 128
    )
    if delivered.get("retryable") or outcome in ("store_unavailable", "transient_error"):
        retry_fn = getattr(queue, "retry_pre_dispatch", None)
        if callable(retry_fn):
            _safe_queue_call(
                retry_fn, qid, owner_s, token, error=reason
            )
        else:
            _safe_queue_call(
                queue.fail, qid, owner_s, token, error=reason, retryable=True
            )
        return _safe_summary(
            norm.get("event_type", ""), status="retry_scheduled", reason=reason
        )
    if outcome == "gate_rejected":
        # A generation/allowlist/identity gate rejected before any public post
        # attempt: terminal gate skip, never dispatch_outcome_unknown.
        gate_reason = reason or "gate_rejected"
        _safe_queue_call(queue.skip, qid, owner_s, token, reason=gate_reason)
        return _safe_summary(
            norm.get("event_type", ""),
            handled=False,
            status="skipped",
            reason=gate_reason,
        )
    if outcome in _DETERMINISTIC_PRE_WRITE_OUTCOMES:
        # The shared sender failed before any public post attempt (sanitize,
        # dry-run, allowlist, target, claim); skip instead of unknown dead-letter.
        _safe_queue_call(
            queue.skip, qid, owner_s, token, reason=reason or outcome or "skipped"
        )
        return _safe_summary(
            norm.get("event_type", ""),
            handled=False,
            status="skipped",
            reason=reason or outcome or "skipped",
        )
    # A public post was attempted (e.g. x_api_failed): terminal unknown, no replay.
    _safe_queue_call(queue.fail, qid, owner_s, token, error=reason, retryable=False)
    return _safe_summary(
        norm.get("event_type", ""),
        handled=False,
        status="failed",
        reason="dispatch_outcome_unknown",
    )


def _drain_available(
    queue,
    store,
    cfg,
    *,
    owner,
    bot,
    settings,
    profile_home,
    stop_event=None,
    on_entry=None,
):
    try:
        lease_seconds = int(
            xbot_settings.PluginConfig(
                settings=settings, profile_home=profile_home
            ).ingress_cfg().get("claim_lease_seconds", 120)
        )
    except Exception:  # noqa: BLE001
        lease_seconds = 120
    processed = 0
    handled = 0
    while True:
        if stop_event is not None and stop_event.is_set():
            break
        claim = queue.claim_next(owner, lease_seconds)
        if claim is None:
            break
        summary = _process_claim(
            queue,
            store,
            cfg,
            claim,
            bot=bot,
            settings=settings,
            profile_home=profile_home,
            lease_seconds=lease_seconds,
        )
        if summary is None:
            break
        processed += 1
        if summary["result"].get("handled"):
            handled += 1
        if on_entry is not None:
            on_entry(summary)
        else:
            _emit(summary)
    return {"processed": processed, "handled": handled}


def _worker_loop(
    queue,
    store,
    cfg,
    *,
    owner,
    bot,
    settings,
    profile_home,
    stop_event,
    wake_event,
    counts,
    counts_lock,
    maintenance_interval,
    idle_event=None,
    activity=None,
):
    def record_entry(summary):
        with counts_lock:
            if summary["result"].get("handled"):
                counts["handled"] += 1
        _emit(summary)

    # Startup reconciliation/backlog drain.
    _safe_queue_call(queue.recover_expired)
    last_maintenance = time.monotonic()
    backoff = 1.0
    while not stop_event.is_set():
        start_gen = 0
        if activity is not None:
            with activity["lock"]:
                activity["idle"].clear()
                start_gen = activity["gen"]
        elif idle_event is not None:
            idle_event.clear()
        now = time.monotonic()
        if now - last_maintenance >= maintenance_interval:
            last_maintenance = now
            _safe_queue_call(queue.recover_expired)
            _safe_queue_call(queue.prune)
            try:
                metrics = queue.metrics()
                _emit(
                    {
                        "ingress_metrics": {
                            "pending": metrics.get("pending", 0),
                            "leased": metrics.get("leased", 0),
                            "dispatching": metrics.get("dispatching", 0),
                            "dead_letter": metrics.get("dead_letter", 0),
                            "queue_full": metrics.get("queue_full", 0),
                            "errors": metrics.get("errors", 0),
                            "duplicates": metrics.get("duplicates", 0),
                        }
                    },
                    stream=sys.stderr,
                )
            except Exception as exc:  # noqa: BLE001 - metrics best effort
                _emit(
                    {"metrics_error": xbot_approval.safe_error(exc)},
                    stream=sys.stderr,
                )
        try:
            outcome = _drain_available(
                queue,
                store,
                cfg,
                owner=owner,
                bot=bot,
                settings=settings,
                profile_home=profile_home,
                stop_event=stop_event,
                on_entry=record_entry,
            )
            backoff = 1.0
            if outcome["processed"] > 0:
                continue
            if activity is not None:
                with activity["lock"]:
                    unchanged = activity["gen"] == start_gen
                    if unchanged:
                        activity["idle"].set()
                if not unchanged:
                    continue
            elif idle_event is not None:
                idle_event.set()
        except Exception as exc:  # noqa: BLE001 - worker retries fail-closed
            _emit(
                {"worker_error": xbot_approval.safe_error(exc)},
                stream=sys.stderr,
            )
            if stop_event.wait(min(backoff, 5.0)):
                break
            backoff = min(backoff * 2.0, 10.0)
            continue
        wake_event.wait(0.25)
        wake_event.clear()


def _lease_loop(
    store,
    lease,
    lease_name,
    owner,
    ttl,
    *,
    stop_event,
    lease_lost,
    active_response,
    response_lock,
    fail_stop_event=None,
):
    interval = max(0.1, float(ttl) / 2.0)
    while not stop_event.wait(interval):
        try:
            renewed = store.renew_lease(
                lease_name, owner, lease.fencing_token, ttl
            )
        except Exception as exc:  # noqa: BLE001 - renew failures stop stream
            _emit(
                {"lease_error": xbot_approval.safe_error(exc)},
                stream=sys.stderr,
            )
            lease_lost.set()
            stop_event.set()
            if fail_stop_event is not None:
                fail_stop_event.set()
            with response_lock:
                resp = active_response.get("resp")
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
            return
        if renewed is None:
            _emit(
                {"lease_lost": lease_name},
                stream=sys.stderr,
            )
            lease_lost.set()
            stop_event.set()
            if fail_stop_event is not None:
                fail_stop_event.set()
            with response_lock:
                resp = active_response.get("resp")
            if resp is not None:
                try:
                    resp.close()
                except Exception:
                    pass
            return


def run(max_events=0, timeout_s: float = 0):
    stream_spec = xbot_rate_limit.classify("GET", "/activity/stream")
    if not stream_spec.exempt:
        raise RuntimeError("stream connection endpoint must remain exempt")
    _access_token()  # fail fast with a clear error before opening the stream

    profile_home = xbot_settings.default_profile_home()
    with xbot_rate_limit.profile_scope(profile_home):
        return _run_scoped(max_events, timeout_s, profile_home)


def _run_scoped(max_events=0, timeout_s: float = 0, profile_home=None):
    if profile_home is None:
        profile_home = xbot_settings.default_profile_home()
    settings = xbot_settings.load_profile_config_settings(profile_home)
    cfg = xbot_worker.load_config(profile_home=profile_home)
    bot = os.environ.get("XBOT_BOT_USERNAME", "").strip()
    store = xbot_store.open_store(profile_home=profile_home, settings=settings)
    queue = xbot_ingress.IngressQueue(
        profile_home=profile_home, store=store, settings=settings
    )
    identity = _enforce_stream_poll_identity(queue, cfg)
    if identity is not None and identity.get("status") == "refused":
        return {
            "seen": 0,
            "handled": 0,
            "stopped": "identity_refused",
            "reason": identity.get("reason", ""),
        }
    ingress_cfg = xbot_settings.PluginConfig(
        settings=settings, profile_home=profile_home
    ).ingress_cfg()
    ttl = int(ingress_cfg.get("stream_lease_seconds", 300))
    maintenance_interval = max(
        1, int(ingress_cfg.get("metrics_interval_seconds", 60))
    )
    lease_name = _lease_name()
    owner = f"xbot-stream-{os.getpid()}"
    lease = store.acquire_lease(lease_name, owner, ttl)
    if lease is None:
        _emit({"stream_leader": "unavailable", "lease": lease_name}, stream=sys.stderr)
        return {"seen": 0, "handled": 0, "stopped": "lease_unavailable"}

    started = time.time()
    seen = 0
    backoff = 1
    stop_reason = None
    last_error = ""
    terminal_status = None
    terminal_classification = ""
    shutdown_incomplete = False
    stop_event = threading.Event()
    wake_event = threading.Event()
    lease_stop = threading.Event()
    lease_lost = threading.Event()
    worker_idle = threading.Event()
    activity = {"lock": threading.Lock(), "idle": worker_idle, "gen": 0}
    counts = {"handled": 0}
    counts_lock = threading.Lock()
    response_lock = threading.Lock()
    active_response = {"resp": None}

    def record_reject(reason_code, detail, payload_bytes):
        _safe_queue_call(
            queue.record_reject,
            source="stream",
            reason_code=reason_code,
            detail=detail,
            payload_bytes=payload_bytes,
        )

    worker = threading.Thread(
        target=_worker_loop,
        kwargs={
            "queue": queue,
            "store": store,
            "cfg": cfg,
            "owner": owner,
            "bot": bot,
            "settings": settings,
            "profile_home": profile_home,
            "stop_event": stop_event,
            "wake_event": wake_event,
            "counts": counts,
            "counts_lock": counts_lock,
            "maintenance_interval": maintenance_interval,
            "activity": activity,
        },
        name="xbot-stream-worker",
        daemon=True,
    )
    lease_keeper = threading.Thread(
        target=_lease_loop,
        kwargs={
            "store": store,
            "lease": lease,
            "lease_name": lease_name,
            "owner": owner,
            "ttl": ttl,
            "stop_event": lease_stop,
            "lease_lost": lease_lost,
            "active_response": active_response,
            "response_lock": response_lock,
            "fail_stop_event": stop_event,
        },
        name="xbot-stream-lease",
        daemon=True,
    )
    worker.start()
    lease_keeper.start()
    try:
        while stop_reason is None and not stop_event.is_set():
            if lease_lost.is_set():
                stop_reason = "lease_lost"
                break
            try:
                token = _access_token()
            except Exception as exc:  # noqa: BLE001
                last_error = xbot_approval.safe_error(exc)
                stop_reason = "backoff_exceeded"
                break
            headers = {
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
                "User-Agent": xbot_xapi.USER_AGENT,
            }
            req = Request(STREAM_URL, headers=headers, method="GET")
            try:
                with urlopen(req, timeout=stream_read_timeout()) as resp:
                    with response_lock:
                        active_response["resp"] = resp
                    try:
                        for event in _iter_events(resp, on_reject=record_reject):
                            if stop_event.is_set() or lease_lost.is_set():
                                stop_reason = "lease_lost"
                                break
                            seen += 1
                            fence = xbot_ingress.LeaseFence(
                                lease_name, owner, lease.fencing_token
                            )
                            try:
                                enqueue_out = queue.enqueue(
                                    event, source="stream", lease_fence=fence
                                )
                            except xbot_ingress.QueueFullError as exc:
                                if not getattr(exc, "audited", False):
                                    _record_queue_failure(
                                        queue,
                                        source="stream",
                                        reason_code="queue_full",
                                        detail="stream queue capacity exceeded",
                                    )
                                raise _ProducerError(
                                    "stream enqueue failed: queue full"
                                ) from exc
                            except Exception as exc:  # noqa: BLE001 - reconnect
                                safe = xbot_approval.safe_error(exc)
                                _record_queue_failure(
                                    queue,
                                    source="stream",
                                    reason_code="store_error",
                                    detail=safe or "stream enqueue failed",
                                )
                                raise _ProducerError(
                                    f"stream enqueue failed: {safe}"
                                ) from exc
                            status = str((enqueue_out or {}).get("status") or "")
                            accepted = status in ("enqueued", "duplicate")
                            if not accepted:
                                reason = str((enqueue_out or {}).get("reason") or "")
                                safe = xbot_approval.safe_error(
                                    reason or "rejected"
                                )
                                if xbot_ingress.is_stream_fence_reject_reason(
                                    reason
                                ):
                                    # Already audited in-transaction; leader loss
                                    # must stop the reader.
                                    lease_lost.set()
                                    stop_reason = "lease_lost"
                                    break
                                if xbot_ingress.is_validation_reject_reason(
                                    reason
                                ):
                                    # One bad event is already durably audited;
                                    # keep reading the rest of the batch.
                                    _emit(
                                        {"stream_event_rejected": safe},
                                        stream=sys.stderr,
                                    )
                                else:
                                    _record_queue_failure(
                                        queue,
                                        source="stream",
                                        reason_code="enqueue_rejected",
                                        detail=f"stream enqueue rejected: {safe}",
                                    )
                                    raise _ProducerError(
                                        f"stream enqueue rejected: {safe}"
                                    )
                            if accepted:
                                with activity["lock"]:
                                    activity["gen"] += 1
                                    worker_idle.clear()
                                wake_event.set()
                            if max_events and seen >= max_events:
                                stop_reason = "max_events"
                                break
                            if timeout_s and (time.time() - started) >= timeout_s:
                                stop_reason = "timeout"
                                break
                    finally:
                        with response_lock:
                            active_response["resp"] = None
                backoff = 1
                if stop_reason in ("max_events", "timeout", "lease_lost"):
                    break
            except HTTPError as exc:
                if stop_event.is_set() or lease_lost.is_set():
                    stop_reason = "lease_lost"
                    break
                status = int(exc.code)
                try:
                    exc.close()
                except Exception:  # noqa: BLE001 - response cleanup is best effort
                    pass
                if status in (401, 403):
                    error = f"HTTP {status} on stream (auth_failed)"
                    _emit(
                        {
                            "stream_error": error,
                            "status": status,
                            "classification": "auth_failed",
                            "backoff_s": 0,
                        },
                        stream=sys.stderr,
                    )
                    terminal_status = status
                    terminal_classification = "auth_failed"
                    last_error = error
                    stop_reason = "auth_failed"
                    break
                error = f"HTTP {status} on stream"
                delay = backoff_delay(backoff)
                _emit(
                    {
                        "stream_error": error,
                        "status": status,
                        "backoff_s": delay,
                    },
                    stream=sys.stderr,
                )
                last_error = error
                if timeout_s and (time.time() - started) >= timeout_s:
                    stop_reason = "timeout"
                    break
                if backoff >= BACKOFF_CAP:
                    stop_reason = "backoff_exceeded"
                    break
                time.sleep(delay)
                backoff = min(backoff * 2, BACKOFF_CAP)
                continue
            except _ProducerError as exc:
                if stop_event.is_set() or lease_lost.is_set():
                    stop_reason = "lease_lost"
                    break
                error = xbot_approval.safe_error(exc)
                delay = backoff_delay(backoff)
                _emit(
                    {"stream_error": error, "backoff_s": delay},
                    stream=sys.stderr,
                )
                last_error = error
                if timeout_s and (time.time() - started) >= timeout_s:
                    stop_reason = "timeout"
                    break
                if backoff >= BACKOFF_CAP:
                    stop_reason = "backoff_exceeded"
                    break
                time.sleep(delay)
                backoff = min(backoff * 2, BACKOFF_CAP)
                continue
            except (URLError, TimeoutError, OSError) as exc:
                if stop_event.is_set() or lease_lost.is_set():
                    stop_reason = "lease_lost"
                    break
                error = xbot_approval.safe_error(exc)
                delay = backoff_delay(backoff)
                _emit(
                    {"stream_error": error, "backoff_s": delay},
                    stream=sys.stderr,
                )
                last_error = error
                if timeout_s and (time.time() - started) >= timeout_s:
                    stop_reason = "timeout"
                    break
                if backoff >= BACKOFF_CAP:
                    stop_reason = "backoff_exceeded"
                    break
                time.sleep(delay)
                backoff = min(backoff * 2, BACKOFF_CAP)
                continue
            except Exception as exc:  # noqa: BLE001 - reader/store/response failure
                if stop_event.is_set() or lease_lost.is_set():
                    stop_reason = "lease_lost"
                    break
                error = xbot_approval.safe_error(exc)
                delay = backoff_delay(backoff)
                _emit(
                    {"stream_error": error, "backoff_s": delay},
                    stream=sys.stderr,
                )
                last_error = error
                if timeout_s and (time.time() - started) >= timeout_s:
                    stop_reason = "timeout"
                    break
                if backoff >= BACKOFF_CAP:
                    stop_reason = "backoff_exceeded"
                    break
                time.sleep(delay)
                backoff = min(backoff * 2, BACKOFF_CAP)
                continue
            if stop_reason is not None:
                break
            if timeout_s and (time.time() - started) >= timeout_s:
                stop_reason = "timeout"
                break
            stop_event.wait(min(backoff, 10))
    finally:
        with response_lock:
            resp = active_response.get("resp")
            active_response["resp"] = None
        if resp is not None:
            try:
                resp.close()
            except Exception:
                pass
        graceful_stop = not lease_lost.is_set() and stop_reason != "lease_lost"
        if graceful_stop and worker.is_alive():
            # Bounded wait for the worker to finish its current backlog while
            # the lease keeper is still renewing; never stop renewal then flush.
            worker_idle.wait(timeout=_WORKER_SHUTDOWN_WAIT_SECONDS)
        # Tell the worker loop to stop, but keep the stream leader lease
        # renewed while we wait for the worker to actually exit.
        stop_event.set()
        wake_event.set()
        worker.join(timeout=_WORKER_SHUTDOWN_JOIN_SECONDS)
        worker_exited = not worker.is_alive()
        lease_stop.set()
        lease_keeper.join(timeout=_WORKER_SHUTDOWN_JOIN_SECONDS)
        lease_keeper_exited = not lease_keeper.is_alive()
        if not worker_exited or not lease_keeper_exited:
            shutdown_incomplete = True
        # Never release the leader lease while a worker may still dispatch.
        # If the bounded wait expired, stop renewal and let the lease expire.
        if (
            lease is not None
            and worker_exited
            and lease_keeper_exited
            and not lease_lost.is_set()
        ):
            try:
                store.release_lease(
                    lease_name, owner, lease.fencing_token
                )
            except Exception:  # noqa: BLE001 - teardown best effort
                pass
    stopped = stop_reason or ("lease_lost" if lease_lost.is_set() else "stopped")
    result = {"seen": seen, "handled": counts["handled"], "stopped": stopped}
    if shutdown_incomplete:
        result["shutdown_incomplete"] = True
    if terminal_status is not None:
        result["status"] = terminal_status
        result["classification"] = terminal_classification
    if last_error:
        result["error"] = last_error
    return result


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    max_events = 0
    timeout_s = 0
    if "--max-events" in argv:
        max_events = int(argv[argv.index("--max-events") + 1])
    if "--timeout" in argv:
        timeout_s = float(argv[argv.index("--timeout") + 1])
    if "--once" in argv and not timeout_s:
        timeout_s = 20.0
    result = run(max_events=max_events, timeout_s=timeout_s)
    print(json.dumps(result), flush=True)
    if not isinstance(result, dict):
        return 1
    stopped = str(result.get("stopped") or "")
    if result.get("shutdown_incomplete") or stopped in (
        "auth_failed",
        "backoff_exceeded",
        "identity_refused",
        "lease_unavailable",
        "lease_lost",
        "shutdown_incomplete",
    ):
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
