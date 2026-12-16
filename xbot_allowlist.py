"""xbot_allowlist: numeric-ID-authoritative reply allowlist resolution.

``XBOT_ALLOWLIST`` accepts numeric X user IDs and ``@handle``/``handle``
entries. Handles are operator convenience input only: each handle is resolved
through the official ``GET /2/users/by/username/:username`` endpoint and
persisted in the shared profile store with its numeric user ID, source,
``addedBy``, and resolution timestamp. Admission, dedupe, caps, claims, audit,
approval scope, and dispatch compare only immutable numeric IDs. An unresolved
or invalid handle is refused (fail closed) and never falls back to handle
matching.
"""
from __future__ import annotations

import logging
import os
import time

import xbot_identity
import xbot_store


def _costs():
    import xbot_xapi

    return dict(getattr(xbot_xapi, "COSTS", {}) or {})

log = logging.getLogger("plugins.platforms.xbot.allowlist")

# Failed lookups are cached briefly so a restart or hot-path reload does not
# hammer X or pay for repeated failures; after this bounded window a fresh
# attempt is allowed. Successful resolutions are reused across restarts and
# refreshed after RESOLUTION_TTL_SECONDS; a refresh that maps a handle to a
# different numeric ID fails closed as identity_conflict and preserves the
# existing binding until explicitly cleared.
FAILED_RETRY_SECONDS = 300
RESOLUTION_TTL_SECONDS = 24 * 3600
MAX_ENTRY_CHARS = 64
MAX_ENTRIES = 200
RESOLVED_SOURCE = "x_api_users_by_username"
ADDED_BY = "XBOT_ALLOWLIST"


def _norm_id(value) -> str:
    text = str(value or "").strip()
    if text.lower().startswith("id:"):
        text = text[3:].strip()
    if not text or len(text) > 32 or not text.isascii() or not text.isdigit():
        return ""
    return text


def _entry(kind, value, raw, reason=""):
    return {
        "kind": kind,
        "value": value,
        "raw": str(raw or "")[:MAX_ENTRY_CHARS],
        "reason": reason,
    }


def parse_entries(value):
    """Parse raw allowlist input into normalized ID/handle/invalid entries."""
    if isinstance(value, (list, tuple, set)):
        raw_items = [str(item) for item in value]
    elif value is None:
        raw_items = []
    else:
        raw_items = str(value).split(",")
    out = []
    seen = set()
    for raw in raw_items:
        token = str(raw or "").strip()
        if not token:
            continue
        if len(token) > MAX_ENTRY_CHARS:
            entry = _entry("invalid", "", token[:MAX_ENTRY_CHARS], "entry_too_long")
            key = ("invalid", entry["raw"])
        else:
            as_id = _norm_id(token)
            if as_id:
                entry = _entry("id", as_id, token)
                key = ("id", as_id)
            else:
                handle = xbot_identity.normalize_handle(token)
                if handle:
                    entry = _entry("handle", handle, token)
                    key = ("handle", handle)
                else:
                    entry = _entry("invalid", "", token, "invalid_handle")
                    key = ("invalid", token.lower())
        if key in seen:
            continue
        seen.add(key)
        out.append(entry)
        if len(out) >= MAX_ENTRIES:
            break
    return out


def select_entries(process_raw, file_raw):
    """Apply the existing dual-source rule: both present => intersection.

    Intersection is computed on normalized input entries before resolution so
    a handle in one source and numeric ID in the other fails closed rather
    than silently widening.
    """
    process_entries = parse_entries(process_raw)
    if file_raw is None:
        return process_entries
    file_entries = parse_entries(file_raw)
    file_keys = {(item["kind"], item["value"] or item["raw"]) for item in file_entries}
    out = []
    for item in process_entries:
        key = (item["kind"], item["value"] or item["raw"])
        if key in file_keys:
            out.append(item)
    return out


def _open_store(store=None, profile_home=None, settings=None, now=None):
    if store is not None:
        return store
    return xbot_store.open_store(
        profile_home=profile_home,
        settings=settings,
        now=now,
    )


def _bounded_reason(exc) -> str:
    status = getattr(exc, "status", None)
    kind = str(getattr(exc, "kind", "") or "").lower()
    text = str(exc or "").lower()
    if status == 429 or "rate_limit" in kind or "rate limit" in text or "429" in text:
        return "rate_limited"
    if status in (401, 403) or "unauthorized" in text or "forbidden" in text:
        return "unauthorized"
    if isinstance(exc, TimeoutError) or "timeout" in kind or "timed out" in text or "timeout" in text:
        return "timeout"
    if status == 404 or "not found" in text or "not_found" in kind:
        return "not_found"
    if "withheld" in text:
        return "withheld"
    return "lookup_failed"


def _lookup_handle(handle):
    """Resolve one normalized handle via the official X API. Returns (id, username, reason)."""
    try:
        import xbot_xapi

        payload = xbot_xapi.get_user_by_username(handle)
    except Exception as exc:  # noqa: BLE001 - resolution errors fail closed
        reason = _bounded_reason(exc)
        log.warning(
            "xbot allowlist handle resolution failed: handle=@%s reason=%s",
            handle,
            reason,
        )
        return "", "", reason
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        errors = payload.get("errors") if isinstance(payload, dict) else None
        err_text = ""
        if isinstance(errors, list):
            for item in errors:
                if isinstance(item, dict):
                    err_text += " " + str(item.get("title") or "") + " " + str(item.get("detail") or "")
        reason = "withheld" if "withheld" in err_text.lower() else "not_found"
        log.warning(
            "xbot allowlist handle resolution failed: handle=@%s reason=%s",
            handle,
            reason,
        )
        return "", "", reason
    user_id = xbot_identity.normalize_user_id(data.get("id"))
    username = xbot_identity.normalize_handle(data.get("username") or "")
    if not user_id:
        reason = "invalid_user_id"
        log.warning(
            "xbot allowlist handle resolution failed: handle=@%s reason=%s",
            handle,
            reason,
        )
        return "", "", reason
    if username and username != handle:
        reason = "username_mismatch"
        log.warning(
            "xbot allowlist handle resolution failed: handle=@%s reason=%s",
            handle,
            reason,
        )
        return "", "", reason
    return user_id, username or handle, ""


def resolve_entries(
    entries,
    *,
    store=None,
    profile_home=None,
    settings=None,
    now=None,
    resolve=True,
    added_by=ADDED_BY,
):
    """Resolve parsed entries to numeric IDs using the persisted cache.

    Returns a dict with ``ids`` (authority), ``handles`` (display only),
    per-entry ``entries`` status records, and bounded resolution diagnostics.
    """
    now_i = int(now if now is not None else time.time())
    store_obj = _open_store(
        store=store, profile_home=profile_home, settings=settings, now=now_i
    )
    ids = set()
    display_handles = set()
    statuses = []
    calls = 0
    for item in entries or []:
        kind = item.get("kind")
        value = item.get("value") or ""
        if kind == "id":
            ids.add(value)
            statuses.append(
                {
                    "input": value,
                    "kind": "id",
                    "status": "resolved",
                    "user_id": value,
                    "handle": "",
                    "source": "config_id",
                    "addedBy": added_by,
                    "resolved_at": now_i,
                    "reason": "",
                }
            )
            continue
        if kind != "handle":
            statuses.append(
                {
                    "input": str(item.get("raw") or ""),
                    "kind": "invalid",
                    "status": "unresolved",
                    "user_id": "",
                    "handle": "",
                    "source": "config",
                    "addedBy": added_by,
                    "resolved_at": 0,
                    "reason": str(item.get("reason") or "invalid_entry"),
                }
            )
            continue
        cached = store_obj.get_allowlist_resolution(value)
        cached_resolved_at = int((cached or {}).get("resolved_at") or 0)
        cached_fresh = (
            cached_resolved_at > 0
            and (now_i - cached_resolved_at) < RESOLUTION_TTL_SECONDS
        )
        if (
            cached is not None
            and str(cached.get("status") or "") == "resolved"
            and cached_fresh
            and xbot_identity.normalize_user_id(cached.get("user_id"))
        ):
            user_id = xbot_identity.normalize_user_id(cached.get("user_id"))
            ids.add(user_id)
            display_handles.add(value)
            statuses.append(
                {
                    "input": value,
                    "kind": "handle",
                    "status": "resolved",
                    "user_id": user_id,
                    "handle": value,
                    "source": str(cached.get("source") or RESOLVED_SOURCE),
                    "addedBy": str(cached.get("added_by") or added_by),
                    "resolved_at": int(cached.get("resolved_at") or 0),
                    "reason": "",
                }
            )
            continue
        cached_failure = (
            cached is not None
            and str(cached.get("status") or "") == "failed"
            and now_i - int(cached.get("updated_at") or 0) < FAILED_RETRY_SECONDS
        )
        if cached_failure:
            statuses.append(
                {
                    "input": value,
                    "kind": "handle",
                    "status": "unresolved",
                    "user_id": "",
                    "handle": value,
                    "source": str(cached.get("source") or RESOLVED_SOURCE)
                    if cached is not None
                    else RESOLVED_SOURCE,
                    "addedBy": str(cached.get("added_by") or added_by)
                    if cached is not None
                    else added_by,
                    "resolved_at": 0,
                    "reason": str(cached.get("error") or "resolution_failed")
                    if cached is not None
                    else "resolution_failed",
                }
            )
            continue
        if not resolve:
            statuses.append(
                {
                    "input": value,
                    "kind": "handle",
                    "status": "unresolved",
                    "user_id": "",
                    "handle": value,
                    "source": "cache" if cached is not None else "none",
                    "addedBy": str((cached or {}).get("added_by") or added_by),
                    "resolved_at": int((cached or {}).get("resolved_at") or 0),
                    "reason": "resolution_deferred",
                }
            )
            continue
        user_id, _username, reason = _lookup_handle(value)
        calls += 1
        existing_bound_id = xbot_identity.normalize_user_id(
            (cached or {}).get("user_id")
        )
        if user_id and existing_bound_id and user_id != existing_bound_id:
            store_obj.record_allowlist_resolution(
                value,
                existing_bound_id,
                status="failed",
                source=RESOLVED_SOURCE,
                added_by=added_by,
                error="identity_conflict",
                now=now_i,
            )
            statuses.append(
                {
                    "input": value,
                    "kind": "handle",
                    "status": "unresolved",
                    "user_id": "",
                    "handle": value,
                    "source": RESOLVED_SOURCE,
                    "addedBy": added_by,
                    "resolved_at": 0,
                    "reason": "identity_conflict",
                }
            )
        elif user_id:
            store_obj.record_allowlist_resolution(
                value,
                user_id,
                status="resolved",
                source=RESOLVED_SOURCE,
                added_by=added_by,
                error="",
                now=now_i,
            )
            ids.add(user_id)
            display_handles.add(value)
            statuses.append(
                {
                    "input": value,
                    "kind": "handle",
                    "status": "resolved",
                    "user_id": user_id,
                    "handle": value,
                    "source": RESOLVED_SOURCE,
                    "addedBy": added_by,
                    "resolved_at": now_i,
                    "reason": "",
                }
            )
        else:
            store_obj.record_allowlist_resolution(
                value,
                "",
                status="failed",
                source=RESOLVED_SOURCE,
                added_by=added_by,
                error=reason,
                now=now_i,
            )
            statuses.append(
                {
                    "input": value,
                    "kind": "handle",
                    "status": "unresolved",
                    "user_id": "",
                    "handle": value,
                    "source": RESOLVED_SOURCE,
                    "addedBy": added_by,
                    "resolved_at": 0,
                    "reason": reason,
                }
            )
    try:
        resolution_rows = list(store_obj.list_allowlist_resolutions() or [])
    except Exception as exc:
        raise xbot_store.StoreError(
            "allowlist resolution cache lookup failed"
        ) from exc
    for row in resolution_rows:
        if (
            str(row.get("status") or "") == "resolved"
            and str(row.get("user_id") or "") in ids
            and xbot_identity.normalize_handle(row.get("handle") or "")
        ):
            display_handles.add(
                xbot_identity.normalize_handle(row.get("handle") or "")
            )
    try:
        revoked = {
            str(item)
            for item in (store_obj.list_allowlist_revocations() or [])
            if str(item).isdigit()
        }
    except Exception as exc:
        raise xbot_store.StoreError(
            "allowlist revocation lookup failed"
        ) from exc
    if revoked:
        ids = {item for item in ids if item not in revoked}
        revoked_handles = set()
        for row in resolution_rows:
            if str(row.get("user_id") or "") in revoked:
                handle = xbot_identity.normalize_handle(
                    row.get("handle") or ""
                )
                if handle:
                    revoked_handles.add(handle)
        filtered_statuses = []
        for status_item in statuses:
            uid = xbot_identity.normalize_user_id(
                status_item.get("user_id") or ""
            )
            if uid and uid in revoked:
                handle = xbot_identity.normalize_handle(
                    status_item.get("handle")
                    or (
                        status_item.get("input")
                        if status_item.get("kind") == "handle"
                        else ""
                    )
                    or ""
                )
                if handle:
                    revoked_handles.add(handle)
                updated = dict(status_item)
                updated["status"] = "unresolved"
                updated["reason"] = "revoked"
                filtered_statuses.append(updated)
            else:
                filtered_statuses.append(status_item)
        statuses = filtered_statuses
        display_handles = {
            item for item in display_handles if item not in revoked_handles
        }
    return {
        "ids": sorted(ids),
        "handles": sorted(display_handles),
        "entries": statuses,
        "unresolved": [item for item in statuses if item["status"] != "resolved"],
        "network_calls": calls,
        "est_cost_usd": round(calls * float(_costs().get("user_read", 0.01)), 4),
    }


def observe_handle_drift(store, author_id, observed_username, *, now=None) -> int:
    """Best-effort automatic cache invalidation on observed owner rename."""
    if store is None:
        return 0
    uid = xbot_identity.normalize_user_id(author_id)
    handle = xbot_identity.normalize_handle(observed_username or "")
    if not uid or not handle:
        return 0
    try:
        return int(
            store.invalidate_allowlist_resolutions_for_author(
                uid, handle, now=now
            )
            or 0
        )
    except Exception as exc:  # noqa: BLE001 - drift observation is best effort
        log.debug(
            "xbot allowlist drift invalidation failed: %s", type(exc).__name__
        )
        return 0


def generation_fence_error(current, expected_values) -> str:
    """Validate captured generations against the live snapshot generation.

    Returns ``""`` when allowed, ``"invalid"`` for malformed input, and
    ``"changed"`` when a legacy/missing/zero generation disagrees with a live
    published snapshot (generation > 0) or any captured nonzero disagrees.
    """
    try:
        current_i = int(current)
    except (TypeError, ValueError):
        return "invalid"
    if current_i < 0:
        return "invalid"
    parsed = []
    for value in expected_values or ():
        if value in (None, ""):
            parsed.append(0)
            continue
        try:
            parsed.append(int(value))
        except (TypeError, ValueError):
            return "invalid"
    if current_i > 0:
        if not parsed or any(item != current_i for item in parsed):
            return "changed"
        return ""
    if any(item != 0 for item in parsed):
        return "changed"
    return ""


def publish_snapshot(
    resolved,
    *,
    store,
    now=None,
    source="config",
) -> dict:
    """Publish a resolved allowlist atomically and return the stored snapshot."""
    snapshot = store.publish_allowlist_snapshot(
        resolved.get("ids") or [],
        resolved.get("handles") or [],
        resolved.get("entries") or [],
        source=source,
        now=now,
    )
    snapshot["network_calls"] = int(resolved.get("network_calls") or 0)
    snapshot["est_cost_usd"] = float(resolved.get("est_cost_usd") or 0.0)
    snapshot["unresolved"] = list(resolved.get("unresolved") or [])
    return snapshot


def allowlist_ids(cfg) -> frozenset:
    """Return the authoritative numeric allowlist IDs from a config mapping.

    Never treats handle strings (including confusable/zero-width/case
    variants) as admission authority. Callers may pass ``allowlist_ids`` or a
    resolved ``allowlist``; numeric-only entries are accepted for direct unit
    config, while handle entries without resolution fail closed (empty set).
    """
    if not isinstance(cfg, dict):
        return frozenset()
    raw = cfg.get("allowlist_ids", cfg.get("allowlist"))
    if raw is None:
        return frozenset()
    if isinstance(raw, str):
        items = raw.split(",")
    elif isinstance(raw, (list, tuple, set)):
        items = list(raw)
    else:
        return frozenset()
    out = set()
    for item in items:
        # Config values created by load_config are numeric IDs. A raw handle in
        # a hand-built config is deliberately ignored (fail closed).
        value = _norm_id(item)
        if value:
            out.add(value)
    return frozenset(out)


def allowlist_handles(cfg) -> frozenset:
    """Return display-only handles (never used to grant or deny admission)."""
    if not isinstance(cfg, dict):
        return frozenset()
    out = set()
    for key in ("allowlist_handles", "allowlist"):
        raw = cfg.get(key)
        if raw is None:
            continue
        if isinstance(raw, str):
            items = raw.split(",")
        elif isinstance(raw, (list, tuple, set)):
            items = list(raw)
        else:
            continue
        for item in items:
            if _norm_id(item):
                continue
            handle = xbot_identity.normalize_handle(item)
            if handle:
                out.add(handle)
    return frozenset(out)


def entry_for_id(cfg, author_id) -> dict:
    """Return the resolved allowlist entry matching a numeric ID, if any."""
    target = _norm_id(author_id)
    if not target or not isinstance(cfg, dict):
        return {}
    for item in cfg.get("allowlist_entries") or []:
        if isinstance(item, dict) and str(item.get("user_id") or "") == target:
            return item
    return {}


def doctor_summary(cfg, *, store=None, profile_home=None) -> dict:
    """Read-only resolution status for xbot_doctor (never performs network I/O)."""
    cfg = cfg if isinstance(cfg, dict) else {}
    entries = cfg.get("allowlist_entries")
    if not isinstance(entries, list):
        entries = []
    resolutions = []
    store_obj = store
    try:
        if store_obj is None:
            state_dir = xbot_settings_resolve(profile_home)
            db_path = os.path.join(state_dir, "xbot.sqlite3")
            if os.path.isfile(db_path):
                store_obj = xbot_store.open_store(profile_home=profile_home)
        if store_obj is not None:
            resolutions = store_obj.list_allowlist_resolutions()
    except Exception:  # noqa: BLE001 - doctor stays read-only/best-effort
        resolutions = []
    snapshot = {}
    try:
        if store_obj is not None:
            snapshot = store_obj.get_allowlist_snapshot()
    except Exception:  # noqa: BLE001
        snapshot = {}
    return {
        "authority": "numeric_user_id",
        "ids": sorted(allowlist_ids(cfg)),
        "handles_display": sorted(allowlist_handles(cfg)),
        "generation": int(
            cfg.get("allowlist_generation", snapshot.get("generation", 0)) or 0
        ),
        "entries": entries,
        "unresolved": [
            {
                "input": item.get("input", ""),
                "kind": item.get("kind", ""),
                "reason": item.get("reason", ""),
            }
            for item in entries
            if isinstance(item, dict) and item.get("status") != "resolved"
        ],
        "cache": [
            {
                "handle": str(row.get("handle") or ""),
                "user_id": str(row.get("user_id") or ""),
                "status": str(row.get("status") or ""),
                "source": str(row.get("source") or ""),
                "addedBy": str(row.get("added_by") or ""),
                "resolved_at": int(row.get("resolved_at") or 0),
                "attempts": int(row.get("attempts") or 0),
                "reason": str(row.get("error") or ""),
            }
            for row in resolutions[:200]
        ],
        "resolution_cost_usd": round(
            float(cfg.get("allowlist_resolution_cost_usd") or 0.0), 4
        ),
        "cost_per_handle_usd": float(_costs().get("user_read", 0.01)),
        "note": (
            "Numeric author_id is the sole admission authority; handles are "
            "display-only input resolved via GET /2/users/by/username/:username "
            "with a 24h refresh; identity conflicts fail closed until cleared."
        ),
    }


def xbot_settings_resolve(profile_home=None) -> str:
    try:
        import xbot_settings

        return xbot_settings.resolve_state_dir(profile_home)
    except Exception:  # noqa: BLE001
        configured = os.environ.get("XBOT_STATE_DIR", "").strip()
        if configured:
            return os.path.expanduser(configured)
        home = profile_home or os.environ.get("HERMES_HOME") or os.path.join(
            os.path.expanduser("~"), ".hermes"
        )
        return os.path.join(os.path.expanduser(str(home)), "xbot")
