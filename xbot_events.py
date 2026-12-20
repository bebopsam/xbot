"""xbot_events: normalize X Activity API events and act on actionable ones.

Shared by the stream consumer and the webhook receiver. An event is actionable
when it is a mention or a reply to the bot and the author is on the allowlist.
All side effects still route through the same dry-run and cap gates as the worker.
"""
from __future__ import annotations

import json
import logging
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_allowlist
import xbot_approval
import xbot_identity
import xbot_moderation
import xbot_optout
import xbot_provenance
import xbot_quoted
import xbot_rate_limit
import xbot_reply_length
import xbot_reply_notice
import xbot_settings
import xbot_store
import xbot_summon
import xbot_worker
import xbot_xapi

log = logging.getLogger("plugins.platforms.xbot.events")

ACTIONABLE_TYPES = ("post.mention.create", "post.reply.create")
MAX_SEEN_EVENT_UUIDS = 5000
MALFORMED_STREAM_WARN_STREAK = 3
MAX_MALFORMED_TYPE_CHARS = 96
MAX_MALFORMED_KEYS = 20
MAX_MALFORMED_KEY_CHARS = 64


def _bounded_stream_type(value) -> str:
    if not isinstance(value, str):
        return ""
    text = "".join(
        ch if ch.isprintable() else " " for ch in value.strip()
    )
    return text[:MAX_MALFORMED_TYPE_CHARS]


def _bounded_stream_keys(event) -> str:
    if not isinstance(event, dict):
        return ""
    keys = []
    for key in list(event.keys())[:MAX_MALFORMED_KEYS]:
        text = str(key)
        text = "".join(ch if ch.isprintable() else " " for ch in text)
        keys.append(text[:MAX_MALFORMED_KEY_CHARS])
    return ",".join(keys)


def stream_event_parse_ok(event) -> bool:
    """Minimal Activity post envelope check used for parse-streak observability."""
    if not isinstance(event, dict):
        return False
    nested = event.get("data")
    inner = nested if isinstance(nested, dict) else event
    event_type = inner.get("event_type")
    if not isinstance(event_type, str) or not event_type.strip():
        return False
    payload = inner.get("payload")
    return isinstance(payload, dict)


class MalformedStreamEventTracker:
    """Count consecutive malformed stream events and log one bounded warning."""

    def __init__(self, threshold=MALFORMED_STREAM_WARN_STREAK):
        self.threshold = max(1, int(threshold))
        self.streak = 0
        self.warned = False

    def record_valid(self) -> None:
        self.streak = 0
        self.warned = False

    def record_malformed(self, event) -> None:
        self.streak += 1
        if self.streak >= self.threshold and not self.warned:
            self.warned = True
            nested = event.get("data") if isinstance(event, dict) else None
            inner = nested if isinstance(nested, dict) else event
            event_type = ""
            if isinstance(inner, dict):
                event_type = inner.get("event_type")
                if event_type in (None, "") and isinstance(event, dict):
                    event_type = event.get("event_type")
            log.warning(
                "xbot stream malformed event streak=%d type=%s keys=%s",
                self.streak,
                _bounded_stream_type(event_type),
                _bounded_stream_keys(event),
            )


def _bot_identity_for(bot_username=""):
    bot_id, env_bot_name = xbot_worker._bot_identity()
    passed = str(bot_username or "").strip().lower().lstrip("@")
    return bot_id, passed or env_bot_name


def _resolve_bot_id_for(bot_id, profile_home=None, cfg=None):
    """Resolve a cached/`/users/me` numeric bot id when XBOT_USER_ID is blank."""
    if bot_id:
        return bot_id
    if bool((cfg or {}).get("dry_run")):
        return ""
    return xbot_summon.resolve_bot_id(profile_home)


def _stream_max_line_bytes() -> int:
    raw = os.environ.get("XBOT_STREAM_MAX_LINE_BYTES", "1048576")
    try:
        value = int(str(raw).strip())
    except (TypeError, ValueError):
        value = 1048576
    return max(1024, min(value, 4 * 1024 * 1024))


def _notify_reject(on_reject, reason_code, detail, payload_bytes):
    if on_reject is None:
        return
    try:
        on_reject(reason_code, detail, payload_bytes)
        return
    except TypeError:
        pass
    try:
        on_reject(reason_code, detail)
        return
    except TypeError:
        pass
    try:
        on_reject(reason_code)
    except Exception:  # noqa: BLE001 - callback must not kill the stream parser
        pass


def _iter_bounded_lines(lines, max_line_bytes, on_reject):
    """Yield bounded physical lines, reporting oversize lines without content."""
    if hasattr(lines, "readline"):
        while True:
            try:
                chunk = lines.readline(max_line_bytes + 1)
            except TypeError:
                chunk = lines.readline()
            if chunk == b"" or chunk == "":
                return
            if isinstance(chunk, bytes):
                size = len(chunk)
                complete = chunk.endswith(b"\n")
            else:
                text = str(chunk)
                size = len(text.encode("utf-8", errors="replace"))
                complete = text.endswith("\n")
            if size > max_line_bytes and not complete:
                total = size
                while True:
                    try:
                        more = lines.readline(max_line_bytes + 1)
                    except TypeError:
                        more = lines.readline()
                    if more == b"" or more == "":
                        break
                    if isinstance(more, bytes):
                        total += len(more)
                        if more.endswith(b"\n"):
                            break
                    else:
                        total += len(str(more).encode("utf-8", errors="replace"))
                        if str(more).endswith("\n"):
                            break
                _notify_reject(
                    on_reject,
                    "oversize_stream_line",
                    "stream line exceeds bounded read limit",
                    total,
                )
                continue
            if size > max_line_bytes:
                _notify_reject(
                    on_reject,
                    "oversize_stream_line",
                    "stream line exceeds bounded read limit",
                    size,
                )
                continue
            yield chunk
        return
    for raw in lines:
        if isinstance(raw, bytes):
            size = len(raw)
        else:
            size = len(str(raw).encode("utf-8", errors="replace"))
        if size > max_line_bytes:
            _notify_reject(
                on_reject,
                "oversize_stream_line",
                "stream line exceeds bounded read limit",
                size,
            )
            continue
        yield raw


def iter_stream_events(lines, *, max_line_bytes=None, on_reject=None):
    """Yield JSON objects from an SSE or newline-delimited Activity stream.

    Lines are read with a hard byte bound; malformed or oversized lines are
    skipped and, when ``on_reject`` is given, reported as
    ``on_reject(reason_code, detail, payload_bytes)`` without raw content.
    Consecutive malformed Activity post events log one bounded warning
    (event type and top-level key names only, never raw content) per streak.
    """
    limit = (
        _stream_max_line_bytes()
        if max_line_bytes is None
        else max(1024, min(int(max_line_bytes), 4 * 1024 * 1024))
    )
    tracker = MalformedStreamEventTracker()
    for raw in _iter_bounded_lines(lines, limit, on_reject):
        line = raw.decode("utf-8", errors="replace").strip() if isinstance(raw, bytes) else str(raw).strip()
        if not line or line.startswith(":"):
            continue
        if line.startswith("data:"):
            line = line[5:].strip()
            if line in ("", "[DONE]"):
                continue
        try:
            event = json.loads(line)
        except ValueError:
            tracker.record_malformed(None)
            raw_bytes = len(line.encode("utf-8", errors="replace"))
            _notify_reject(
                on_reject,
                "invalid_json",
                "stream line is not valid JSON",
                raw_bytes,
            )
            continue
        if stream_event_parse_ok(event):
            tracker.record_valid()
        else:
            tracker.record_malformed(event)
        yield event


def flatten_includes(includes):
    """Return flat users/tweets/media lists from an Activity includes object."""
    if not isinstance(includes, dict):
        return {"users": [], "tweets": [], "media": []}

    def _clean(items):
        out = []
        for item in items or []:
            record = _record(item)
            if record:
                out.append(record)
        return out

    return {
        "users": _clean(includes.get("users")),
        "tweets": _clean(includes.get("tweets")),
        "media": _clean(includes.get("media")),
    }


def event_mentions_data(event):
    """Convert one Activity event into the mentions-API payload shape."""
    data = {}
    if isinstance(event, dict):
        nested = event.get("data")
        data = nested if isinstance(nested, dict) else event
    payload = data.get("payload")
    payload = payload if isinstance(payload, dict) else {}
    return {
        "data": [payload],
        "includes": flatten_includes(data.get("includes")),
    }


def _abstain_event_result(norm, cfg):
    return {
        "handled": False,
        "reason": "abstained",
        "abstained": True,
        "to": norm["author_username"],
        "in_reply_to": norm["tweet_id"],
        "dry_run": cfg["dry_run"],
        "posted": False,
        "est_cost_usd": 0.0,
    }


def _abstain_conflict_result(store, tweet_id):
    status = store.reply_status(str(tweet_id or ""))
    return {
        "handled": False,
        "reason": "already replied" if status == "already_replied" else "already claimed",
    }


def _record(entry):
    """Accept both a flat object and the wrapped {"data": {...}} form."""
    if not isinstance(entry, dict):
        return {}
    inner = entry.get("data")
    return inner if isinstance(inner, dict) else entry


def normalize_event(event):
    """Flatten an X Activity API event into the fields we act on.

    Documented envelope: data.{event_type,event_uuid,payload,includes}. The
    event's Post is `payload`; `includes.users` is best-effort display data.
    Admission uses the immutable numeric author_id, so a valid event whose
    author was not expanded still admits on ID (with an empty username); an
    event without a numeric author_id is refused. `includes.tweets` may carry
    the related parent post; it is used only as reply context, never as the
    event Post.
    """
    data = {}
    if isinstance(event, dict):
        nested = event.get("data")
        data = nested if isinstance(nested, dict) else event
    included = data.get("includes")
    includes = included if isinstance(included, dict) else {}
    event_payload = data.get("payload")
    payload = event_payload if isinstance(event_payload, dict) else {}
    users_by_id = {}
    for entry in includes.get("users") or []:
        user = _record(entry)
        if user.get("id") is not None:
            users_by_id[str(user["id"])] = user
    tweets_by_id = {}
    for entry in includes.get("tweets") or []:
        tweet = _record(entry)
        if tweet.get("id") is not None:
            tweets_by_id[str(tweet["id"])] = tweet
    author_id = xbot_identity.normalize_user_id(payload.get("author_id"))
    author = users_by_id.get(author_id) or {}
    parent = {}
    for ref in payload.get("referenced_tweets") or []:
        if isinstance(ref, dict) and ref.get("type") == "replied_to":
            parent = tweets_by_id.get(str(ref.get("id"))) or {}
            if parent:
                break
    if not parent and len(tweets_by_id) == 1:
        parent = next(iter(tweets_by_id.values()))
    parent_author_id = str(parent.get("author_id") or "")
    parent_author = users_by_id.get(parent_author_id) or {}
    media_map = xbot_worker._media_map(includes)
    media = xbot_worker._tweet_media(payload, media_map, 4)
    return {
        "event_type": data.get("event_type", "") or "",
        "event_uuid": str(data.get("event_uuid") or ""),
        "tweet_id": str(payload.get("id") or ""),
        "author_id": author_id,
        "author_username": str(author.get("username") or ""),
        "author_name": str(author.get("name") or ""),
        "text": xbot_xapi.tweet_text(payload),
        "entities": xbot_xapi.tweet_entities(payload),
        "note_tweet": payload.get("note_tweet"),
        "tweet": payload,
        "conversation_id": str(payload.get("conversation_id") or payload.get("id") or ""),
        "included_tweets": tweets_by_id,
        "includes": flatten_includes(included),
        "parent_tweet_id": str(parent.get("id") or ""),
        "parent_author": str(parent_author.get("username") or ""),
        "parent_text": xbot_xapi.tweet_text(parent),
        "parent_tweet": parent,
        "media_map": media_map,
        "media": media,
        "raw": event,
    }


def is_actionable(norm, cfg, profile_home=None):
    if norm["event_type"] not in ACTIONABLE_TYPES:
        return False, "event type not actionable"
    if not norm["tweet_id"]:
        return False, "event has no post id"
    author_id = xbot_identity.normalize_user_id(norm.get("author_id"))
    if not author_id:
        return False, "event has no author id"
    moderation = xbot_moderation.moderate_inbound_for_config(
        norm.get("text") or "", cfg, profile_home=profile_home
    )
    if moderation["blocked"]:
        return False, moderation["reason"]
    allowed_ids = xbot_allowlist.allowlist_ids(cfg)
    if author_id not in allowed_ids:
        return False, "author not allowlisted"
    return True, "ok"


def _capture_generation(cfg, store):
    if isinstance(cfg, dict) and "allowlist_generation" in cfg:
        try:
            return int(cfg.get("allowlist_generation") or 0)
        except (TypeError, ValueError):
            return 0
    try:
        return int(store.get_allowlist_generation())
    except Exception:  # noqa: BLE001 - fail closed at recheck
        return -1


def _check_generation(store, generation):
    try:
        current = int(store.get_allowlist_generation())
    except Exception:  # noqa: BLE001 - fail closed at recheck
        return False
    return current == int(generation)


def approval_candidates(
    cfg, store, data, bot_username="", event_uuid="", *, profile_home=None, now=None, ledger=None
):
    """Resolved non-allowlisted mentions eligible for a durable pending observation.

    Never touches counters, state or X; the caller submits them through the broker.
    """
    included = data.get("includes") or {}
    users = {
        str(u.get("id")): u
        for u in included.get("users", []) or []
        if isinstance(u, dict) and u.get("id") is not None
    }
    allowed = set(xbot_allowlist.allowlist_ids(cfg))
    bot_id, bot = _bot_identity_for(bot_username)
    bot_id = _resolve_bot_id_for(bot_id, profile_home, cfg)
    included_tweets = {
        str(t.get("id")): t
        for t in included.get("tweets", []) or []
        if isinstance(t, dict) and t.get("id") is not None
    }
    out = []
    for tweet in sorted(data.get("data") or [], key=lambda t: int(t["id"])):
        tid = str(tweet.get("id") or "")
        if not tid:
            continue
        author_id = xbot_identity.normalize_user_id(tweet.get("author_id"))
        if not author_id:
            continue
        uname = str((users.get(author_id) or {}).get("username") or "").lower().lstrip("@")
        if (bot and uname == bot) or (bot_id and author_id == bot_id):
            continue
        optout = xbot_optout.evaluate_suppression(
            text=xbot_xapi.tweet_text(tweet),
            author_username=uname,
            author_id=author_id,
            tweet_id=tid,
            conversation_id=str(tweet.get("conversation_id") or tid),
            profile_home=profile_home,
            ledger=ledger,
            now=now,
            record=not bool((cfg or {}).get("dry_run")),
        )
        if optout.get("blocked"):
            continue
        # Dedupe before the owner-thread check so an already handled mention
        # never costs a thread-root lookup or a duplicate approval request.
        if store.is_taken(tid):
            continue
        allowlisted_author = author_id in allowed
        moderation = xbot_moderation.moderate_inbound_for_config(
            xbot_xapi.tweet_text(tweet), cfg, profile_home=profile_home
        )
        if moderation["blocked"]:
            continue
        if not bool((cfg or {}).get("dry_run")):
            summon_ok, summon = xbot_summon.enforce_for_reply(
                tweet,
                included_tweets=included_tweets,
                users=users,
                bot_id=bot_id or None,
            )
            if not summon_ok:
                xbot_summon.record_rejection(
                    store, summon, tweet_id=tid, path="approval_candidate"
                )
                log.info(
                    "xbot approval candidate skipped %s: %s",
                    tid,
                    xbot_summon.log_rejection(
                        summon, tweet_id=tid, path="approval_candidate"
                    ),
                )
                continue
        try:
            owner_ok, owner_reason = xbot_worker.owner_thread_check(
                tweet, cfg, included_tweets, users=users
            )
        except Exception as exc:  # noqa: BLE001 - fail closed into override request
            owner_ok, owner_reason = False, f"owner-thread check failed: {exc}"
        if allowlisted_author and owner_ok:
            continue
        override_scope = None
        approval_reason = "non_allowlisted_mention"
        if not owner_ok:
            approval_reason = "third_party_thread_override"
            override_scope = xbot_approval.owner_override_scope(
                tweet,
                author_id=author_id,
                author_username=uname,
                author_allowlisted=allowlisted_author,
                reason=owner_reason,
            )
        out.append(
            {
                "tweet_id": tid,
                "author_id": author_id,
                "author_username": uname,
                "text": xbot_xapi.tweet_text(tweet),
                "conversation_id": str(tweet.get("conversation_id") or tid),
                "approval_reason": approval_reason,
                "override_scope": override_scope,
                "event_uuid": str(event_uuid or ""),
                "tweet": tweet,
                "included_tweets": included_tweets,
                "users": users,
            }
        )
    return out


@xbot_rate_limit.scoped_profile_kwarg("profile_home")
def handle_event(
    norm,
    cfg,
    *,
    bot_username="",
    settings=None,
    broker=None,
    profile_home=None,
    store=None,
    now=None,
    ledger=None,
    deliver=True,
):
    """Decide and (unless dry run / deliver=False) reply. Returns a result dict."""
    if profile_home is None:
        profile_home = xbot_settings.default_profile_home()
    if store is None:
        store = xbot_store.open_store(
            profile_home=profile_home, settings=settings
        )
    with xbot_quoted.cycle_scope():
        return _handle_event_store(
            norm,
            cfg,
            store=store,
            bot_username=bot_username,
            settings=settings,
            broker=broker,
            profile_home=profile_home,
            now=now,
            ledger=ledger,
            deliver=deliver,
        )


def _handle_event_store(
    norm,
    cfg,
    *,
    store,
    bot_username="",
    settings=None,
    broker=None,
    profile_home=None,
    now=None,
    ledger=None,
    deliver=True,
):
    bot_id, bot = _bot_identity_for(bot_username)
    bot_id = _resolve_bot_id_for(
        bot_id, profile_home or getattr(store, "profile_home", None), cfg
    )
    if norm.get("event_type") not in ACTIONABLE_TYPES:
        return {"handled": False, "reason": "event type not actionable"}
    if not norm.get("tweet_id"):
        return {"handled": False, "reason": "event has no post id"}
    norm["author_id"] = xbot_identity.normalize_user_id(norm.get("author_id"))
    if not norm["author_id"]:
        return {"handled": False, "reason": "event has no author id"}
    xbot_allowlist.observe_handle_drift(
        store,
        norm["author_id"],
        norm.get("author_username") or "",
        now=now,
    )
    admission_generation = _capture_generation(cfg, store)
    optout = xbot_optout.evaluate_suppression(
        text=norm.get("text") or "",
        author_username=norm.get("author_username") or "",
        author_id=norm.get("author_id") or "",
        tweet_id=norm.get("tweet_id") or "",
        conversation_id=norm.get("conversation_id") or "",
        profile_home=profile_home,
        ledger=ledger,
        now=now,
        record=not bool(cfg.get("dry_run")),
    )
    if optout.get("blocked"):
        return {
            "handled": False,
            "reason": str(optout.get("reason") or "opt-out blocked"),
            "gate_rejected": True,
            "optout_code": str(optout.get("code") or ""),
        }
    ok, reason = is_actionable(norm, cfg, profile_home=profile_home)
    norm_users = {
        str(user.get("id")): user
        for user in ((norm.get("includes") or {}).get("users") or [])
        if isinstance(user, dict) and user.get("id") is not None
    }

    def _pending_result(res):
        if res.get("created"):
            return {
                "handled": False,
                "reason": "pending approval",
                "approval_request_id": (res.get("request") or {}).get("request_id"),
            }
        if res.get("reason") != "duplicate":
            return None
        try:
            store = broker or xbot_approval.ApprovalBroker(
                settings=settings, profile_home=profile_home
            )
            active_id = store.active_reply_request_id(norm.get("tweet_id") or "")
        except Exception as exc:  # noqa: BLE001 - conservative pending on lookup failure
            log.warning(
                "xbot approval active reply lookup failed for %s: %s",
                norm.get("tweet_id") or "",
                xbot_approval.safe_error(exc),
            )
            return {
                "handled": False,
                "reason": "pending approval",
                "approval_request_id": None,
            }
        if active_id:
            return {
                "handled": False,
                "reason": "pending approval",
                "approval_request_id": active_id,
            }
        return None

    def _gate_rejected_event_result(res):
        """Propagate structured rejection reasons without misreporting them as summon failures."""
        res = res if isinstance(res, dict) else {}
        summon = res.get("summon")
        if not isinstance(summon, dict):
            out = {
                "handled": False,
                "reason": str(res.get("reason") or "gate_rejected"),
                "gate_rejected": True,
            }
            for key in ("optout_code", "summon_code", "summon_detail", "guidance"):
                if res.get(key):
                    out[key] = str(res.get(key))
            if "transient" in res:
                out["transient"] = bool(res.get("transient"))
            return out
        return {
            "handled": False,
            "reason": xbot_summon.gate_error(summon),
            "gate_rejected": True,
            "summon_code": str(summon.get("code") or ""),
            "summon_detail": str(summon.get("detail") or ""),
            "transient": bool(summon.get("transient")),
            "guidance": xbot_summon.GUIDANCE,
        }

    def _submit_event_override(uname, owner_ok, owner_reason):
        if not cfg.get("dry_run"):
            summon_ok, summon = xbot_summon.enforce_for_reply(
                norm.get("tweet") or {},
                included_tweets=norm.get("included_tweets") or {},
                users=norm_users,
                bot_id=bot_id or None,
            )
            if not summon_ok:
                xbot_summon.record_rejection(
                    store,
                    summon,
                    tweet_id=norm.get("tweet_id") or "",
                    path="event_override",
                )
                return {
                    "created": False,
                    "reason": str(summon.get("code") or xbot_summon.CODE_FAILED),
                    "gate_rejected": True,
                    "summon": summon,
                }
        override_scope = None
        approval_reason = "non_allowlisted_mention"
        allowlisted_author = (
            str(norm.get("author_id") or "")
            in xbot_allowlist.allowlist_ids(cfg)
        )
        if not owner_ok:
            approval_reason = "third_party_thread_override"
            override_scope = xbot_approval.owner_override_scope(
                norm.get("tweet") or {"id": norm.get("tweet_id"), "conversation_id": norm.get("conversation_id") or norm.get("tweet_id")},
                author_id=norm.get("author_id") or "",
                author_username=uname,
                author_allowlisted=allowlisted_author,
                reason=owner_reason,
            )
        return xbot_approval.submit_reply_request(
            tweet_id=norm["tweet_id"],
            event_uuid=norm.get("event_uuid") or "",
            author_id=norm.get("author_id") or "",
            author_username=uname,
            text=norm.get("text") or "",
            conversation_id=norm.get("conversation_id") or "",
            trigger="event",
            cfg=cfg,
            settings=settings,
            broker=broker,
            profile_home=profile_home,
            approval_reason=approval_reason,
            override_scope=override_scope,
            moderation_checked=True,
            allowlist_generation=admission_generation,
            tweet=norm.get("tweet") or {},
            included_tweets=norm.get("included_tweets") or {},
            users=norm_users,
            bot_id=bot_id or None,
        )

    if not ok:
        if reason == "author not allowlisted" and xbot_allowlist.allowlist_ids(cfg) and norm.get("tweet_id"):
            uname = str(norm.get("author_username") or "").strip().lower().lstrip("@")
            if (bot and uname == bot) or (
                bot_id and str(norm.get("author_id") or "") == bot_id
            ):
                return {"handled": False, "reason": "self-mention"}
            if norm.get("event_uuid") and (
                store.has_event(norm["event_uuid"])
                or (cfg.get("dry_run") and store.has_event(norm["event_uuid"], dry_run=True))
            ):
                return {"handled": False, "reason": "duplicate event"}
            status = store.reply_status(norm["tweet_id"])
            if status:
                return {
                    "handled": False,
                    "reason": "already replied"
                    if status == "already_replied"
                    else "already claimed",
                }
            try:
                owner_ok, owner_reason = xbot_worker.owner_thread_check(
                    norm.get("tweet") or {},
                    cfg,
                    norm.get("included_tweets") or {},
                    users=norm_users,
                )
            except Exception as exc:  # noqa: BLE001
                owner_ok, owner_reason = False, f"owner-thread check failed: {exc}"
            res = _submit_event_override(uname, owner_ok, owner_reason)
            pending_result = _pending_result(res)
            if pending_result is not None:
                return pending_result
            if res.get("gate_rejected"):
                return _gate_rejected_event_result(res)
        return {"handled": False, "reason": reason}

    uname = str(norm.get("author_username") or "").strip().lower().lstrip("@")
    author_id = str(norm.get("author_id") or "")
    if (bot and uname == bot) or (
        bot_id and author_id == bot_id
    ):
        return {"handled": False, "reason": "self-mention"}
    if norm.get("event_uuid") and (
        store.has_event(norm["event_uuid"])
        or (cfg.get("dry_run") and store.has_event(norm["event_uuid"], dry_run=True))
    ):
        return {"handled": False, "reason": "duplicate event"}
    status = store.reply_status(norm["tweet_id"])
    if status:
        return {
            "handled": False,
            "reason": "already replied"
            if status == "already_replied"
            else "already claimed",
        }
    if not cfg["dry_run"]:
        summon_ok, summon = xbot_summon.enforce_for_reply(
            norm.get("tweet") or {},
            included_tweets=norm.get("included_tweets") or {},
            users=norm_users,
            bot_id=bot_id or None,
        )
        if not summon_ok:
            xbot_summon.record_rejection(
                store,
                summon,
                tweet_id=norm.get("tweet_id") or "",
                path="event",
            )
            return {
                "handled": False,
                "reason": xbot_summon.gate_error(summon),
                "gate_rejected": True,
                "summon_code": str(summon.get("code") or ""),
                "summon_detail": str(summon.get("detail") or ""),
                "transient": bool(summon.get("transient")),
                "guidance": xbot_summon.GUIDANCE,
            }
    day = xbot_store.utc_day(store.now())
    if store.usage_count("reply", author_id, day) >= cfg["max_user_day"]:
        return {"handled": False, "reason": "per-user daily cap"}
    if store.usage_count("reply", "", day) >= cfg["max_day"]:
        return {"handled": False, "reason": "daily reply cap reached"}

    try:
        owner_ok, owner_reason = xbot_worker.owner_thread_check(
            norm.get("tweet") or {},
            cfg,
            norm.get("included_tweets") or {},
            users=norm_users,
        )
    except xbot_xapi.XApiError as exc:
        result = {"handled": False, "reason": f"owner thread check: {exc}"}
        decision = xbot_rate_limit.transient_error_decision(exc)
        if decision is not None:
            result["transient"] = bool(decision)
        return result
    if not owner_ok:
        uname = str(norm.get("author_username") or "").strip().lower().lstrip("@")
        res = _submit_event_override(uname, owner_ok, owner_reason)
        pending_result = _pending_result(res)
        if pending_result is not None:
            return pending_result
        if res.get("gate_rejected"):
            return _gate_rejected_event_result(res)
        return {"handled": False, "reason": owner_reason}

    try:
        thread = []
        if norm.get("parent_tweet_id"):
            try:
                thread, _ = xbot_worker.thread_from_parent(
                    norm.get("parent_tweet") or {},
                    norm.get("parent_author") or "",
                    cfg.get("parent_depth", 3),
                    norm.get("media_map") or {},
                )
            except xbot_xapi.XApiError as exc:
                result = {"handled": False, "reason": f"thread fetch: {exc}"}
                decision = xbot_rate_limit.transient_error_decision(exc)
                if decision is not None:
                    result["transient"] = bool(decision)
                return result
        media = list(norm.get("media") or [])
        for item in thread:
            media.extend(item.get("media") or [])
        quoted_ctx = None
        quoted_status = None
        quoted_reason = ""
        quoted_id = xbot_worker._quoted_id_for_context(norm.get("tweet") or {}, thread)
        if quoted_id:
            try:
                users = {
                    str(u.get("id")): u
                    for u in (norm.get("includes") or {}).get("users", []) or []
                    if isinstance(u, dict) and u.get("id") is not None
                }
                media_map = dict(norm.get("media_map") or {})
                resolution = xbot_quoted.resolve_quoted(
                    quoted_id,
                    included_tweets=norm.get("included_tweets") or {},
                    users=users,
                    media_map=media_map,
                )
                quoted_status = resolution.status
                quoted_reason = resolution.reason
                if not resolution.ok:
                    log.debug(
                        "xbot event quoted context: %s",
                        xbot_quoted.diagnostic_line(resolution),
                    )
                if resolution.media_map:
                    media_map = {**(media_map or {}), **resolution.media_map}
                if resolution.ok:
                    quoted_tweet = resolution.tweet
                    quoted_ctx = {
                        "tweet_id": str(quoted_tweet.get("id") or quoted_id),
                        "author": str(resolution.author or "").strip().lower().lstrip("@"),
                        "text": xbot_xapi.tweet_text(quoted_tweet),
                        "media": xbot_worker._tweet_media(
                            quoted_tweet, media_map, cfg.get("max_images", 2)
                        ),
                    }
                    media.extend(quoted_ctx["media"])
            except Exception as exc:  # noqa: BLE001 - quoted context is best effort
                quoted_ctx = None
                quoted_status = xbot_quoted.STATUS_MISSING
                quoted_reason = "malformed_payload"
                log.debug(
                    "xbot event quoted context failed: %s",
                    xbot_approval.safe_error(exc, xbot_quoted.MAX_REASON_CHARS),
                )
        media = media[: cfg.get("max_images", 2)]
        owner_config = xbot_settings.PluginConfig(
            settings=settings, profile_home=profile_home
        ).owner_identity_cfg()
        author_identity = xbot_identity.classify_author(
            user_id=norm.get("author_id") or "",
            handle=norm.get("author_username") or "",
            display_name=norm.get("author_name") or "",
            allowlisted=True,
            approval_override="none",
            owner_config=owner_config,
            verified=True,
        )
        xbot_identity.log_author_identity(
            author_identity, log, tweet_id=norm["tweet_id"]
        )
        provenance_entries = []
        try:
            tweet_ctx = norm.get("tweet") if isinstance(norm.get("tweet"), dict) else {}
            if norm.get("conversation_id") and not tweet_ctx.get("conversation_id"):
                tweet_ctx = {**tweet_ctx, "conversation_id": norm["conversation_id"]}
            provenance_entries = store.lookup_provenance(
                xbot_provenance.collect_candidate_ids(
                    tweet_ctx,
                    thread,
                    quoted_id=(quoted_ctx or {}).get("tweet_id") or quoted_id or None,
                    extra=(norm.get("parent_tweet_id"), norm.get("tweet_id")),
                )
            )
        except Exception:  # noqa: BLE001 - provenance is best-effort context
            provenance_entries = []
        draft = xbot_worker.generate_reply(
            norm["text"],
            norm.get("author_username") or "",
            thread=thread,
            media=media,
            quoted=quoted_ctx,
            author_id=norm.get("author_id") or "",
            author_display_name=norm.get("author_name") or "",
            allowlisted=True,
            approval_override="none",
            owner_config=owner_config,
            provenance_entries=provenance_entries,
            quoted_status=quoted_status,
            quoted_reason=quoted_reason,
            signature=xbot_reply_length.resolve_signature(
                cfg, profile_home=profile_home
            ),
        )
    except RuntimeError as exc:
        return {"handled": False, "reason": str(exc)}
    if not draft:
        return {"handled": False, "reason": "llm not configured or returned empty"}
    if xbot_reply_length.is_abstain(draft):
        if not cfg["dry_run"]:
            if not store.record_abstain(
                norm["tweet_id"],
                author=uname,
                author_id=author_id,
                event_uuid=norm.get("event_uuid") or "",
                now=store.now(),
            ):
                return _abstain_conflict_result(store, norm["tweet_id"])
        return _abstain_event_result(norm, cfg)
    signature = xbot_reply_length.resolve_signature(
        cfg, profile_home=profile_home
    )
    text = xbot_worker.sanitize_public_reply(
        draft,
        xbot_allowlist.allowlist_handles(cfg),
        allow_urls=cfg.get("allow_urls", False),
        signature=signature,
    )
    if not text:
        return {"handled": False, "reason": "reply empty after sanitize"}
    if xbot_reply_length.is_abstain_reply(text, signature):
        if not cfg["dry_run"]:
            if not store.record_abstain(
                norm["tweet_id"],
                author=uname,
                event_uuid=norm.get("event_uuid") or "",
                now=store.now(),
            ):
                return _abstain_conflict_result(store, norm["tweet_id"])
        return _abstain_event_result(norm, cfg)
    optout_recheck = xbot_optout.evaluate_suppression(
        text=norm.get("text") or "",
        author_username=norm.get("author_username") or "",
        author_id=norm.get("author_id") or "",
        tweet_id=norm.get("tweet_id") or "",
        conversation_id=norm.get("conversation_id") or "",
        profile_home=profile_home,
        ledger=ledger,
        now=now,
        record=not bool(cfg.get("dry_run")),
    )
    if optout_recheck.get("blocked"):
        return {
            "handled": False,
            "reason": str(optout_recheck.get("reason") or "opt-out blocked"),
            "gate_rejected": True,
            "optout_code": str(optout_recheck.get("code") or ""),
        }

    result = {
        "handled": True,
        "to": norm.get("author_username") or "",
        "author_id": author_id,
        "in_reply_to": norm["tweet_id"],
        "text": text,
        "dry_run": cfg["dry_run"],
        "posted": False,
        "est_cost_usd": xbot_xapi.COSTS["post_create"],
        "quoted_status": quoted_status,
        "quoted_reason": quoted_reason,
    }
    if not cfg["dry_run"] and deliver:
        moderation = xbot_moderation.moderate_outbound(
            text, profile_home=profile_home
        )
        if moderation["blocked"]:
            return {"handled": False, "reason": moderation["reason"]}
        if not _check_generation(store, admission_generation):
            return {
                "handled": False,
                "reason": "allowlist changed; reply rejected",
                "gate_rejected": True,
            }
        eid = norm.get("event_uuid") or ""
        ok, claim_reason = store.ensure_send_claim(
            norm["tweet_id"],
            author=uname,
            author_id=author_id,
            event_uuid=eid,
            max_day=cfg.get("max_day"),
            max_user_day=cfg.get("max_user_day"),
            now=store.now(),
            allowlist_generation=admission_generation,
        )
        if not ok:
            if claim_reason == "allowlist_changed":
                return {
                    "handled": False,
                    "reason": "allowlist changed; reply rejected",
                    "gate_rejected": True,
                }
            if claim_reason == "author_not_allowlisted":
                return {
                    "handled": False,
                    "reason": "author not allowlisted",
                    "gate_rejected": True,
                }
            reason_map = {
                "already_claimed": "already claimed",
                "reply already in progress or attempted": "already claimed",
                "reply claimed by another path": "already claimed",
                "already replied to this mention": "already replied",
                "duplicate_event": "duplicate event",
                "daily_reply_cap": "daily reply cap reached",
                "daily reply cap reached": "daily reply cap reached",
                "per_user_reply_cap": "per-user daily cap",
                "per-user daily cap reached": "per-user daily cap",
            }
            return {
                "handled": False,
                "reason": reason_map.get(claim_reason, claim_reason),
            }
        if not _check_generation(store, admission_generation):
            try:
                store.fail_mention(
                    norm["tweet_id"],
                    now=store.now(),
                    error="allowlist changed",
                )
            except Exception:  # noqa: BLE001 - tombstone best effort
                pass
            return {
                "handled": False,
                "reason": "allowlist changed; reply rejected",
                "gate_rejected": True,
            }
        try:
            response = xbot_xapi.post_tweet(text, reply_to=norm["tweet_id"])
        except Exception as exc:  # noqa: BLE001 - classify pre-send vs attempted post
            detail = xbot_approval.format_error(exc)
            if xbot_rate_limit.pre_send_deferrable(exc):
                try:
                    store.release_claim(
                        norm["tweet_id"],
                        event_uuid=eid,
                        allow_send_started=True,
                        now=store.now(),
                    )
                except Exception:  # noqa: BLE001 - rollback best effort
                    pass
                return {
                    "handled": False,
                    "reason": f"post deferred: {detail}",
                    "transient": True,
                }
            try:
                store.fail_mention(norm["tweet_id"], now=store.now(), error=detail)
            except Exception:  # noqa: BLE001 - claim cleanup best effort
                pass
            return {"handled": False, "reason": f"post failed: {detail}"}
        data = response.get("data") if isinstance(response, dict) else None
        reply_id = str((data or {}).get("id") or "") if isinstance(data, dict) else ""
        if not reply_id:
            try:
                store.fail_mention(
                    norm["tweet_id"],
                    now=store.now(),
                    error="malformed response",
                )
            except Exception:  # noqa: BLE001 - claim cleanup best effort
                pass
            return {"handled": False, "reason": "post failed: malformed response"}
        result["posted"] = True
        xbot_moderation.record_posted_outbound(text, profile_home=profile_home)
        recorded = store.record_reply(
            norm["tweet_id"],
            author=uname,
            author_id=author_id,
            reply_id=reply_id,
            now=store.now(),
        )
        xbot_reply_notice.enqueue(
            store, recorded, norm["tweet_id"], xbot_reply_notice.confirmed_reply_id(response), settings=settings,
        )
    else:
        if cfg.get("dry_run") and norm.get("event_uuid"):
            store.remember_event(
                norm["event_uuid"], now=store.now(), dry_run=True
            )
        if not deliver:
            result["deliver_via_shared_sender"] = True
    return result
