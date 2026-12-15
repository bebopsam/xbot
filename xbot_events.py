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

import xbot_approval
import xbot_rate_limit
import xbot_settings
import xbot_store
import xbot_worker
import xbot_xapi

log = logging.getLogger("plugins.platforms.xbot.events")

ACTIONABLE_TYPES = ("post.mention.create", "post.reply.create")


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
    """
    limit = (
        _stream_max_line_bytes()
        if max_line_bytes is None
        else max(1024, min(int(max_line_bytes), 4 * 1024 * 1024))
    )
    for raw in _iter_bounded_lines(lines, limit, on_reject):
        line = raw.decode("utf-8", errors="replace").strip() if isinstance(raw, bytes) else str(raw).strip()
        if not line or line.startswith(":"):
            continue
        if line.startswith("data:"):
            line = line[5:].strip()
            if line in ("", "[DONE]"):
                continue
        try:
            yield json.loads(line)
        except ValueError:
            raw_bytes = len(line.encode("utf-8", errors="replace"))
            _notify_reject(
                on_reject,
                "invalid_json",
                "stream line is not valid JSON",
                raw_bytes,
            )
            continue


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


def _record(entry):
    """Accept both a flat object and the wrapped {"data": {...}} form."""
    if not isinstance(entry, dict):
        return {}
    inner = entry.get("data")
    return inner if isinstance(inner, dict) else entry


def normalize_event(event):
    """Flatten an X Activity API event into the fields we act on.

    Documented envelope: data.{event_type,event_uuid,payload,includes}. The
    event's Post is `payload`; `includes.users` is best-effort, so an event
    whose author was not expanded stays non-actionable (fail closed).
    `includes.tweets` may carry the related parent post; it is used only as
    reply context, never as the event Post.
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
    author_id = str(payload.get("author_id") or "")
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
        "text": payload.get("text") or "",
        "tweet": payload,
        "conversation_id": str(payload.get("conversation_id") or payload.get("id") or ""),
        "included_tweets": tweets_by_id,
        "includes": flatten_includes(included),
        "parent_tweet_id": str(parent.get("id") or ""),
        "parent_author": str(parent_author.get("username") or ""),
        "parent_text": parent.get("text") or "",
        "parent_tweet": parent,
        "media_map": media_map,
        "media": media,
        "raw": event,
    }


def is_actionable(norm, cfg):
    if norm["event_type"] not in ACTIONABLE_TYPES:
        return False, "event type not actionable"
    if not norm["tweet_id"]:
        return False, "event has no post id"
    if not norm["author_username"]:
        return False, "event has no author"
    if norm["author_username"].lower() not in cfg["allowlist"]:
        return False, "author not allowlisted"
    return True, "ok"


def approval_candidates(cfg, store, data, bot_username="", event_uuid=""):
    """Resolved non-allowlisted mentions eligible for a durable pending observation.

    Never touches counters, state or X; the caller submits them through the broker.
    """
    included = data.get("includes") or {}
    users = {
        str(u.get("id")): u
        for u in included.get("users", []) or []
        if isinstance(u, dict) and u.get("id") is not None
    }
    allowed = set(cfg.get("allowlist") or [])
    bot = str(bot_username or "").strip().lower().lstrip("@")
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
        author_id = str(tweet.get("author_id") or "")
        uname = str((users.get(author_id) or {}).get("username") or "").lower()
        if not uname:
            continue
        if bot and uname == bot:
            continue
        # Dedupe before the owner-thread check so an already handled mention
        # never costs a thread-root lookup or a duplicate approval request.
        if store.is_taken(tid):
            continue
        allowlisted_author = uname in allowed
        try:
            owner_ok, owner_reason = xbot_worker.owner_thread_check(
                tweet, cfg, included_tweets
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
                "text": tweet.get("text") or "",
                "conversation_id": str(tweet.get("conversation_id") or tid),
                "approval_reason": approval_reason,
                "override_scope": override_scope,
                "event_uuid": str(event_uuid or ""),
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
    deliver=True,
):
    """Decide and (unless dry run / deliver=False) reply. Returns a result dict."""
    if profile_home is None:
        profile_home = xbot_settings.default_profile_home()
    if store is None:
        store = xbot_store.open_store(
            profile_home=profile_home, settings=settings
        )
    return _handle_event_store(
        norm,
        cfg,
        store=store,
        bot_username=bot_username,
        settings=settings,
        broker=broker,
        profile_home=profile_home,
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
    deliver=True,
):
    ok, reason = is_actionable(norm, cfg)

    def _submit_event_override(uname, owner_ok, owner_reason):
        override_scope = None
        approval_reason = "non_allowlisted_mention"
        allowlisted_author = uname in set(cfg.get("allowlist") or [])
        if not owner_ok:
            approval_reason = "third_party_thread_override"
            override_scope = xbot_approval.owner_override_scope(
                norm.get("tweet")
                or {
                    "id": norm.get("tweet_id"),
                    "conversation_id": norm.get("conversation_id")
                    or norm.get("tweet_id"),
                },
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
        )

    if not ok:
        if (
            reason == "author not allowlisted"
            and cfg.get("allowlist")
            and norm.get("tweet_id")
        ):
            uname = str(norm.get("author_username") or "").lower()
            if bot_username and uname == str(bot_username).lower().lstrip("@"):
                return {"handled": False, "reason": "self-mention"}
            if norm.get("event_uuid") and store.has_event(norm["event_uuid"]):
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
                )
            except Exception as exc:  # noqa: BLE001
                owner_ok, owner_reason = (
                    False,
                    f"owner-thread check failed: {exc}",
                )
            res = _submit_event_override(uname, owner_ok, owner_reason)
            if res.get("created"):
                return {
                    "handled": False,
                    "reason": "pending approval",
                    "approval_request_id": (res.get("request") or {}).get(
                        "request_id"
                    ),
                }
        return {"handled": False, "reason": reason}

    uname = norm["author_username"].lower()
    if bot_username and uname == bot_username.lower():
        return {"handled": False, "reason": "self-mention"}
    if norm.get("event_uuid") and store.has_event(norm["event_uuid"]):
        return {"handled": False, "reason": "duplicate event"}
    status = store.reply_status(norm["tweet_id"])
    if status:
        return {
            "handled": False,
            "reason": "already replied"
            if status == "already_replied"
            else "already claimed",
        }
    day = xbot_store._utc_day(store.now())
    if store.usage_count("reply", uname, day) >= cfg["max_user_day"]:
        return {"handled": False, "reason": "per-user daily cap"}
    if store.usage_count("reply", "", day) >= cfg["max_day"]:
        return {"handled": False, "reason": "daily reply cap reached"}

    try:
        owner_ok, owner_reason = xbot_worker.owner_thread_check(
            norm.get("tweet") or {},
            cfg,
            norm.get("included_tweets") or {},
        )
    except xbot_xapi.XApiError as exc:
        return {"handled": False, "reason": f"owner thread check: {exc}"}
    if not owner_ok:
        res = _submit_event_override(uname, owner_ok, owner_reason)
        if res.get("created"):
            return {
                "handled": False,
                "reason": "pending approval",
                "approval_request_id": (res.get("request") or {}).get("request_id"),
            }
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
                return {"handled": False, "reason": f"thread fetch: {exc}"}
        media = list(norm.get("media") or [])
        for item in thread:
            media.extend(item.get("media") or [])
        quoted_ctx = None
        quoted_id = xbot_worker._quoted_id_for_context(norm.get("tweet") or {}, thread)
        if quoted_id:
            try:
                included_tweets = norm.get("included_tweets") or {}
                quoted_tweet = included_tweets.get(quoted_id)
                quoted_author = ""
                media_map = dict(norm.get("media_map") or {})
                if quoted_tweet:
                    users = {
                        str(u.get("id")): u
                        for u in (norm.get("includes") or {}).get("users", []) or []
                        if isinstance(u, dict) and u.get("id") is not None
                    }
                    quoted_author = (
                        users.get(str(quoted_tweet.get("author_id"))) or {}
                    ).get("username", "")
                else:
                    quoted_tweet, quoted_author, quoted_media = xbot_worker._fetch_tweet(
                        quoted_id
                    )
                    if quoted_media:
                        media_map.update(quoted_media)
                if quoted_tweet:
                    quoted_ctx = {
                        "tweet_id": str(quoted_tweet.get("id") or quoted_id),
                        "author": str(quoted_author or "").strip().lower().lstrip("@"),
                        "text": str(quoted_tweet.get("text") or ""),
                        "media": xbot_worker._tweet_media(
                            quoted_tweet, media_map, cfg.get("max_images", 2)
                        ),
                    }
                    media.extend(quoted_ctx["media"])
            except Exception as exc:  # noqa: BLE001 - quote context is best effort
                log.debug(
                    "xbot event quoted tweet lookup failed: %s",
                    xbot_approval.safe_error(exc),
                )
        media = media[: cfg.get("max_images", 2)]
        draft = xbot_worker.generate_reply(
            norm["text"],
            norm["author_username"],
            thread=thread,
            media=media,
            quoted=quoted_ctx,
        )
    except RuntimeError as exc:
        return {"handled": False, "reason": str(exc)}
    if not draft:
        return {"handled": False, "reason": "llm not configured or returned empty"}
    text = xbot_worker.sanitize_public_reply(
        draft,
        cfg["allowlist"],
        allow_urls=cfg.get("allow_urls", False),
    )
    if not text:
        return {"handled": False, "reason": "reply empty after sanitize"}

    result = {
        "handled": True,
        "to": norm["author_username"],
        "in_reply_to": norm["tweet_id"],
        "text": text,
        "dry_run": cfg["dry_run"],
        "posted": False,
        "est_cost_usd": xbot_xapi.COSTS["post_create"],
    }
    if not cfg["dry_run"] and deliver:
        claim = store.claim_mention(
            norm["tweet_id"],
            author=uname,
            event_uuid=norm.get("event_uuid") or "",
            max_day=cfg.get("max_day"),
            max_user_day=cfg.get("max_user_day"),
            now=store.now(),
        )
        if not claim.ok:
            reason_map = {
                "already_claimed": "already claimed",
                "duplicate_event": "duplicate event",
                "daily_reply_cap": "daily reply cap reached",
                "per_user_reply_cap": "per-user daily cap",
            }
            return {
                "handled": False,
                "reason": reason_map.get(claim.reason, claim.reason),
            }
        response = xbot_xapi.post_tweet(text, reply_to=norm["tweet_id"])
        result["posted"] = True
        reply_id = str(((response or {}).get("data") or {}).get("id") or "")
        store.record_reply(
            norm["tweet_id"],
            author=uname,
            reply_id=reply_id,
            now=store.now(),
        )
    elif not deliver:
        result["deliver_via_shared_sender"] = True
    return result
