"""xbot_events: normalize X Activity API events and act on actionable ones.

Shared by the stream consumer and the webhook receiver. An event is actionable
when it is a mention or a reply to the bot and the author is on the allowlist.
All side effects still route through the same dry-run and cap gates as the worker.
"""
from __future__ import annotations

import asyncio
import json
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_approvals
import xbot_state
import xbot_worker
import xbot_xapi

ACTIONABLE_TYPES = ("post.mention.create", "post.reply.create")
MAX_SEEN_EVENT_UUIDS = 5000


def iter_stream_events(lines):
    """Yield JSON objects from an SSE or newline-delimited Activity stream."""
    for raw in lines:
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


def remember_event_uuid(state, event_uuid):
    """Record one event UUID in the bounded dedupe window."""
    if not event_uuid:
        return
    seen = state.setdefault("seen_event_uuids", [])
    if event_uuid not in seen:
        seen.append(event_uuid)
    state["seen_event_uuids"] = seen[-MAX_SEEN_EVENT_UUIDS:]


def _record(entry):
    """Accept both a flat object and the wrapped {"data": {...}} form."""
    if not isinstance(entry, dict):
        return {}
    inner = entry.get("data")
    return inner if isinstance(inner, dict) else entry


def _user_record(entry):
    return _record(entry)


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


def is_approval_candidate(norm, cfg, bot_username=""):
    """True when a non-allowlisted event may become an approval request."""
    if norm.get("event_type") not in ACTIONABLE_TYPES:
        return False
    if not norm.get("tweet_id") or not norm.get("author_username"):
        return False
    if not cfg.get("approval_enabled") or cfg.get("dry_run"):
        return False
    allow = cfg.get("allowlist") or []
    if not allow:
        return False
    author = str(norm.get("author_username")).lower()
    bot = (bot_username or os.environ.get("XBOT_BOT_USERNAME", "")).strip().lstrip("@").lower()
    if bot and author == bot:
        return False
    return author not in allow


async def _event_no_push_delivery(channel, identity, request, prompt_text):
    return {"ok": False, "error": "no_live_transport"}


def _handle_approval_event(norm, cfg, state, approval_delivery=None):
    tweet_id = str(norm.get("tweet_id") or "")
    author = str(norm.get("author_username") or "").lower()
    event_uuid = str(norm.get("event_uuid") or "")
    if event_uuid and event_uuid in (state.get("seen_event_uuids") or []):
        return {"handled": False, "reason": "duplicate event"}
    if tweet_id in (state.get("replied_ids") or []):
        return {"handled": False, "reason": "already replied"}
    if tweet_id in (state.get("claims") or {}):
        return {"handled": False, "reason": "already in flight"}
    if state.get("per_user_day", {}).get(author, 0) >= cfg.get("max_user_day", 1):
        return {"handled": False, "reason": "per-user daily cap"}
    if state.get("counts", {}).get("replies", 0) >= cfg.get("max_day", 20):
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
        return {"handled": False, "reason": owner_reason}
    approval_cfg = cfg.get("approval_config")
    if not isinstance(approval_cfg, dict):
        approval_cfg = xbot_approvals.load_config()
    broker = xbot_approvals.ApprovalBroker(config=approval_cfg)
    mention = {
        "tweet_id": tweet_id,
        "event_uuid": event_uuid,
        "author_username": author,
        "author_id": str(norm.get("author_id") or ""),
        "conversation_id": str(norm.get("conversation_id") or tweet_id),
        "text": norm.get("text") or "",
        "source_trigger": "event",
    }
    result = broker.create_request(mention, config=approval_cfg)
    if not result.get("ok") or not result.get("created"):
        if result.get("duplicate"):
            return {"handled": False, "reason": "approval duplicate"}
        return {"handled": False, "reason": "approval unavailable"}
    request = result["request"]
    prompt = xbot_approvals.format_prompt(request)
    if callable(approval_delivery):
        try:
            outcome = approval_delivery(request, prompt)
            if asyncio.iscoroutine(outcome):
                try:
                    asyncio.get_running_loop()
                    outcome = None
                except RuntimeError:
                    outcome = asyncio.run(outcome)
            if isinstance(outcome, dict) and outcome.get("ok"):
                targets = list(approval_cfg.get("targets") or ())
                broker.mark_delivered(request["request_id"], targets or ["cli"])
            else:
                broker.fail_delivery(request["request_id"], "delivery_failed")
        except Exception:
            broker.fail_delivery(request["request_id"], "delivery_exception")
        return {"handled": False, "reason": "approval requested"}
    coordinator = xbot_approvals.ApprovalCoordinator(
        broker=broker, deliver_fn=_event_no_push_delivery, config=approval_cfg
    )
    try:
        try:
            asyncio.get_running_loop()
            broker.fail_delivery(request["request_id"], "event_no_transport")
            return {"handled": False, "reason": "approval delivery failed"}
        except RuntimeError:
            delivered = asyncio.run(coordinator.deliver(request, approval_cfg))
    except Exception:
        broker.fail_delivery(request["request_id"], "delivery_exception")
        return {"handled": False, "reason": "approval delivery failed"}
    if delivered.get("ok"):
        return {"handled": False, "reason": "approval requested"}
    return {"handled": False, "reason": "approval delivery failed"}


def handle_event(norm, cfg, state=None, bot_username="", approval_delivery=None):
    """Decide and (unless dry run) reply. Returns a result dict."""
    state = state if state is not None else xbot_state.load()
    ok, reason = is_actionable(norm, cfg)
    if not ok:
        if reason == "author not allowlisted" and is_approval_candidate(
            norm, cfg, bot_username=bot_username
        ):
            return _handle_approval_event(
                norm, cfg, state, approval_delivery=approval_delivery
            )
        return {"handled": False, "reason": reason}

    uname = norm["author_username"].lower()
    if bot_username and uname == bot_username.lower():
        return {"handled": False, "reason": "self-mention"}
    if norm["event_uuid"] and norm["event_uuid"] in state.get("seen_event_uuids", []):
        return {"handled": False, "reason": "duplicate event"}
    if norm["tweet_id"] in state.get("replied_ids", []):
        return {"handled": False, "reason": "already replied"}
    if state.get("per_user_day", {}).get(uname, 0) >= cfg["max_user_day"]:
        return {"handled": False, "reason": "per-user daily cap"}
    if state.get("counts", {}).get("replies", 0) >= cfg["max_day"]:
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
        media = media[: cfg.get("max_images", 2)]
        draft = xbot_worker.generate_reply(
            norm["text"],
            norm["author_username"],
            thread=thread,
            media=media,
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
    if not cfg["dry_run"]:
        xbot_xapi.post_tweet(text, reply_to=norm["tweet_id"])
        result["posted"] = True
        state.setdefault("replied_ids", []).append(norm["tweet_id"])
        state.setdefault("per_user_day", {})[uname] = state["per_user_day"].get(uname, 0) + 1
        state.setdefault("counts", {})["replies"] = state.get("counts", {}).get("replies", 0) + 1

    remember_event_uuid(state, norm["event_uuid"])
    xbot_state.save(state)
    return result
