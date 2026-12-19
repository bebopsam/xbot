"""xbot_summon: deterministic X reply-authorization (summon) preflight.

Self-serve X API accounts may only reply when the target post author summoned
the replying account: the bot authored the target, @mentioned the bot in the
target's base/legacy text (``entities.mentions``, not only
``note_tweet.entities.mentions``), or quoted a post authored by the bot.

The read and drafting paths keep preferring ``note_tweet`` (issue #120); this
module is the write-authorization boundary and never treats a tail-only
mention as permission. Every failure is bounded and carries a canonical code
so callers can audit/return a stable reason without echoing tweet content.
"""
from __future__ import annotations

import os

import xbot_identity
import xbot_quoted
import xbot_xapi

CODE_SUMMONED = "summoned"
CODE_NOT_SUMMONED = "reply_not_summoned"
CODE_FAILED = "summon_check_failed"

METHOD_BOT_AUTHOR = "bot_author"
METHOD_BASE_MENTION = "base_mention"
METHOD_BOT_QUOTE = "bot_quote"

GUIDANCE = (
    "X only authorizes this reply when the target post mentions the bot in "
    "its base text or quotes a bot post; ask the author to put the bot "
    "@mention in the base post or quote one of the bot's posts."
)

MAX_DETAIL_CHARS = 120
MAX_AUDIT_DETAIL_CHARS = 300


def _detail(value) -> str:
    text = str(value or "").strip()
    return text[:MAX_DETAIL_CHARS]


def _result(
    ok,
    code,
    method="",
    detail="",
    *,
    transient=False,
    quoted_id="",
    attempts=0,
):
    return {
        "ok": bool(ok),
        "code": code,
        "method": method,
        "detail": _detail(detail),
        "transient": bool(transient),
        "quoted_id": str(quoted_id or "")[:64],
        "attempts": int(attempts or 0),
        "guidance": "" if ok else GUIDANCE,
    }


def bot_identity():
    """Return (numeric id, lowercase handle) from environment at call time."""
    bot_id = xbot_identity.normalize_user_id(os.environ.get("XBOT_USER_ID", ""))
    bot_name = (
        str(os.environ.get("XBOT_BOT_USERNAME", "") or "").strip().lower().lstrip("@")
    )
    return bot_id, bot_name


def resolve_bot_id(profile_home=None, *, bot_id=None, allow_network=False):
    """Resolve the numeric bot id: explicit, env, or cached account.

    ``XBOT_USER_ID`` wins, then the profile-scoped rate-limit account cache
    that the poll/stream identity resolution populates (from ``/users/me``).
    Callers holding a fresh resolution may pass ``bot_id`` directly. With
    ``allow_network=True`` one official ``GET /2/users/me`` may populate the
    cache. Returns ``""`` when identity cannot be resolved so callers fail
    closed instead of falling back to a handle.
    """
    explicit = xbot_identity.normalize_user_id(bot_id)
    if explicit:
        return explicit
    env_id = xbot_identity.normalize_user_id(os.environ.get("XBOT_USER_ID", ""))
    if env_id:
        return env_id
    profile = profile_home
    try:
        import xbot_rate_limit

        if profile is None:
            profile = xbot_rate_limit.resolve_profile_home(None)
        cached = xbot_identity.normalize_user_id(
            xbot_rate_limit.cached_account_id(profile)
        )
        if cached:
            return cached
    except Exception:  # noqa: BLE001 - cache optional; fail closed below
        pass
    if not allow_network:
        return ""
    try:
        import xbot_outbound
        import xbot_rate_limit

        with xbot_rate_limit.profile_scope(profile):
            resolved = xbot_outbound.resolve_account_id(
                profile, allow_network=True
            )
        return xbot_identity.normalize_user_id(resolved)
    except Exception:  # noqa: BLE001 - resolution failure fails closed
        return ""


def _user_handle(user):
    if not isinstance(user, dict):
        return ""
    nested = user.get("data")
    if isinstance(nested, dict):
        user = nested
    for key in ("author_username", "username", "handle"):
        value = user.get(key)
        if isinstance(value, str) and value.strip():
            return value.strip().lower().lstrip("@")
    return ""


def _lookup_user(username_map, user_id):
    if not isinstance(username_map, dict):
        return {}
    user = username_map.get(str(user_id or ""))
    return user if isinstance(user, dict) else {}


def _identity_verdict(author_id, handle, bot_id, bot_name):
    """Return canonical detail code when identity evidence conflicts/missing."""
    author_id = xbot_identity.normalize_user_id(author_id)
    handle = str(handle or "").strip().lower().lstrip("@")
    bot_name = str(bot_name or "").strip().lower().lstrip("@")
    if not bot_id:
        return "bot_identity_unavailable"
    if not author_id:
        return "author_id_unavailable"
    if author_id != str(bot_id):
        return ""
    # Only compare handles when both sides are configured: XBOT_BOT_USERNAME
    # is optional (blank disables the self-mention guard), and a resolved
    # handle must never turn a numeric-id match into a mismatch.
    if bot_name and handle and handle != bot_name:
        return "bot_identity_mismatch"
    return ""


def _quoted_reference_id(tweet):
    if not isinstance(tweet, dict):
        return ""
    refs = tweet.get("referenced_tweets")
    if not isinstance(refs, list):
        return ""
    for ref in refs:
        if isinstance(ref, dict) and ref.get("type") == "quoted":
            rid = str(ref.get("id") or "").strip()
            if rid:
                return rid
    return ""


def check_target_summon(
    tweet,
    *,
    bot_id=None,
    bot_name=None,
    included_tweets=None,
    users=None,
    fetch=None,
):
    """Evaluate the summon rule for one reply target; never raises.

    ``bot_id`` defaults to ``XBOT_USER_ID`` at call time. A numeric id is
    required: handle-only configuration fails closed.
    """
    env_id, env_name = bot_identity()
    bot_id = xbot_identity.normalize_user_id(
        env_id if bot_id is None else str(bot_id or "")
    )
    bot_name = (
        env_name
        if bot_name is None
        else str(bot_name or "").strip().lower().lstrip("@")
    )
    if not isinstance(tweet, dict) or not tweet:
        return _result(False, CODE_FAILED, detail="malformed_payload")
    target_id = str(tweet.get("id") or "").strip()
    if not target_id:
        return _result(False, CODE_FAILED, detail="malformed_payload")
    if not bot_id:
        return _result(False, CODE_FAILED, detail="bot_identity_unavailable")
    users_map = users if isinstance(users, dict) else {}
    included = included_tweets if isinstance(included_tweets, dict) else {}

    # 1) Target authored by the configured bot account.
    author_id = xbot_identity.normalize_user_id(tweet.get("author_id"))
    if author_id:
        handle = _user_handle(_lookup_user(users_map, author_id))
        if author_id == bot_id:
            verdict = _identity_verdict(author_id, handle, bot_id, bot_name)
            if verdict:
                return _result(False, CODE_FAILED, detail=verdict)
            return _result(True, CODE_SUMMONED, METHOD_BOT_AUTHOR)
        # Another account carrying the bot handle is an identity conflict.
        if bot_name and handle == bot_name:
            return _result(False, CODE_FAILED, detail="bot_identity_mismatch")
    elif bot_name:
        # No author id: cannot verify; fall through to other evidence only if
        # they independently prove summon (base mention/quote verification
        # would still require numeric ids).
        pass

    # 2) Bot mentioned in the base/legacy entities only (never note_tweet).
    base_entities = xbot_xapi.tweet_base_entities(tweet)
    mentions = base_entities.get("mentions")
    if isinstance(mentions, list):
        for mention in mentions:
            if not isinstance(mention, dict):
                continue
            mention_id = xbot_identity.normalize_user_id(mention.get("id"))
            mention_handle = (
                str(mention.get("username") or "").strip().lower().lstrip("@")
            )
            if bot_id and mention_id == bot_id:
                if (
                    bot_name
                    and mention_handle
                    and mention_handle != bot_name
                ):
                    return _result(
                        False, CODE_FAILED, detail="bot_identity_mismatch"
                    )
                return _result(True, CODE_SUMMONED, METHOD_BASE_MENTION)
            if (
                bot_name
                and mention_handle == bot_name
                and mention_id
                and mention_id != bot_id
            ):
                return _result(
                    False, CODE_FAILED, detail="bot_identity_mismatch"
                )
            if bot_name and mention_handle == bot_name and not mention_id:
                # Handle-only mention evidence is mutable; a numeric id is
                # required before it can authorize a write.
                return _result(
                    False, CODE_FAILED, detail="bot_identity_unverified"
                )
    # A missing entities key means "no base mention" (X omits entities when a
    # post has none). Never scan raw text for handles: text is untrusted and
    # can contain look-alike URLs or spoofed @handles.

    # 3) Target quotes a post authored by the bot (verified author).
    quoted_id = _quoted_reference_id(tweet)
    if not quoted_id:
        return _result(False, CODE_NOT_SUMMONED, detail="no_base_mention_or_quote")
    resolution = None
    try:
        resolution = xbot_quoted.resolve_quoted(
            quoted_id,
            included_tweets=included,
            users=users_map,
            fetch=fetch,
        )
    except Exception:  # noqa: BLE001 - classification never leaks raw errors
        resolution = None
    if resolution is None or not getattr(resolution, "ok", False):
        detail = "quote_unresolved"
        transient = False
        attempts = 0
        if resolution is not None:
            raw_reason = str(getattr(resolution, "reason", "") or "")
            detail = xbot_approval_detail(raw_reason)
            status = str(getattr(resolution, "status", "") or "")
            # Only genuinely retryable outcomes propagate ``transient``: the
            # resolver appends ``_after_retry`` when a retryable failure
            # exhausted its attempts; deterministic 4xx/malformed/missing
            # credential failures must stay terminal so dispatch cannot loop.
            transient = (
                status == xbot_quoted.STATUS_TIMEOUT
                or raw_reason.lower().endswith("_after_retry")
            )
            attempts = int(getattr(resolution, "attempts", 0) or 0)
        return _result(
            False,
            CODE_FAILED,
            detail=detail or "quote_unresolved",
            transient=transient,
            quoted_id=quoted_id,
            attempts=attempts,
        )
    quoted_tweet = resolution.tweet if isinstance(resolution.tweet, dict) else {}
    quoted_author_id = xbot_identity.normalize_user_id(
        quoted_tweet.get("author_id")
    )
    quoted_handle = str(resolution.author or "").strip().lower().lstrip("@")
    if not quoted_author_id or (
        str(quoted_tweet.get("id") or "") and str(quoted_tweet.get("id")) != quoted_id
    ):
        return _result(
            False,
            CODE_FAILED,
            detail="quote_author_unverified",
            quoted_id=quoted_id,
            attempts=int(getattr(resolution, "attempts", 0) or 0),
        )
    verdict = _identity_verdict(quoted_author_id, quoted_handle, bot_id, bot_name)
    if not verdict and quoted_author_id == bot_id:
        return _result(
            True,
            CODE_SUMMONED,
            METHOD_BOT_QUOTE,
            quoted_id=quoted_id,
            attempts=int(getattr(resolution, "attempts", 0) or 0),
        )
    if verdict:
        return _result(
            False,
            CODE_FAILED,
            detail=verdict,
            quoted_id=quoted_id,
            attempts=int(getattr(resolution, "attempts", 0) or 0),
        )
    return _result(
        False,
        CODE_NOT_SUMMONED,
        detail="quote_author_is_not_bot",
        quoted_id=quoted_id,
        attempts=int(getattr(resolution, "attempts", 0) or 0),
    )


def xbot_approval_detail(reason):
    """Canonical bounded detail for quote-resolution failures."""
    text = str(reason or "").strip().lower()
    text = "".join(ch if ch.isalnum() or ch == "_" else "_" for ch in text)
    return text[:MAX_DETAIL_CHARS] or "quote_unresolved"


def enforce_for_reply(
    tweet,
    *,
    included_tweets=None,
    users=None,
    fetch=None,
    bot_id=None,
    bot_name=None,
):
    """Evaluate the summon rule for an integration reply path.

    Returns ``(ok, result)``. Always evaluates; there is no legacy bypass or
    raw-text fallback at this write-authorization boundary.
    """
    result = check_target_summon(
        tweet,
        bot_id=bot_id,
        bot_name=bot_name,
        included_tweets=included_tweets,
        users=users,
        fetch=fetch,
    )
    return bool(result.get("ok")), result



def rejection_result(result):
    """Bounded operator/audit fields for a failed preflight."""
    res = result if isinstance(result, dict) else {}
    return {
        "ok": False,
        "status": "rejected",
        "reason": str(res.get("code") or CODE_FAILED)[:64],
        "summon_code": str(res.get("code") or CODE_FAILED)[:64],
        "summon_detail": _detail(res.get("detail")),
        "summon_method": str(res.get("method") or "")[:32],
        "transient": bool(res.get("transient")),
        "guidance": GUIDANCE,
    }


def gate_error(res) -> str:
    """Compact bounded gate error string for dispatch/review records."""
    res = res if isinstance(res, dict) else {}
    code = str(res.get("code") or CODE_FAILED)[:64]
    detail = _detail(res.get("detail")).replace("_", " ")
    return f"{code}: {detail}" if detail else code


def record_rejection(store, result, *, tweet_id="", path="") -> bool:
    """Best-effort bounded, redacted audit row for a failed summon preflight.

    Records only canonical codes, the bounded target id, and fixed guidance;
    never raw tweet text, tokens, or headers. Guidance is placed first and
    the remaining fields are budgeted so the actionable guidance always
    survives the store's 300-character audit bound. Returns False when
    auditing is unavailable (the rejection itself still fails closed).
    """
    res = result if isinstance(result, dict) else {}
    code = str(res.get("code") or CODE_FAILED)[:20]
    detail = _detail(res.get("detail"))
    target = str(tweet_id or "").strip()[:20]
    route = str(path or "reply").strip()[:20] or "reply"
    # Longest realistic values (route 18, tweet id 19, code 19) keep the
    # guidance, path, tweet, code and transient flag inside 300 characters;
    # only the diagnostic detail is clipped when space is tight.
    head = (
        f"guidance={GUIDANCE} path={route} tweet={target} code={code} "
        f"transient={'1' if res.get('transient') else '0'}"
    )
    message = head[:MAX_AUDIT_DETAIL_CHARS]
    room = MAX_AUDIT_DETAIL_CHARS - len(message) - len(" detail=")
    if detail and room > 0:
        message = f"{message} detail={detail[:room]}"[:MAX_AUDIT_DETAIL_CHARS]
    if store is None:
        return False
    try:
        store.audit("summon_preflight_rejected", message)
        return True
    except Exception:  # noqa: BLE001 - audit is best effort, rejection holds
        return False


def log_rejection(result, *, tweet_id="", path="") -> str:
    """Bounded one-line rejection summary safe for logs."""
    res = result if isinstance(result, dict) else {}
    code = str(res.get("code") or CODE_FAILED)[:64]
    detail = _detail(res.get("detail"))
    target = str(tweet_id or "").strip()[:64]
    route = str(path or "reply").strip()[:48] or "reply"
    return (
        f"path={route} tweet={target} code={code} "
        f"detail={detail or 'none'} transient={bool(res.get('transient'))}"
    )


def preflight_target(
    target_id,
    *,
    profile_home=None,
    fetch=None,
    included_tweets=None,
    users=None,
    require_credentials=True,
    bot_id=None,
    bot_name=None,
):
    """Fetch one reply target and evaluate the summon preflight.

    Missing credentials fail closed as ``summon_check_failed``: a gate must
    never report "authorized" for an inconclusive check.
    """
    target_id = str(target_id or "").strip()
    if not target_id:
        return _result(False, CODE_FAILED, detail="missing_target_id")
    if fetch is None:
        import xbot_worker

        fetch = xbot_worker._fetch_tweet
    try:
        fetched = fetch(target_id)
    except Exception as exc:  # noqa: BLE001 - fail closed, bounded detail
        detail = "target_lookup_failed"
        transient = False
        try:
            import xbot_approval

            safe = xbot_approval.safe_error(exc).lower()
        except Exception:  # noqa: BLE001 - classification is bounded anyway
            safe = ""
        if "missing credentials" in safe or "no oauth" in safe:
            # Fail closed: an inconclusive check is never "authorized".
            return _result(False, CODE_FAILED, detail="credentials_unavailable")
        try:
            import xbot_rate_limit

            transient = bool(xbot_rate_limit.read_only_transient_error(exc))
        except Exception:  # noqa: BLE001
            transient = False
        return _result(
            False,
            CODE_FAILED,
            detail=detail,
            transient=transient,
        )
    tweet = None
    author = ""
    if isinstance(fetched, tuple) and fetched:
        tweet = fetched[0]
        if len(fetched) > 1:
            author = str(fetched[1] or "")
    else:
        tweet = fetched
    if not isinstance(tweet, dict) or str(tweet.get("id") or "") != target_id:
        return _result(False, CODE_FAILED, detail="target_unavailable")
    users_map = dict(users) if isinstance(users, dict) else {}
    if author:
        author_id = xbot_identity.normalize_user_id(tweet.get("author_id"))
        if author_id:
            users_map.setdefault(
                author_id, {"id": author_id, "username": author}
            )
    if bot_id is None:
        env_id, _env_name = bot_identity()
        if not env_id:
            # Reuse an already-cached account binding without an extra network call.
            try:
                import xbot_rate_limit

                bot_id = xbot_rate_limit.cached_account_id(profile_home) or None
            except Exception:  # noqa: BLE001 - cache optional; fail closed below
                bot_id = None
    ok, result = enforce_for_reply(
        tweet,
        included_tweets=included_tweets,
        users=users_map,
        fetch=fetch,
        bot_id=bot_id,
        bot_name=bot_name,
    )
    return result


def summon_lookup_failure(exc) -> dict:
    """Classify a target-lookup exception for the summon preflight (fail closed)."""
    safe = ""
    try:
        import xbot_approval

        safe = xbot_approval.safe_error(exc).lower()
    except Exception:  # noqa: BLE001 - classification stays bounded
        safe = ""
    if "missing credentials" in safe or "no oauth" in safe:
        return _result(False, CODE_FAILED, detail="credentials_unavailable")
    transient = False
    try:
        import xbot_rate_limit

        transient = bool(xbot_rate_limit.read_only_transient_error(exc))
    except Exception:  # noqa: BLE001 - default deterministic
        transient = False
    return _result(
        False, CODE_FAILED, detail="target_lookup_failed", transient=transient
    )
