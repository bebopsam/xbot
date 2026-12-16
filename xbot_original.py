"""xbot_original: gated original-post publishing for the xbot plugin.

One original top-level post per call through POST /2/tweets (no reply field).
Dry run returns a preview. Live posting additionally requires
XBOT_ALLOW_ORIGINALS=1 (process env and .env), the minimum interval, the daily
cap, static text validation (<=280 chars, no URLs, no @mentions) and a
duplicate check against the account's own recent posts.
"""
from __future__ import annotations

import difflib
import os
import re
import sys
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_provenance
import xbot_settings
import xbot_state
import xbot_worker
import xbot_xapi

MAX_LEN = 280
RECENT_LIMIT = 20
MAX_RECENT_STORED = 50
DUP_THRESHOLD = 0.85

_URL_RE = re.compile(r"(https?://\S+|www\.\S+)", re.IGNORECASE)
# Bare domains are auto-linkified by X; keep a conservative TLD list so normal
# dotted identifiers like Node.js / README.md / file.txt are not rejected.
_BARE_DOMAIN_RE = re.compile(
    r"(?<![A-Za-z0-9@._-])"
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+"
    r"(?:com|org|net|edu|gov|mil|int|io|ai|co|us|uk|de|fr|ca|au|jp|in|br|nl|es|it|"
    r"ru|ch|se|no|fi|dk|pl|app|dev|xyz|info|biz|tv|gg|ly|to|so|fm|site|online|"
    r"store|tech|cloud|blog|link|live|news|world|today|email|social|be|at|nz|ie|"
    r"pt|gr|cz|ro|hu|tr|il|mx|ar|cl|za|kr|cn|hk|sg|tw|id|my|ph|vn|th|ae|sa|ua|by|kz)"
    r"(?![A-Za-z0-9-])",
    re.IGNORECASE,
)
_HANDLE_RE = re.compile(r"(?<![A-Za-z0-9_])@[A-Za-z0-9_]{1,15}")
_SPACE_RE = re.compile(r"[ \t]+")
_NL_RE = re.compile(r"\n{3,}")


def clean_text(text) -> str:
    if not isinstance(text, str):
        return ""
    text = text.replace("\r\n", "\n").replace("\r", "\n").strip()
    text = _SPACE_RE.sub(" ", text)
    text = _NL_RE.sub("\n\n", text)
    return text


def _normalize(text: str) -> str:
    return re.sub(r"[^a-z0-9]+", " ", text.lower()).strip()


def similarity(a: str, b: str) -> float:
    na, nb = _normalize(a), _normalize(b)
    if not na or not nb:
        return 0.0
    if na == nb:
        return 1.0
    ta, tb = set(na.split()), set(nb.split())
    jaccard = len(ta & tb) / len(ta | tb) if (ta | tb) else 0.0
    ratio = difflib.SequenceMatcher(None, na, nb).ratio()
    return max(jaccard, ratio)


def validate(text, recent_texts=(), duplicate_threshold=DUP_THRESHOLD):
    """Return (clean_text, error). error is None when the text is valid."""
    clean = clean_text(text)
    if not clean:
        return None, "text is empty"
    if _URL_RE.search(clean) or _BARE_DOMAIN_RE.search(clean):
        return None, "contains a URL (not allowed in original posts)"
    if _HANDLE_RE.search(clean):
        return None, "contains an @mention (not allowed in original posts)"
    if len(clean) > MAX_LEN:
        return None, f"text is {len(clean)} chars; max {MAX_LEN}"
    for recent in recent_texts or ():
        if not isinstance(recent, str) or not recent.strip():
            continue
        if similarity(clean, recent) >= duplicate_threshold:
            return None, "too similar to a recent post"
    return clean, None


def recent_own_texts(user_id, limit=RECENT_LIMIT):
    data = xbot_xapi.get_user_tweets(user_id, max_results=limit)
    texts = []
    for tweet in data.get("data") or []:
        if isinstance(tweet, dict) and tweet.get("text"):
            texts.append(tweet["text"])
    return texts


def post_original(
    text, cfg=None, state=None, now=None, profile_home=None, provenance=None
):
    """Publish one original post (or return a dry-run preview).

    Optional ``provenance`` is a public-safe mapping (subject, claim,
    source_name, source_url, source_tweet_id, draft_summary) stored keyed by
    the posted tweet ID and supplied to replies to the post.  It is validated
    and normalized before the dry-run preview and before any network call;
    dry-run previews never write state.
    """
    if profile_home is None:
        profile_home = xbot_settings.default_profile_home()
    cfg = cfg if cfg is not None else xbot_worker.load_config(profile_home=profile_home)
    now = time.time() if now is None else float(now)

    clean, error = validate(text)
    if error:
        return {"posted": False, "error": error}
    normalized_provenance = None
    if provenance is not None:
        normalized_provenance, provenance_error = xbot_provenance.normalize_provenance(
            provenance
        )
        if provenance_error:
            return {
                "posted": False,
                "error": f"invalid provenance: {provenance_error}",
            }
    if cfg.get("dry_run", True):
        preview = {
            "posted": False,
            "dry_run": True,
            "would_post": clean,
            "provenance_recorded": False,
            "est_cost_usd": xbot_xapi.COSTS["post_create"],
        }
        if normalized_provenance is not None:
            preview["provenance"] = dict(normalized_provenance)
        return preview
    if not cfg.get("allow_originals"):
        return {
            "posted": False,
            "error": "original posting disabled (XBOT_ALLOW_ORIGINALS=1 required)",
        }
    with xbot_state.exclusive(profile_home):
        return _post_original_locked(
            text,
            cfg=cfg,
            state=state,
            now=now,
            profile_home=profile_home,
            provenance=normalized_provenance,
        )


def _post_original_locked(text, cfg, state, now, profile_home, provenance=None):
    state = state if state is not None else xbot_state.load(profile_home=profile_home)
    originals = state.get("originals")
    originals = dict(originals) if isinstance(originals, dict) else {}

    today = time.strftime("%Y-%m-%d", time.gmtime(now))
    if originals.get("day") != today:
        originals["day"] = today
        originals["day_count"] = 0

    try:
        last = float(originals.get("last_post_at") or 0)
    except (TypeError, ValueError):
        last = 0.0
    min_interval = int(cfg.get("original_min_interval", 3600) or 0)
    if last and min_interval > 0 and now - last < min_interval:
        remaining = int(min_interval - (now - last))
        return {
            "posted": False,
            "error": f"minimum interval not reached ({remaining}s remaining)",
        }

    daily_cap = int(cfg.get("originals_daily", 20) or 0)
    if daily_cap and int(originals.get("day_count") or 0) >= daily_cap:
        return {
            "posted": False,
            "error": f"daily original post cap reached ({daily_cap})",
        }

    user_id = os.environ.get("XBOT_USER_ID", "").strip()
    try:
        if not user_id:
            user_id = str(xbot_xapi.whoami()["data"]["id"])
        recent_api = recent_own_texts(user_id)
    except xbot_xapi.XApiError as exc:
        return {"posted": False, "error": f"recent post lookup failed: {exc}"}

    local_recent = [
        entry.get("text", "")
        for entry in originals.get("recent") or []
        if isinstance(entry, dict)
    ]
    clean, error = validate(text, recent_api + local_recent)
    if error:
        return {"posted": False, "error": error}

    try:
        response = xbot_xapi.post_tweet(clean)
    except xbot_xapi.XApiError as exc:
        return {"posted": False, "error": f"post failed: {exc}"}

    tweet_id = str(((response or {}).get("data") or {}).get("id") or "")
    originals["last_post_at"] = now
    originals["day"] = today
    originals["day_count"] = int(originals.get("day_count") or 0) + 1
    recent = originals.get("recent")
    if not isinstance(recent, list):
        recent = []
    recent.append({"id": tweet_id, "text": clean, "at": int(now)})
    originals["recent"] = recent[-MAX_RECENT_STORED:]
    state["originals"] = originals

    provenance_recorded = False
    provenance_entry = None
    provenance_error = None
    if provenance is not None:
        if tweet_id:
            provenance_entry, provenance_error = xbot_provenance.remember_provenance(
                state, tweet_id, provenance, now=now
            )
            provenance_recorded = provenance_error is None
        else:
            provenance_error = "posted tweet id missing; provenance not recorded"
    xbot_state.save(state, profile_home=profile_home)

    result = {
        "posted": True,
        "tweet_id": tweet_id,
        "text": clean,
        "provenance_recorded": provenance_recorded,
        "est_cost_usd": xbot_xapi.COSTS["post_create"],
    }
    if provenance_entry is not None:
        result["provenance"] = provenance_entry
    if provenance_error:
        result["provenance_error"] = provenance_error
    return result
