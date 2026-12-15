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

import xbot_rate_limit
import xbot_settings
import xbot_store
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


@xbot_rate_limit.scoped_profile_kwarg("profile_home")
def post_original(text, cfg=None, now=None, profile_home=None):
    """Publish one original post (or return a dry-run preview)."""
    if profile_home is None:
        profile_home = xbot_settings.default_profile_home()
    cfg = cfg if cfg is not None else xbot_worker.load_config(profile_home=profile_home)
    now = time.time() if now is None else float(now)
    clean, error = validate(text)
    if error:
        return {"posted": False, "error": error}
    if cfg.get("dry_run", True):
        return {
            "posted": False,
            "dry_run": True,
            "would_post": clean,
            "est_cost_usd": xbot_xapi.COSTS["post_create"],
        }
    if not cfg.get("allow_originals"):
        return {
            "posted": False,
            "error": "original posting disabled (XBOT_ALLOW_ORIGINALS=1 required)",
        }
    store = xbot_store.open_store(profile_home=profile_home)
    min_interval = int(cfg.get("original_min_interval", 3600) or 0)
    daily_cap = int(cfg.get("originals_daily", 20) or 0)
    limit_error = store.check_original_limits(now, daily_cap, min_interval)
    if limit_error:
        return {"posted": False, "error": limit_error}
    user_id = os.environ.get("XBOT_USER_ID", "").strip()
    try:
        if not user_id:
            user_id = str(xbot_xapi.whoami()["data"]["id"])
        recent_api = recent_own_texts(user_id)
    except xbot_xapi.XApiError as exc:
        return {"posted": False, "error": f"recent post lookup failed: {exc}"}
    local_recent = store.original_recent_texts(limit=MAX_RECENT_STORED)
    clean, error = validate(text, recent_api + local_recent)
    if error:
        return {"posted": False, "error": error}
    reservation = store.reserve_original(
        clean,
        now,
        daily_cap,
        min_interval,
        duplicate_check=lambda candidate, recent: validate(candidate, recent)[1] or "",
    )
    if not reservation.get("ok"):
        return {"posted": False, "error": reservation.get("error") or "reservation failed"}
    try:
        response = xbot_xapi.post_tweet(clean)
    except xbot_xapi.XApiError as exc:
        return {"posted": False, "error": f"post failed: {exc}"}
    tweet_id = str(((response or {}).get("data") or {}).get("id") or "")
    store.complete_original(reservation["seq"], tweet_id, now=now)
    return {
        "posted": True,
        "tweet_id": tweet_id,
        "text": clean,
        "est_cost_usd": xbot_xapi.COSTS["post_create"],
    }
