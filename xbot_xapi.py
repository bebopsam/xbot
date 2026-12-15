"""xbot_xapi: a minimal, dependency-free X API v2 client.

Auth is selected automatically:
  - OAuth 2.0 user context (preferred): used when a user access token exists
    (XBOT_USER_ACCESS_TOKEN or the token file). This is required for newly
    created apps, because X disabled OAuth 1.0a for new apps (cutoff already in
    effect) and retires it on 2027-03-31.
  - OAuth 1.0a user context (legacy): used only when OAuth 2.0 is not present
    and XBOT_CONSUMER_KEY/XBOT_ACCESS_TOKEN are set.

Stdlib only. Implements the calls xbot needs:
  - GET  /2/users/me
  - GET  /2/users/:id/mentions
  - POST /2/tweets
  - POST /2/users/:id/likes and DELETE /2/users/:id/likes/:tweet_id
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import socket
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import xbot_approval
import xbot_oauth2
import xbot_quoted

API_BASE = os.environ.get("XBOT_API_BASE", "https://api.x.com/2")
TIMEOUT = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20"))
USER_AGENT = "hermes-xbot/0.5.19 (+https://hermes-agent.nousresearch.com)"

# Current (Dec 2026) pay-per-use unit costs in USD. Confirm in console.x.com
# before trusting these for budgeting; X can change rates.
COSTS = {
    "post_read": 0.005,
    "user_read": 0.010,
    "post_create": 0.015,
    "post_create_url": 0.200,
    "post_create_summoned": 0.010,
    "dm_event_read": 0.010,
}


class XApiError(Exception):
    def __init__(self, message, status=None, body=None):
        super().__init__(message)
        self.status = status
        self.body = xbot_approval.safe_error(body) if body else body


def pct(value) -> str:
    """RFC 3986 percent-encoding (unreserved set kept: A-Z a-z 0-9 -._~)."""
    return quote(str(value), safe="-._~")


def _nonce() -> str:
    return uuid.uuid4().hex


def oauth1_header(
    method,
    url,
    params,
    consumer_key,
    consumer_secret,
    token,
    token_secret,
    nonce=None,
    timestamp=None,
):
    """Build an OAuth 1.0a Authorization header. Returns (header, base, signature)."""
    oauth = {
        "oauth_consumer_key": consumer_key,
        "oauth_nonce": nonce or _nonce(),
        "oauth_signature_method": "HMAC-SHA1",
        "oauth_timestamp": str(timestamp if timestamp is not None else int(time.time())),
        "oauth_token": token,
        "oauth_version": "1.0",
    }
    all_params = dict(oauth)
    for k, v in (params or {}).items():
        if v is not None:
            all_params[str(k)] = str(v)

    normalized = "&".join(f"{pct(k)}={pct(v)}" for k, v in sorted(all_params.items()))
    base = f"{method.upper()}&{pct(url)}&{pct(normalized)}"
    key = f"{pct(consumer_secret)}&{pct(token_secret)}"
    digest = hmac.new(key.encode("utf-8"), base.encode("utf-8"), hashlib.sha1).digest()
    signature = base64.b64encode(digest).decode("ascii")
    oauth["oauth_signature"] = signature
    header = "OAuth " + ", ".join(f'{pct(k)}="{pct(v)}"' for k, v in sorted(oauth.items()))
    return header, base, signature


def _creds():
    return (
        os.environ.get("XBOT_CONSUMER_KEY", ""),
        os.environ.get("XBOT_CONSUMER_SECRET", ""),
        os.environ.get("XBOT_ACCESS_TOKEN", ""),
        os.environ.get("XBOT_ACCESS_SECRET", ""),
    )


def auth_mode() -> str:
    if xbot_oauth2.has_user_token():
        return "oauth2"
    if all(_creds()):
        return "oauth1"
    return "none"


def credentials_present() -> bool:
    return xbot_oauth2.has_user_token() or all(_creds())


def request(method, path, query=None, json_body=None):
    """Make an authenticated request to the X API (OAuth 2.0 preferred)."""
    if xbot_oauth2.has_user_token():
        try:
            return xbot_oauth2.request(method, path, query, json_body)
        except xbot_oauth2.OAuth2Error as exc:
            raise XApiError(str(exc), xbot_quoted.extract_http_status(exc))
        except (TimeoutError, socket.timeout):
            raise XApiError(f"timeout on {method} {path}")
        except URLError as exc:
            if xbot_quoted.is_timeout_reason(exc.reason):
                raise XApiError(f"timeout on {method} {path}")
            raise XApiError(
                f"network error on {method} {path}: {xbot_approval.safe_error(exc.reason)}"
            )

    ck, cs, tk, ts = _creds()
    if not all((ck, cs, tk, ts)):
        raise XApiError(
            "missing credentials: set OAuth 2.0 (XBOT_CLIENT_ID + run "
            "`python3 xbot_auth.py login`) or legacy OAuth 1.0a "
            "(XBOT_CONSUMER_KEY/XBOT_CONSUMER_SECRET and XBOT_ACCESS_TOKEN/XBOT_ACCESS_SECRET)"
        )

    base_url = API_BASE.rstrip("/") + path
    params = {k: v for k, v in (query or {}).items() if v is not None}
    header, _, _ = oauth1_header(method, base_url, params, ck, cs, tk, ts)
    url = base_url + ("?" + urlencode(params, quote_via=quote) if params else "")

    headers = {
        "Authorization": header,
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"

    req = Request(url, data=data, headers=headers, method=method.upper())
    try:
        with urlopen(req, timeout=TIMEOUT) as resp:
            raw = resp.read().decode("utf-8") or "{}"
            return json.loads(raw)
    except HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        raise XApiError(f"HTTP {exc.code} on {method} {path}", exc.code, body)
    except (TimeoutError, socket.timeout):
        raise XApiError(f"timeout on {method} {path}")
    except URLError as exc:
        if xbot_quoted.is_timeout_reason(exc.reason):
            raise XApiError(f"timeout on {method} {path}")
        raise XApiError(
            f"network error on {method} {path}: {xbot_approval.safe_error(exc.reason)}"
        )


def whoami():
    return request("GET", "/users/me", {"user.fields": "id,name,username"})


def get_tweet(tweet_id):
    return request(
        "GET",
        f"/tweets/{tweet_id}",
        {
            "tweet.fields": "author_id,created_at,text,conversation_id,referenced_tweets,attachments",
            "expansions": "author_id,attachments.media_keys",
            "media.fields": "type,url,preview_image_url,alt_text,width,height,variants",
            "user.fields": "username,name",
        },
    )


def get_mentions(user_id, since_id=None, max_results=5):
    q = {
        "max_results": max(5, min(int(max_results), 100)),
        "tweet.fields": "author_id,created_at,text,conversation_id,referenced_tweets,attachments",
        "expansions": "author_id,referenced_tweets.id,referenced_tweets.id.author_id,attachments.media_keys",
        "media.fields": "type,url,preview_image_url,alt_text,width,height",
        "user.fields": "username,name",
    }
    if since_id:
        q["since_id"] = str(since_id)
    return request("GET", f"/users/{user_id}/mentions", q)


def get_user_tweets(user_id, max_results=20):
    q = {
        "max_results": max(5, min(int(max_results), 100)),
        "tweet.fields": "created_at,text",
        "exclude": "retweets,replies",
    }
    return request("GET", f"/users/{user_id}/tweets", q)


def post_tweet(text, reply_to=None):
    body = {"text": text}
    if reply_to:
        body["reply"] = {"in_reply_to_tweet_id": str(reply_to)}
    return request("POST", "/tweets", json_body=body)


def like_tweet(user_id, tweet_id):
    """Like one post via the official POST /2/users/:id/likes endpoint."""
    return request(
        "POST",
        f"/users/{pct(user_id)}/likes",
        json_body={"tweet_id": str(tweet_id)},
    )


def unlike_tweet(user_id, tweet_id):
    """Remove a like via the official DELETE /2/users/:id/likes/:tweet_id endpoint."""
    return request(
        "DELETE",
        f"/users/{pct(user_id)}/likes/{pct(tweet_id)}",
    )


def estimate_cost(reads=0, user_reads=0, writes=0, urls=0, summoned=0) -> float:
    total = (
        reads * COSTS["post_read"]
        + user_reads * COSTS["user_read"]
        + writes * COSTS["post_create"]
        + urls * COSTS["post_create_url"]
        + summoned * COSTS["post_create_summoned"]
    )
    return round(total, 4)
