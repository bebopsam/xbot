"""xbot_activity: manage X Activity API subscriptions and webhook registration.

The Activity API only delivers events for subscriptions, and mentions/replies
are private events: subscription management uses the OAuth 2.0 user token
stored by ``xbot_auth.py login`` (with the ``tweet.read`` scope). The
``GET /2/activity/stream`` endpoint and webhook registration use the app-only
bearer token instead.

Run:
  python3 xbot_activity.py subscribe --user-id ID [--tag xbot] [--webhook-id ID]
  python3 xbot_activity.py list
  python3 xbot_activity.py delete SUBSCRIPTION_ID
  python3 xbot_activity.py webhook-register --url https://example.com/webhook
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import xbot_approval
import xbot_oauth2

API_BASE = os.environ.get("XBOT_API_BASE", "https://api.x.com/2")
TIMEOUT = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20"))
USER_AGENT = "hermes-xbot/0.5.19 (+https://hermes-agent.nousresearch.com)"
EVENT_TYPES = ("post.mention.create", "post.reply.create")


class ActivityError(Exception):
    def __init__(self, message, status=None, body=None):
        super().__init__(message)
        self.status = status
        self.body = body


def _error_status(exc):
    status = getattr(exc, "status", None)
    if isinstance(status, int):
        return status
    match = re.search(r"\bHTTP (\d{3})\b", str(exc))
    return int(match.group(1)) if match else None


def _user_request(method, path, body=None):
    """Subscription calls use the stored OAuth 2.0 user token (refreshed as needed)."""
    try:
        return xbot_oauth2.request(method, path, json_body=body)
    except xbot_oauth2.OAuth2Error as exc:
        status = _error_status(exc)
        if status is not None:
            # Keep the canonical status only: never carry provider error bodies.
            raise ActivityError(f"HTTP {status} on {method} {path}", status=status) from None
        raise ActivityError(xbot_approval.safe_error(exc)) from None


def _app_request(method, path, body=None):
    """Webhook registration uses the app-only bearer token."""
    token = os.environ.get("XBOT_APP_BEARER_TOKEN", "").strip()
    if not token:
        raise ActivityError("set XBOT_APP_BEARER_TOKEN")
    url = API_BASE.rstrip("/") + path
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    data = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method.upper())
    try:
        with urlopen(req, timeout=TIMEOUT) as resp:
            return json.loads(resp.read().decode("utf-8") or "{}")
    except HTTPError as exc:
        try:
            exc.read(600)
        except Exception:  # noqa: BLE001 - draining the response is best effort
            pass
        raise ActivityError(f"HTTP {exc.code} on {method} {path}", exc.code) from None
    except URLError as exc:
        raise ActivityError(
            f"network error on {method} {path}: {xbot_approval.safe_error(exc.reason)}"
        ) from None


def subscription_body(event_type, user_id, tag=None, webhook_id=None):
    body = {"event_type": event_type, "filter": {"user_id": str(user_id)}}
    if tag:
        body["tag"] = tag
    if webhook_id:
        body["webhook_id"] = str(webhook_id)
    return body


def create_subscription(event_type, user_id, tag=None, webhook_id=None):
    return _user_request(
        "POST",
        "/activity/subscriptions",
        subscription_body(event_type, user_id, tag=tag, webhook_id=webhook_id),
    )


def list_subscriptions():
    return _user_request("GET", "/activity/subscriptions")


def delete_subscription(subscription_id):
    return _user_request("DELETE", f"/activity/subscriptions/{subscription_id}")


def subscribe_bot(user_id, tag="xbot", webhook_id=None):
    """Subscribe the bot user to mention and reply events. Returns both responses."""
    return [
        create_subscription(event_type, user_id, tag=tag, webhook_id=webhook_id)
        for event_type in EVENT_TYPES
    ]


def _numeric_user_id(user_id):
    value = str(user_id if user_id is not None else "").strip()
    if not value:
        raise ActivityError("bot user id is required")
    if not (value.isascii() and value.isdigit()):
        raise ActivityError("bot user id must be numeric")
    return value


def _validate_subscription_item(item):
    if not isinstance(item, dict):
        raise ActivityError("malformed subscription entry")
    event_type = item.get("event_type")
    if not isinstance(event_type, str) or not event_type.strip():
        raise ActivityError("malformed subscription entry")
    return item


def _subscription_items(payload):
    """Extract subscription objects from recognized list response shapes.

    Any error-shaped or unrecognized 200 response fails closed: an empty result
    is only trusted when the API explicitly returned one of the recognized
    empty list shapes (``[]``, ``{"data": []}``, or a recognized wrapper with
    an empty list). Callers must not create subscriptions on parse failure.
    """
    if isinstance(payload, list):
        return [_validate_subscription_item(item) for item in payload]
    if not isinstance(payload, dict):
        raise ActivityError("unrecognized subscription list response")
    if payload.get("errors") or payload.get("error"):
        raise ActivityError("subscription list returned an error response")
    if "event_type" in payload:
        return [_validate_subscription_item(payload)]
    for key in ("data", "subscriptions", "items", "results"):
        if key not in payload:
            continue
        value = payload.get(key)
        if isinstance(value, list):
            return [_validate_subscription_item(item) for item in value]
        if isinstance(value, dict):
            return _subscription_items(value)
        raise ActivityError("malformed subscription list response")
    raise ActivityError("unrecognized subscription list response")


def _subscription_user_id(item):
    filt = item.get("filter")
    if isinstance(filt, dict):
        if "user_id" not in filt:
            raise ActivityError("malformed subscription entry")
        value = filt.get("user_id")
    elif filt is not None:
        raise ActivityError("malformed subscription entry")
    elif "user_id" in item:
        value = item.get("user_id")
    else:
        raise ActivityError("malformed subscription entry")
    if isinstance(value, bool) or not isinstance(value, (str, int)):
        raise ActivityError("malformed subscription entry")
    normalized = str(value).strip()
    if not (normalized.isascii() and normalized.isdigit()):
        raise ActivityError("malformed subscription entry")
    return normalized


def ensure_bot_subscriptions(user_id, tag="xbot", webhook_id=None):
    """Idempotently ensure exact mention/reply subscriptions for one numeric bot id.

    Lists before creating, creates at most the two supported event types, never
    deletes, and ignores unrelated subscriptions. Raises ActivityError on any
    request failure; the error carries status only (no provider body/secrets).
    """
    uid = _numeric_user_id(user_id)
    items = _subscription_items(list_subscriptions())
    matched = set()
    for item in items:
        event_type = item["event_type"]
        if event_type not in EVENT_TYPES:
            continue
        if _subscription_user_id(item) == uid:
            matched.add(event_type)
    existing = []
    missing = []
    for event_type in EVENT_TYPES:
        if event_type in matched:
            existing.append(event_type)
        else:
            missing.append(event_type)
    created = []
    for event_type in missing:
        create_subscription(event_type, uid, tag=tag, webhook_id=webhook_id)
        created.append(event_type)
    return {"user_id": uid, "existing": existing, "created": created}


def register_webhook(url):
    if not url.startswith("https://"):
        raise ActivityError("webhook URL must be https")
    return _app_request("POST", "/webhooks", {"url": url})


def main(argv=None):
    parser = argparse.ArgumentParser(description="Manage X Activity API subscriptions.")
    sub = parser.add_subparsers(dest="command", required=True)

    p_sub = sub.add_parser("subscribe", help="subscribe the bot to mention and reply events")
    p_sub.add_argument("--user-id", required=True, help="numeric id of the bot account")
    p_sub.add_argument("--tag", default="xbot")
    p_sub.add_argument("--webhook-id", help="deliver to this webhook instead of the stream")

    sub.add_parser("list", help="list subscriptions")

    p_del = sub.add_parser("delete", help="delete one subscription")
    p_del.add_argument("subscription_id")

    p_wh = sub.add_parser("webhook-register", help="register this webhook URL with X")
    p_wh.add_argument("--url", required=True)

    args = parser.parse_args(argv)
    try:
        if args.command == "subscribe":
            out = subscribe_bot(args.user_id, tag=args.tag, webhook_id=args.webhook_id)
        elif args.command == "list":
            out = list_subscriptions()
        elif args.command == "delete":
            out = delete_subscription(args.subscription_id)
        else:
            out = register_webhook(args.url)
    except ActivityError as exc:
        print(
            json.dumps(
                {
                    "error": xbot_approval.safe_error(exc),
                    "body": xbot_approval.safe_error(getattr(exc, "body", "") or ""),
                }
            ),
            file=sys.stderr,
        )
        return 1
    print(json.dumps(out, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
