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
  python3 xbot_activity.py webhook-list
  python3 xbot_activity.py webhook-delete WEBHOOK_ID
  python3 xbot_activity.py webhook-validate WEBHOOK_ID
  python3 xbot_activity.py --version
"""
from __future__ import annotations

import argparse
import ipaddress
import json
import re
import socket
import sys
from urllib.parse import parse_qsl, quote, urlencode, urlsplit

import xbot_approval
import xbot_oauth2
import xbot_xapi

EVENT_TYPES = ("post.mention.create", "post.reply.create")
SUBSCRIPTIONS_MAX_RESULTS = 1000
SUBSCRIPTIONS_MAX_PAGES = 100
_WEBHOOK_ID_RE = re.compile(r"[0-9]{1,19}")
_SUBSCRIPTION_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,128}")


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
    """Subscription calls use the guarded xapi loop (app-scoped 500/15m bucket)."""
    req_path = str(path)
    if "#" in req_path or any(ord(ch) <= 32 or ord(ch) >= 127 for ch in req_path):
        raise ActivityError("invalid X API path")
    query = None
    if "?" in req_path:
        req_path, raw_query = req_path.split("?", 1)
        pairs = parse_qsl(raw_query, keep_blank_values=True)
        query = {}
        for key, value in pairs:
            if key in query:
                raise ActivityError("duplicate query parameter")
            query[key] = value
    try:
        return xbot_oauth2.request(method, req_path, query=query, json_body=body)
    except (xbot_oauth2.OAuth2Error, xbot_xapi.XApiError) as exc:
        status = _error_status(exc)
        if status is not None:
            # Keep the canonical status only: never carry provider error bodies
            # or pagination query tokens.
            safe_path = str(path).split("?", 1)[0]
            raise ActivityError(
                f"HTTP {status} on {method} {safe_path}", status=status
            ) from None
        raise ActivityError(xbot_approval.safe_error(exc)) from None


def _app_request(method, path, body=None):
    """Webhook calls use the guarded xapi loop (app-scoped 450/15m bucket)."""
    try:
        return xbot_xapi.request(method, path, json_body=body, auth="app")
    except (xbot_oauth2.OAuth2Error, xbot_xapi.XApiError) as exc:
        status = _error_status(exc)
        if status is not None:
            # Keep the canonical status only: never carry provider error bodies
            # or query tokens.
            safe_path = str(path).split("?", 1)[0]
            raise ActivityError(
                f"HTTP {status} on {method} {safe_path}", status=status
            ) from None
        raise ActivityError(xbot_approval.safe_error(exc)) from None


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


def list_subscriptions(pagination_token=None, max_results=None):
    if max_results is None:
        max_results = SUBSCRIPTIONS_MAX_RESULTS
    if (
        isinstance(max_results, bool)
        or not isinstance(max_results, int)
        or not (1 <= max_results <= SUBSCRIPTIONS_MAX_RESULTS)
    ):
        raise ActivityError("max_results must be an integer in 1..1000")
    params = {"max_results": str(max_results)}
    if pagination_token is not None:
        if not isinstance(pagination_token, str) or not pagination_token.strip():
            raise ActivityError("malformed subscription pagination token")
        params["pagination_token"] = pagination_token
    return _user_request("GET", "/activity/subscriptions?" + urlencode(params))


def delete_subscription(subscription_id):
    sub_id = str(subscription_id or "").strip() if not isinstance(subscription_id, bool) else ""
    if not _SUBSCRIPTION_ID_RE.fullmatch(sub_id):
        raise ActivityError("invalid subscription id")
    return _user_request("DELETE", f"/activity/subscriptions/{quote(sub_id, safe='')}")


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


def _subscription_meta(payload):
    """Validate pagination metadata, failing closed when present but incomplete."""
    if not isinstance(payload, dict) or "meta" not in payload:
        return None
    meta = payload.get("meta")
    if not isinstance(meta, dict):
        raise ActivityError("malformed subscription pagination meta")
    if "total_subscriptions" not in meta:
        raise ActivityError("incomplete subscription pagination meta")
    total = meta.get("total_subscriptions")
    if isinstance(total, bool) or not isinstance(total, int) or total < 0:
        raise ActivityError("malformed subscription pagination meta")
    if "next_token" in meta:
        token = meta.get("next_token")
        if not isinstance(token, str) or not token.strip():
            raise ActivityError("malformed subscription pagination token")
    return meta


def _subscription_page(payload):
    items = _subscription_items(payload)
    meta = _subscription_meta(payload)
    return items, meta


def list_all_subscriptions(lease_guard=None):
    """List every Activity subscription across bounded pages.

    Fail closed on truncated/incomplete/inconsistent metadata, malformed or
    repeated pagination tokens, or exceeding the page bound. Legacy single-page
    responses without ``meta`` remain recognized. When ``lease_guard`` is
    provided it is invoked before every page request so the caller can renew
    and verify its singleton lease across long pagination.
    """
    items = []
    seen_tokens = set()
    token = None
    expected_total = None
    expect_meta = False
    pages = 0
    while True:
        if pages >= SUBSCRIPTIONS_MAX_PAGES:
            raise ActivityError("subscription pagination limit exceeded")
        if lease_guard is not None:
            lease_guard()
        if token is None:
            payload = list_subscriptions()
        else:
            payload = list_subscriptions(pagination_token=token)
        pages += 1
        page_items, meta = _subscription_page(payload)
        if meta is None:
            if expect_meta:
                raise ActivityError("malformed subscription pagination meta")
            next_token = None
        else:
            expect_meta = True
            total = meta["total_subscriptions"]
            if expected_total is None:
                expected_total = total
            elif total != expected_total:
                raise ActivityError("inconsistent subscription pagination meta")
            next_token = meta.get("next_token")
        items.extend(page_items)
        if expected_total is not None and len(items) > expected_total:
            raise ActivityError("subscription list exceeded total_subscriptions")
        if next_token is None:
            if expected_total is not None and len(items) != expected_total:
                raise ActivityError("incomplete subscription list")
            break
        if expected_total is not None and len(items) >= expected_total:
            raise ActivityError("malformed subscription pagination meta")
        if next_token == token or next_token in seen_tokens:
            raise ActivityError("repeated subscription pagination token")
        seen_tokens.add(next_token)
        token = next_token
    return items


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


def ensure_bot_subscriptions(
    user_id, tag="xbot", webhook_id=None, *, lease_guard=None
):
    """Idempotently ensure exact mention/reply subscriptions for one numeric bot id.

    Lists before creating, creates at most the two supported event types, never
    deletes, and ignores unrelated subscriptions. Raises ActivityError on any
    request failure; the error carries status only (no provider body/secrets).
    ``lease_guard`` is invoked before every list page and before each create so
    reconciliation fails closed if its singleton lease is lost.
    """
    uid = _numeric_user_id(user_id)
    items = list_all_subscriptions(lease_guard=lease_guard)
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
        if lease_guard is not None:
            lease_guard()
        create_subscription(event_type, uid, tag=tag, webhook_id=webhook_id)
        created.append(event_type)
    return {"user_id": uid, "existing": existing, "created": created}


_LABEL_RE = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")


def _is_public_ip(ip) -> bool:
    return bool(ip.is_global and not ip.is_multicast)


def _public_webhook_host(hostname):
    raw_host = (hostname or "").lower()
    if not raw_host or "%" in raw_host:
        return False
    host = raw_host[:-1] if raw_host.endswith(".") else raw_host
    if (
        not host
        or host.endswith(".")
        or "%" in host
        or host == "localhost"
        or host.endswith(".localhost")
    ):
        return False
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        ip = None
    if ip is not None:
        return _is_public_ip(ip)
    # Legacy/non-canonical IPv4 forms (127.1, 0x7f.1, 0177.0.0.1, integer)
    # are accepted by inet_aton; normalize and require a global unicast address.
    try:
        packed = socket.inet_aton(host)
    except OSError:
        packed = None
    if packed is not None:
        try:
            normalized = ipaddress.IPv4Address(socket.inet_ntoa(packed))
        except (OSError, ValueError):
            return False
        return _is_public_ip(normalized)
    labels = host.split(".")
    if len(labels) < 2 or len(host) > 253:
        return False
    if not all(_LABEL_RE.fullmatch(label) for label in labels):
        return False
    if all(label.isdigit() for label in labels):
        return False
    reserved_apex = (
        "localhost",
        "local",
        "internal",
        "invalid",
        "test",
        "example",
        "home.arpa",
    )
    if host in reserved_apex:
        return False
    reserved = (
        ".local",
        ".internal",
        ".invalid",
        ".test",
        ".example",
        ".home.arpa",
    )
    if host.endswith(reserved):
        return False
    return True


def validate_webhook_url(url):
    """Validate an X webhook URL: public HTTPS host, no explicit port or userinfo."""
    if not isinstance(url, str) or not url or len(url) > 2048:
        raise ActivityError("webhook URL is invalid")
    if any(ord(ch) <= 32 or 0x7F <= ord(ch) <= 0x9F for ch in url):
        raise ActivityError("webhook URL is invalid")
    try:
        parsed = urlsplit(url)
    except ValueError as exc:
        raise ActivityError("webhook URL is invalid") from exc
    if parsed.scheme.lower() != "https":
        raise ActivityError("webhook URL must be https")
    if not parsed.netloc or not parsed.hostname:
        raise ActivityError("webhook URL needs a host")
    if parsed.username is not None or parsed.password is not None or "@" in parsed.netloc:
        raise ActivityError("webhook URL must not include userinfo")
    if "%" in parsed.netloc:
        raise ActivityError("webhook URL host is invalid")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ActivityError("webhook URL has an invalid port") from exc
    if port is not None:
        raise ActivityError("webhook URL must not include an explicit port")
    hostport = parsed.netloc
    if hostport.startswith("["):
        end = hostport.find("]")
        if end == -1 or hostport[end + 1 :].startswith(":"):
            raise ActivityError("webhook URL must not include an explicit port")
    elif ":" in hostport:
        raise ActivityError("webhook URL must not include an explicit port")
    if parsed.query:
        raise ActivityError("webhook URL must not include a query")
    if parsed.fragment:
        raise ActivityError("webhook URL must not include a fragment")
    if not _public_webhook_host(parsed.hostname):
        raise ActivityError("webhook URL must use a public host")
    return url


def validate_webhook_id(webhook_id):
    if not isinstance(webhook_id, str) or not _WEBHOOK_ID_RE.fullmatch(webhook_id):
        raise ActivityError("webhook id must be numeric")
    return webhook_id


def list_webhooks():
    return _app_request("GET", "/webhooks")


def delete_webhook(webhook_id):
    webhook_id = validate_webhook_id(webhook_id)
    return _app_request("DELETE", f"/webhooks/{webhook_id}")


def validate_webhook(webhook_id):
    webhook_id = validate_webhook_id(webhook_id)
    return _app_request("PUT", f"/webhooks/{webhook_id}")


def register_webhook(url):
    url = validate_webhook_url(url)
    return _app_request("POST", "/webhooks", {"url": url})


def _plugin_version():
    """Read the version from the sibling plugin.yaml without a YAML dependency."""
    import os  # local import: this module stays free of module-level os

    manifest = os.path.join(os.path.dirname(os.path.abspath(__file__)), "plugin.yaml")
    try:
        with open(manifest, encoding="utf-8") as fh:
            for line in fh:
                # Top-level key only: indented keys belong to nested mappings.
                if not line.startswith("version:"):
                    continue
                value = line.split(":", 1)[1].strip().strip('"').strip("'")
                if value:
                    return value
                break
    except OSError:
        pass
    raise ActivityError("cannot determine version from plugin.yaml")


def _print_version():
    try:
        version = _plugin_version()
    except ActivityError:
        print("xbot: cannot determine version from plugin.yaml", file=sys.stderr)
        return 1
    print(f"xbot {version}")
    return 0


def main(argv=None):
    args_list = list(sys.argv[1:] if argv is None else argv)
    # Checked before argparse: the required subparser rejects a bare flag, and
    # reading plugin.yaml here needs no token, network, or environment setup.
    if "--version" in args_list:
        return _print_version()
    parser = argparse.ArgumentParser(description="Manage X Activity API subscriptions.")
    parser.add_argument(
        "--version", action="store_true", help="print the xbot version and exit"
    )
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

    sub.add_parser("webhook-list", help="list registered webhooks")
    p_wh_del = sub.add_parser("webhook-delete", help="delete one registered webhook")
    p_wh_del.add_argument("webhook_id")
    p_wh_val = sub.add_parser("webhook-validate", help="trigger a CRC validation for a webhook")
    p_wh_val.add_argument("webhook_id")

    args = parser.parse_args(argv)
    try:
        if args.command == "subscribe":
            out = subscribe_bot(args.user_id, tag=args.tag, webhook_id=args.webhook_id)
        elif args.command == "list":
            out = list_subscriptions()
        elif args.command == "delete":
            out = delete_subscription(args.subscription_id)
        elif args.command == "webhook-register":
            out = register_webhook(args.url)
        elif args.command == "webhook-list":
            out = list_webhooks()
        elif args.command == "webhook-delete":
            out = delete_webhook(args.webhook_id)
        elif args.command == "webhook-validate":
            out = validate_webhook(args.webhook_id)
        else:
            raise ActivityError("unknown command")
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
