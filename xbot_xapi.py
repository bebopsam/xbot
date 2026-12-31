"""xbot_xapi: a minimal, dependency-free X API v2 client.

Auth is selected automatically:
  - OAuth 2.0 user context (preferred): used when a user access token exists
    (XBOT_USER_ACCESS_TOKEN or the token file). This is required for apps
    created after 2026, because X disabled OAuth 1.0a for new apps and retires
    it on 2027-03-31.
  - OAuth 1.0a user context (legacy): used only when OAuth 2.0 is not present
    and XBOT_CONSUMER_KEY/XBOT_ACCESS_TOKEN are set.
  - App-only bearer (`auth="app"`): Activity webhook management and explicit
    operational endpoints.

All non-exempt requests go through one guarded attempt loop: the shared
rate-limit store reserves before HTTP and observes the status/headers after,
writes acquire the fenced per-account/action writer lease, and OAuth 2.0 401
refresh (and optional bounded GET retry) re-reserve every attempt. No internal
unguarded retry exists.

Stdlib only. Implements the calls xbot needs:
  - GET  /2/users/me
  - GET  /2/users/by/username/:username
  - GET  /2/users/:id/mentions
  - GET  /2/users/:id/tweets
  - GET  /2/tweets/:id
  - POST /2/tweets
  - POST /2/users/:id/likes and DELETE /2/users/:id/likes/:tweet_id
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import re
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen

import xbot_approval
import xbot_oauth2

API_BASE = os.environ.get("XBOT_API_BASE", "https://api.x.com/2")
TIMEOUT = float(os.environ.get("XBOT_HTTP_TIMEOUT", "20"))
USER_AGENT = "hermes-xbot/0.6.9 (+https://hermes-agent.nousresearch.com)"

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


MAX_ERROR_BODY_CHARS = 8192

_REPLY_NOT_SUMMONED_SLUG = "reply-not-summoned"


def _proven_reply_reason(fields) -> str:
    """Return a specific reason code only when the response proves it.

    The self-serve reply summon rule is identified solely by X's documented
    problem-type slug; prose mentioning "summon" is never treated as proof.
    """
    if not isinstance(fields, dict):
        return ""
    problem_type = str(fields.get("type") or "").strip().lower()
    slug = problem_type.rsplit("/", 1)[-1]
    if slug == _REPLY_NOT_SUMMONED_SLUG:
        return "x_api_403_reply_not_summoned"
    return ""


def _extract_error_fields(raw_body):
    """Parse only allowlisted X error fields from a bounded JSON body.

    Returns ``(fields, parsed_ok)``. Oversized, non-JSON, or non-object
    payloads yield empty fields so callers fall back to the bounded redacted
    body text. No header or unknown body key is ever copied.
    """
    if raw_body is None:
        return {}, False
    if isinstance(raw_body, (bytes, bytearray)):
        try:
            text = bytes(raw_body).decode("utf-8")
        except UnicodeDecodeError:
            return {}, False
    elif isinstance(raw_body, str):
        text = raw_body
    else:
        return {}, False
    if not text.strip():
        return {}, False
    if len(text) > MAX_ERROR_BODY_CHARS:
        return {}, False
    try:
        payload = json.loads(text)
    except (TypeError, ValueError):
        return {}, False
    if not isinstance(payload, dict):
        return {}, False
    sources = [payload]
    errors = payload.get("errors")
    if isinstance(errors, list) and errors:
        first = errors[0]
        if isinstance(first, dict):
            sources.append(first)
    fields = {}
    caps = {
        "type": 128,
        "title": 160,
        "detail": 300,
        "message": 300,
    }
    for source in sources:
        for key, cap in caps.items():
            if key in fields:
                continue
            value = source.get(key)
            if isinstance(value, str) and value.strip():
                cleaned = xbot_approval.safe_error(value, cap)
                if cleaned:
                    fields[key] = cleaned
    if "detail" not in fields and "message" in fields:
        fields["detail"] = fields.pop("message")
    else:
        fields.pop("message", None)
    return fields, True


class XApiError(Exception):
    def __init__(
        self,
        message,
        status=None,
        body=None,
        x_request_id=None,
        retry_after=None,
        phase=None,
        after_send=False,
        action=None,
        mutating=None,
        headers=None,
        error_type="",
        method="",
        endpoint="",
    ):
        super().__init__(message)
        self.status = status
        self.error_fields, _parsed = _extract_error_fields(body)
        # Fallback body is only kept when the payload is not a small parsed
        # JSON object with allowlisted fields, keeping records bounded.
        if body and not self.error_fields:
            self.body = xbot_approval.safe_error(body, 300)
        elif body:
            self.body = ""
        else:
            self.body = body
        self.x_request_id = xbot_approval.safe_token(x_request_id, 128)
        self.retry_after = retry_after
        self.headers = {}
        if isinstance(headers, dict):
            for key, value in headers.items():
                if value is None:
                    continue
                self.headers[str(key).strip().lower()] = xbot_approval.safe_error(
                    str(value), 256
                )
        if not self.x_request_id:
            self.x_request_id = xbot_approval.safe_token(
                self.headers.get("x-request-id", ""), 128
            )
        self.error_type = str(error_type or "")
        self.method = str(method or "").upper()
        self.endpoint = str(endpoint or "")
        self.after_send = bool(after_send or phase == "after_send")
        self.phase = str(phase or ("after_send" if self.after_send else "pre_send"))
        self.action = str(action or "")
        if mutating is None and not self.action:
            self.mutating = None
        elif mutating is None:
            self.mutating = self.action in ("post", "like")
        else:
            self.mutating = bool(mutating)

    @property
    def reason_code(self):
        """Effective reason code: one source for rendering and persistence.

        Computed on access because subclasses (RateLimitError) set ``kind``
        after ``super().__init__`` and the reply-not-summoned upgrade depends
        on parsed error fields.
        """
        kind = str(getattr(self, "kind", "") or "").strip().lower()
        if kind:
            return xbot_approval.safe_token(kind, 48)
        if str(self.status) == "403" and self.error_fields:
            proven = _proven_reply_reason(self.error_fields)
            if proven:
                return proven
        return self._default_reason_code()

    def _default_reason_code(self):
        kind = str(getattr(self, "kind", "") or "").strip().lower()
        if kind:
            return xbot_approval.safe_token(kind, 48)
        status_i = None
        try:
            if self.status is not None:
                status_i = int(self.status)
        except (TypeError, ValueError):
            status_i = None
        if status_i is not None:
            return f"x_api_{status_i}"
        error_type = str(self.error_type or "").strip().lower()
        if error_type:
            return xbot_approval.safe_token(error_type, 48)
        return "x_api_error"

    def format_error(self, limit: int = 300) -> str:
        """Bounded, redacted structured record for logs/audit/operator output."""
        try:
            message = Exception.__str__(self)
        except Exception:  # noqa: BLE001 - never fail while reporting
            message = "x api error"
        return xbot_approval.format_structured_error(
            message,
            status=self.status,
            action=self.action,
            method=self.method,
            endpoint=self.endpoint,
            reason_code=self.reason_code,
            error_fields=self.error_fields,
            body=self.body if isinstance(self.body, str) else "",
            x_request_id=self.x_request_id,
            limit=limit,
        )


class _NetworkFailure(Exception):
    def __init__(self, reason):
        super().__init__(reason)
        self.reason = str(reason or "network error")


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


def _headers_dict(headers) -> dict:
    out = {}
    if headers is None:
        return out
    items = None
    if hasattr(headers, "items"):
        try:
            items = list(headers.items())
        except Exception:  # noqa: BLE001
            items = None
    for key, value in items or []:
        if value is None:
            continue
        out[str(key).strip().lower()] = str(value).strip()
    return out


def _header_get(headers, name):
    return str((headers or {}).get(str(name).lower(), "") or "")


def _coerce_retry_after(value):
    text = str(value or "").strip()
    if not text:
        return None
    try:
        return int(float(text))
    except (TypeError, ValueError):
        return text


def _parse_json(body):
    try:
        parsed = json.loads(body or "{}")
    except (TypeError, ValueError):
        return {}
    return parsed if isinstance(parsed, (dict, list)) else {}


def _parse_success_json(
    body,
    *,
    method,
    path,
    status,
    x_request_id,
    endpoint_key="",
    action="",
    mutating=None,
):
    def _malformed(reason):
        return XApiError(
            f"malformed JSON response on {method} {path}: {reason}",
            status=status,
            x_request_id=x_request_id,
            phase="after_send",
            after_send=True,
            action=action,
            mutating=mutating,
        )

    try:
        parsed = json.loads(body if isinstance(body, str) else "")
    except (TypeError, ValueError):
        raise _malformed("decode failed") from None
    if not isinstance(parsed, (dict, list)):
        raise _malformed("unexpected payload type")
    if endpoint_key == "post":
        data = parsed.get("data") if isinstance(parsed, dict) else None
        if not isinstance(data, dict) or not str(data.get("id") or "").strip():
            raise _malformed("missing data.id")
    return parsed


def _raw_http(req, timeout):
    try:
        with urlopen(req, timeout=timeout) as resp:
            status = getattr(resp, "status", None)
            if status is None:
                try:
                    status = resp.getcode()
                except Exception:  # noqa: BLE001
                    status = 0
            headers = _headers_dict(getattr(resp, "headers", None))
            raw = resp.read()
            if isinstance(raw, (bytes, bytearray)):
                body = bytes(raw).decode("utf-8", errors="replace")
            else:
                body = str(raw or "")
            return xbot_oauth2.RawResponse(int(status or 0), headers, body)
    except HTTPError as exc:
        headers = _headers_dict(getattr(exc, "headers", None))
        try:
            raw = exc.read()
        except Exception:  # noqa: BLE001
            raw = b""
        if isinstance(raw, (bytes, bytearray)):
            body = bytes(raw).decode("utf-8", errors="replace")
        else:
            body = str(raw or "")
        with_headers = headers
        return xbot_oauth2.RawResponse(int(exc.code), with_headers, body)
    except URLError as exc:
        raise _NetworkFailure(xbot_approval.safe_error(str(exc.reason), 200))
    except (TimeoutError, OSError) as exc:
        raise _NetworkFailure(xbot_approval.safe_error(str(exc), 200))


def _send_oauth1(method, path, query, json_body):
    ck, cs, tk, ts = _creds()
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
    return _raw_http(req, TIMEOUT)


def _send_app(method, path, query, json_body, token):
    base_url = API_BASE.rstrip("/") + path
    params = {k: v for k, v in (query or {}).items() if v is not None}
    url = base_url + ("?" + urlencode(params, quote_via=quote) if params else "")
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "User-Agent": USER_AGENT,
    }
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = Request(url, data=data, headers=headers, method=method.upper())
    return _raw_http(req, TIMEOUT)


def _send_oauth2(method, path, query, json_body, token):
    try:
        return xbot_oauth2.send_api(method, path, query, json_body, token)
    except xbot_oauth2.OAuth2NetworkError as exc:
        raise _NetworkFailure(str(exc)) from None
    except xbot_oauth2.OAuth2Error as exc:
        raise XApiError(
            str(exc), status=getattr(exc, "status", None)
        ) from None


def _send_attempt(mode, method, path, query, json_body, token):
    if mode == "oauth2":
        return _send_oauth2(method, path, query, json_body, token)
    if mode == "oauth1":
        return _send_oauth1(method, path, query, json_body)
    if mode == "app":
        return _send_app(method, path, query, json_body, token)
    raise XApiError("missing credentials")


def _select_auth(auth) -> str:
    if auth is None or str(auth).strip().lower() in ("", "auto"):
        if xbot_oauth2.has_user_token():
            return "oauth2"
        if all(_creds()):
            return "oauth1"
        return "none"
    mode = str(auth).strip().lower()
    if mode not in ("oauth2", "oauth1", "app"):
        raise XApiError(f"unknown X auth mode: {mode}")
    return mode


def _mark_after_send(
    exc,
    *,
    status=None,
    x_request_id="",
    action=None,
    is_write=None,
):
    """Mark an error raised after an HTTP request was attempted/sent."""
    try:
        exc.phase = "after_send"
        exc.after_send = True
        if status is not None and getattr(exc, "status", None) is None:
            exc.status = status
        if x_request_id and not getattr(exc, "x_request_id", ""):
            exc.x_request_id = x_request_id
        if action is not None:
            exc.action = str(action or "")
        if is_write is not None:
            exc.mutating = bool(is_write)
        elif action is not None and not getattr(exc, "mutating", None):
            exc.mutating = str(action or "") in ("post", "like")
    except Exception:  # noqa: BLE001, S110
        pass
    return exc


def _parse_account_payload(payload):
    account = ""
    if isinstance(payload, dict):
        account = str((payload.get("data") or {}).get("id") or "").strip()
    if not account:
        raise XApiError("could not resolve X account id via /users/me")
    return account


def _run_guarded(
    rate_limit,
    *,
    profile,
    account_id,
    app_id,
    spec,
    mode,
    method,
    path,
    query,
    json_body,
    token,
    now,
    is_write,
    lease_owner=None,
    lease_fence=None,
    lease_handle=None,
    retries=0,
    token_holder=None,
):
    refreshed = False
    attempts = 0
    sent_any = False
    local_token = token
    if token_holder is not None:
        local_token = str(token_holder.get("token") or token)
        token_holder["token"] = local_token

    def _renew_auto_lease(after_send):
        if lease_handle is None:
            return
        try:
            lease_handle.renew(now=now)
        except rate_limit.RateLimitError as exc:
            if after_send:
                _mark_after_send(
                    exc, action=spec.action, is_write=is_write
                )
            else:
                exc.phase = "pre_send"
                exc.after_send = False
                exc.action = str(spec.action or "")
                exc.mutating = bool(is_write)
            raise

    while True:
        attempts += 1
        _renew_auto_lease(sent_any)
        reservation = rate_limit.reserve(
            profile,
            account_id,
            app_id,
            spec.endpoint_key,
            owner=lease_owner if is_write else None,
            fencing_token=lease_fence if is_write else None,
            now=now,
        )
        rid = reservation.reservation_id
        try:
            raw = _send_attempt(mode, method, path, query, json_body, local_token)
            sent_any = True
        except _NetworkFailure as exc:
            sent_any = True
            _renew_auto_lease(True)
            try:
                rate_limit.observe(
                    profile,
                    rid,
                    0,
                    headers={},
                    body=None,
                    owner=lease_owner if is_write else None,
                    fencing_token=lease_fence if is_write else None,
                    now=now,
                )
            except rate_limit.RateLimitError as obs_exc:
                raise _mark_after_send(
                    obs_exc, action=spec.action, is_write=is_write
                ) from obs_exc
            if spec.action == "read" and attempts <= retries:
                continue
            reason = str(exc.reason or "")
            error_type = (
                "timeout"
                if "time" in reason.lower() and ("out" in reason.lower() or "timed out" in reason.lower())
                or "timeout" in reason.lower()
                else "transport"
            )
            raise XApiError(
                f"network error on {method} {path}: {reason}",
                phase="after_send",
                after_send=True,
                action=spec.action,
                mutating=is_write,
                headers={},
                error_type=error_type,
                method=method,
                endpoint=path,
            )
        status = int(raw.status or 0)
        raw_xrid = _header_get(raw.headers, "x-request-id")
        _renew_auto_lease(True)
        try:
            outcome = rate_limit.observe(
                profile,
                rid,
                status,
                headers=raw.headers,
                body=raw.body,
                owner=lease_owner if is_write else None,
                fencing_token=lease_fence if is_write else None,
                now=now,
            )
        except rate_limit.RateLimitError as obs_exc:
            raise _mark_after_send(
                obs_exc,
                status=status,
                x_request_id=raw_xrid,
                action=spec.action,
                is_write=is_write,
            ) from obs_exc
        xrid = getattr(outcome, "x_request_id", "") or raw_xrid
        if 200 <= status < 300:
            return _parse_success_json(
                raw.body,
                method=method,
                path=path,
                status=status,
                x_request_id=xrid,
                endpoint_key=spec.endpoint_key,
                action=spec.action,
                mutating=is_write,
            )
        if status == 429:
            kind = getattr(outcome, "kind", "rate_limited")
            if kind not in ("usage_capped", "rate_limited"):
                kind = "rate_limited"
            raise rate_limit.RateLimitError(
                f"HTTP 429 on {method} {path}",
                kind=kind,
                status=429,
                retry_after=getattr(outcome, "retry_after", None),
                x_request_id=xrid,
                endpoint_key=spec.endpoint_key,
                account_id=account_id,
                app_id=app_id,
                phase="after_send",
                after_send=True,
                action=spec.action,
                mutating=is_write,
                headers=raw.headers,
            )
        if status == 402:
            raise rate_limit.RateLimitError(
                f"HTTP 402 on {method} {path}",
                kind="usage_capped",
                status=402,
                x_request_id=xrid,
                endpoint_key=spec.endpoint_key,
                account_id=account_id,
                app_id=app_id,
                phase="after_send",
                after_send=True,
                action=spec.action,
                mutating=is_write,
                headers=raw.headers,
            )
        if status == 401 and mode == "oauth2" and not refreshed:
            refreshed = True
            sent_token = local_token
            current_status = xbot_oauth2.expected_access_status(sent_token)
            if current_status is False:
                # A newer token replaced the one that got the 401: surface the
                # 401 without refreshing or touching the current token record.
                raise XApiError(
                    f"HTTP {status} on {method} {path}",
                    status=status,
                    body=raw.body,
                    x_request_id=xrid,
                    retry_after=_coerce_retry_after(
                        _header_get(raw.headers, "retry-after")
                    ),
                    phase="after_send",
                    after_send=True,
                    action=spec.action,
                    mutating=is_write,
                    headers=raw.headers,
                    method=method,
                    endpoint=path,
                )
            _renew_auto_lease(True)
            try:
                local_token = xbot_oauth2.refresh(expected_access=sent_token)
            except xbot_oauth2.OAuth2NetworkError as exc:
                raise XApiError(
                    str(exc),
                    status=401,
                    x_request_id=xrid,
                    headers=raw.headers,
                    phase="after_send",
                    after_send=True,
                    action=spec.action,
                    mutating=is_write,
                    error_type="refresh_network",
                )
            except xbot_oauth2.OAuth2Error as exc:
                raise XApiError(
                    str(exc),
                    status=401,
                    x_request_id=xrid,
                    headers=raw.headers,
                    phase="after_send",
                    after_send=True,
                    action=spec.action,
                    mutating=is_write,
                    error_type="refresh_auth",
                )
            except Exception as exc:  # noqa: BLE001
                message = xbot_approval.safe_error(str(exc))
                lower_message = message.lower()
                transient_refresh = (
                    isinstance(exc, (TimeoutError, OSError))
                    or "timeout" in lower_message
                    or "timed out" in lower_message
                    or "network" in lower_message
                    or "connection" in lower_message
                )
                raise XApiError(
                    message,
                    status=401,
                    x_request_id=xrid,
                    headers=raw.headers,
                    phase="after_send",
                    after_send=True,
                    action=spec.action,
                    mutating=is_write,
                    error_type="refresh_network" if transient_refresh else "refresh_auth",
                )
            if not local_token:
                raise XApiError(
                    "OAuth 2.0 refresh returned no access token",
                    status=401,
                    x_request_id=xrid,
                    headers=raw.headers,
                    phase="after_send",
                    after_send=True,
                    action=spec.action,
                    mutating=is_write,
                )
            if token_holder is not None:
                token_holder["token"] = local_token
            continue
        if status >= 500 and spec.action == "read" and attempts <= retries:
            continue
        raise XApiError(
            f"HTTP {status} on {method} {path}",
            status=status,
            body=raw.body,
            x_request_id=xrid,
            retry_after=_coerce_retry_after(
                _header_get(raw.headers, "retry-after")
            ),
            phase="after_send",
            after_send=True,
            action=spec.action,
            mutating=is_write,
            headers=raw.headers,
            method=method,
            endpoint=path,
        )


def _exempt_request(spec, mode, method, path, query, json_body, token):
    refreshed = False
    while True:
        try:
            raw = _send_attempt(mode, method, path, query, json_body, token)
        except _NetworkFailure as exc:
            raise XApiError(
                f"network error on {method} {path}: {exc.reason}",
                method=method,
                endpoint=path,
            )
        status = int(raw.status or 0)
        xrid = _header_get(raw.headers, "x-request-id")
        retry_after = _coerce_retry_after(_header_get(raw.headers, "retry-after"))
        if 200 <= status < 300:
            return _parse_success_json(
                raw.body,
                method=method,
                path=path,
                status=status,
                x_request_id=xrid,
                endpoint_key=spec.endpoint_key,
                action=spec.action,
            )
        if status == 401 and mode == "oauth2" and not refreshed:
            refreshed = True
            sent_token = token
            current_status = xbot_oauth2.expected_access_status(sent_token)
            if current_status is False:
                raise XApiError(
                    f"HTTP {status} on {method} {path}",
                    status=status,
                    body=raw.body,
                    x_request_id=xrid,
                    retry_after=retry_after,
                    headers=raw.headers,
                    method=method,
                    endpoint=path,
                )
            try:
                token = xbot_oauth2.refresh(expected_access=sent_token)
            except xbot_oauth2.OAuth2Error as exc:
                raise XApiError(str(exc), status=401, x_request_id=xrid)
            except Exception as exc:  # noqa: BLE001
                raise XApiError(
                    xbot_approval.safe_error(str(exc)),
                    status=401,
                    x_request_id=xrid,
                )
            if not token:
                raise XApiError(
                    "OAuth 2.0 refresh returned no access token",
                    status=401,
                    x_request_id=xrid,
                )
            continue
        raise XApiError(
            f"HTTP {status} on {method} {path}",
            status=status,
            body=raw.body,
            x_request_id=xrid,
            retry_after=retry_after,
            headers=raw.headers,
            method=method,
            endpoint=path,
        )


_NUMERIC_ID_RE = re.compile(r"^[1-9][0-9]{0,19}$")
_SNOWFLAKE_DIGITS_RE = re.compile(r"^[0-9]{1,20}$")
_UINT64_MAX = (1 << 64) - 1
X_SNOWFLAKE_EPOCH_MS = 1288834974657
RECENT_SEARCH_WINDOW_SECONDS = 7 * 24 * 60 * 60


def parse_snowflake_id(value):
    """Return a uint64 X snowflake int from bounded ASCII digits, else None."""
    if isinstance(value, bool) or value is None:
        return None
    if isinstance(value, int):
        if value < 0 or value > _UINT64_MAX:
            return None
        return value
    if not isinstance(value, str):
        return None
    if not _SNOWFLAKE_DIGITS_RE.fullmatch(value):
        return None
    parsed = int(value)
    if parsed > _UINT64_MAX:
        return None
    return parsed


def snowflake_timestamp_ms(value):
    """Return an X snowflake's creation time in Unix epoch milliseconds, else None."""
    parsed = parse_snowflake_id(value)
    if parsed is None:
        return None
    return (parsed >> 22) + X_SNOWFLAKE_EPOCH_MS


def clamp_recent_search_since_id(since_id, now=None):
    """Return ``since_id`` only when valid and inside X's 7-day recent-search window.

    Missing, malformed, out-of-uint64, or at-or-older cursors yield ``None`` so
    callers can omit ``since_id``; a recent cursor is passed through unchanged.
    Explicit ``since_id`` callers of the X API helpers are not clamped.
    """
    parsed = parse_snowflake_id(since_id)
    if parsed is None:
        return None
    timestamp_ms = (parsed >> 22) + X_SNOWFLAKE_EPOCH_MS
    now_seconds = time.time() if now is None else now
    now_ms = int(float(now_seconds) * 1000)
    if timestamp_ms <= now_ms - RECENT_SEARCH_WINDOW_SECONDS * 1000:
        return None
    return since_id


def _require_numeric_id(value, label="id") -> str:
    """Validate an X numeric snowflake ID before interpolating it into a URL path."""
    if isinstance(value, bool) or value is None:
        raise XApiError(f"invalid {label}")
    text = str(value).strip()
    if not _NUMERIC_ID_RE.fullmatch(text) or int(text) > _UINT64_MAX:
        raise XApiError(f"invalid {label}")
    return text


_USERNAME_RE = re.compile(r"^[A-Za-z0-9_]{1,15}$")


def _validate_api_path(path) -> str:
    """Reject query/fragment/percent/traversal smuggling in an X API path."""
    if not isinstance(path, str) or not path.startswith("/"):
        raise XApiError("invalid X API path")
    if "//" in path or any(ch in path for ch in ("?", "#", "\\", "%")) or any(
        ord(ch) <= 32 or ord(ch) >= 127 for ch in path
    ):
        raise XApiError("invalid X API path")
    segments = path.split("/")
    if any(seg in (".", "..") for seg in segments):
        raise XApiError("invalid X API path")
    return path


def request(
    method,
    path,
    query=None,
    json_body=None,
    *,
    auth=None,
    lease=None,
    writer_lease=None,
    owner=None,
    fencing_token=None,
    profile_home=None,
    now=None,
):
    """Make one guarded authenticated request to the X API (OAuth 2.0 preferred)."""
    import xbot_rate_limit as rate_limit

    path = _validate_api_path(path)
    spec = rate_limit.classify(method, path)
    profile = rate_limit.resolve_profile_home(profile_home)
    mode = _select_auth(auth)
    token = ""
    if mode == "none":
        raise XApiError(
            "missing credentials: set OAuth 2.0 (XBOT_CLIENT_ID + run "
            "`python3 xbot_auth.py login`) or legacy OAuth 1.0a "
            "(XBOT_CONSUMER_KEY/XBOT_CONSUMER_SECRET and XBOT_ACCESS_TOKEN/XBOT_ACCESS_SECRET)"
        )
    if mode == "oauth2":
        token = xbot_oauth2.get_access_token(refresh_expired=False)
        if not token:
            raise XApiError(
                "no OAuth 2.0 user token; run `python3 xbot_auth.py login`"
            )
    elif mode == "oauth1":
        if not all(_creds()):
            raise XApiError(
                "missing credentials: set OAuth 2.0 (XBOT_CLIENT_ID + run "
                "`python3 xbot_auth.py login`) or legacy OAuth 1.0a "
                "(XBOT_CONSUMER_KEY/XBOT_CONSUMER_SECRET and XBOT_ACCESS_TOKEN/XBOT_ACCESS_SECRET)"
            )
    elif mode == "app":
        token = xbot_oauth2.get_app_bearer_token()
        if not token:
            raise XApiError("set XBOT_APP_BEARER_TOKEN")

    if spec.exempt:
        return _exempt_request(spec, mode, method, path, query, json_body, token)

    app_id = rate_limit.app_id_from_env()
    is_write = spec.action in ("post", "like")
    write_owner = owner
    write_fence = fencing_token
    lease_arg = lease if lease is not None else writer_lease
    if lease_arg is not None:
        if write_owner is None:
            write_owner = getattr(lease_arg, "owner", None)
        if write_fence is None:
            write_fence = getattr(
                lease_arg, "fencing_token", getattr(lease_arg, "token", None)
            )
    account_id = os.environ.get("XBOT_USER_ID", "").strip()
    if not account_id:
        account_id = rate_limit.cached_account_id(profile, now=now)
    bootstrap_payload = None
    token_state = {"token": token}
    if not account_id:
        if is_write:
            lease_state = rate_limit.bootstrap_lease_decision(
                profile,
                spec.action,
                write_owner,
                write_fence,
                now=now,
            )
            if lease_state == "stale":
                raise rate_limit.RateLimitError(
                    "writer lease absent, expired, or stale",
                    kind="writer_lease_lost",
                    endpoint_key=spec.action,
                    account_id="",
                    app_id=app_id,
                )
            if lease_state == "busy":
                rate_limit._record_lease_event(
                    profile,
                    "lease_busy",
                    lease_name=f"x_writer:*:{spec.action}",
                    now=now,
                )
                raise rate_limit.RateLimitError(
                    "writer lease busy",
                    kind="writer_lease_busy",
                    endpoint_key=spec.action,
                    account_id="",
                    app_id=app_id,
                )
        blocked_kind = rate_limit.unresolved_endpoint_decision(
            profile, spec.endpoint_key, now=now
        )
        if blocked_kind:
            raise rate_limit.RateLimitError(
                "X API rate limit denied before account bootstrap",
                kind=blocked_kind,
                endpoint_key=spec.endpoint_key,
                account_id="",
                app_id=app_id,
            )

        needs_account = any(
            str(getattr(bs, "scope", "")) == "user" for bs in spec.buckets
        )
        if needs_account:

            def _fetch_account_guarded():
                nonlocal bootstrap_payload, token
                payload = _run_guarded(
                    rate_limit,
                    profile=profile,
                    account_id="",
                    app_id=app_id,
                    spec=rate_limit._spec_for_key("users_me_read"),
                    mode=mode,
                    method="GET",
                    path="/users/me",
                    query={"user.fields": "id,name,username"},
                    json_body=None,
                    token=token_state["token"],
                    now=now,
                    is_write=False,
                    retries=0,
                    token_holder=token_state,
                )
                bootstrap_payload = payload
                token = token_state["token"]
                try:
                    return _parse_account_payload(payload)
                except XApiError as exc:
                    raise _mark_after_send(
                        exc,
                        status=200,
                        action="read",
                        is_write=False,
                    )

            try:
                account_id = rate_limit.resolve_account_id(
                    profile, _fetch_account_guarded, now=now
                )
            except rate_limit.RateLimitError as exc:
                if bootstrap_payload is not None:
                    _mark_after_send(
                        exc, action=spec.action, is_write=is_write
                    )
                raise
            token = token_state["token"]
            if bootstrap_payload is not None:
                try:
                    rate_limit.adopt_bootstrap_account(
                        profile, "", account_id, now=now
                    )
                except rate_limit.RateLimitError as exc:
                    raise _mark_after_send(exc)
            if (
                spec.endpoint_key == "users_me_read"
                and str(method or "").strip().upper() == "GET"
                and bootstrap_payload is not None
            ):
                return bootstrap_payload
    auto_lease = None
    auto_lease_handle = None
    if is_write and write_owner is None and write_fence is None:
        budget = rate_limit.peek(
            profile, account_id, app_id, spec.endpoint_key, now=now
        )
        if not budget.allowed:
            raise rate_limit.RateLimitError(
                budget.reason or "X API rate limit denied",
                kind=budget.kind or "rate_limited",
                endpoint_key=spec.endpoint_key,
                account_id=account_id,
                app_id=app_id,
            )
        auto_lease = rate_limit.writer_lease(
            profile,
            account_id,
            spec.action,
            ttl=rate_limit.auto_writer_lease_ttl(profile),
            now=now,
        )
        auto_lease_handle = auto_lease.__enter__()
        write_owner = auto_lease_handle.owner
        write_fence = auto_lease_handle.fencing_token
    retries = (
        rate_limit._get_retries(profile) if spec.action == "read" else 0
    )
    try:
        return _run_guarded(
            rate_limit,
            profile=profile,
            account_id=account_id,
            app_id=app_id,
            spec=spec,
            mode=mode,
            method=method,
            path=path,
            query=query,
            json_body=json_body,
            token=token_state["token"],
            now=now,
            is_write=is_write,
            lease_owner=write_owner if is_write else None,
            lease_fence=write_fence if is_write else None,
            lease_handle=auto_lease_handle,
            retries=retries,
            token_holder=token_state,
        )
    finally:
        if auto_lease is not None:
            auto_lease.__exit__(None, None, None)


def _request_options(options):
    allowed = (
        "lease",
        "writer_lease",
        "owner",
        "fencing_token",
        "profile_home",
        "now",
    )
    return {key: options[key] for key in allowed if key in options}


def tweet_text(tweet):
    """Return a post's full body, preferring a non-empty note_tweet.text."""
    if not isinstance(tweet, dict):
        return ""
    note = tweet.get("note_tweet")
    if isinstance(note, dict):
        note_text = note.get("text")
        if isinstance(note_text, str) and note_text.strip():
            return note_text
    text = tweet.get("text")
    return text if isinstance(text, str) else ""


def tweet_entities(tweet):
    """Return post entities, preferring note_tweet.entities for long posts."""
    if not isinstance(tweet, dict):
        return {}
    note = tweet.get("note_tweet")
    if isinstance(note, dict):
        note_text = note.get("text")
        note_entities = note.get("entities")
        if (
            isinstance(note_text, str)
            and note_text.strip()
            and isinstance(note_entities, dict)
        ):
            return note_entities
    entities = tweet.get("entities")
    return entities if isinstance(entities, dict) else {}


def tweet_mentions(tweet):
    """Return mention entities from the entity source that covers the post body."""
    mentions = tweet_entities(tweet).get("mentions")
    if not isinstance(mentions, list):
        return []
    return [item for item in mentions if isinstance(item, dict)]


def tweet_base_entities(tweet):
    """Return only the base/legacy entities (never note_tweet.entities)."""
    if not isinstance(tweet, dict):
        return {}
    entities = tweet.get("entities")
    return entities if isinstance(entities, dict) else {}


def tweet_base_mentions(tweet):
    """Return base/legacy mention entities used for write authorization."""
    mentions = tweet_base_entities(tweet).get("mentions")
    if not isinstance(mentions, list):
        return []
    return [item for item in mentions if isinstance(item, dict)]


def whoami():
    return request("GET", "/users/me", {"user.fields": "id,name,username"})


def get_user_by_username(username):
    """Official GET /2/users/by/username/:username lookup (one user, $0.01)."""
    handle = str(username or "").strip().lstrip("@") if not isinstance(username, bool) else ""
    if not _USERNAME_RE.fullmatch(handle):
        raise XApiError("invalid username for lookup")
    return request(
        "GET",
        f"/users/by/username/{handle}",
        {"user.fields": "id,name,username"},
    )


def get_tweet(tweet_id):
    tid = _require_numeric_id(tweet_id, "tweet_id")
    return request(
        "GET",
        f"/tweets/{tid}",
        {
            "tweet.fields": "author_id,created_at,text,conversation_id,referenced_tweets,attachments,entities,note_tweet",
            "expansions": "author_id,attachments.media_keys",
            "media.fields": "type,url,preview_image_url,alt_text,width,height,variants",
            "user.fields": "username,name",
        },
    )


POLL_TOKEN_MAX_CHARS = 512


def get_mentions(user_id, since_id=None, max_results=5, *, pagination_token=None):
    uid = _require_numeric_id(user_id, "user_id")
    q = {
        "max_results": max(5, min(int(max_results), 100)),
        "tweet.fields": "author_id,created_at,text,conversation_id,referenced_tweets,attachments,entities,note_tweet",
        "expansions": "author_id,referenced_tweets.id,referenced_tweets.id.author_id,attachments.media_keys",
        "media.fields": "type,url,preview_image_url,alt_text,width,height",
        "user.fields": "username,name",
    }
    if since_id:
        q["since_id"] = str(since_id)
    if pagination_token is not None:
        token = (
            pagination_token
            if isinstance(pagination_token, str)
            else str(pagination_token)
        )
        if len(token) > POLL_TOKEN_MAX_CHARS:
            raise XApiError("pagination_token_too_long")
        if token:
            q["pagination_token"] = token
    return request("GET", f"/users/{uid}/mentions", q)


POLL_MAX_PAGES_DEFAULT = 5
POLL_MAX_PAGES_MIN = 1
POLL_MAX_PAGES_MAX = 10
POLL_PAGE_SIZE_DEFAULT = 100
POLL_PAGE_SIZE_MIN = 5
POLL_PAGE_SIZE_MAX = 100


def _validate_mentions_page(page, *, page_index, continuation_used):
    if not isinstance(page, dict):
        return "not_object"
    errors = page.get("errors")
    if errors:
        return "error_response"
    if "meta" not in page:
        return "missing_meta"
    meta = page.get("meta")
    if not isinstance(meta, dict):
        return "invalid_meta"
    if "next_token" in meta:
        next_raw = meta.get("next_token")
        if next_raw is not None and (
            isinstance(next_raw, bool)
            or not isinstance(next_raw, (str, int))
        ):
            return "invalid_next_token"
    result_count = None
    if "result_count" in meta:
        count = meta.get("result_count")
        if (
            isinstance(count, bool)
            or not isinstance(count, int)
            or count < 0
        ):
            return "invalid_result_count"
        result_count = count
    if "data" in page:
        data = page.get("data")
        if not isinstance(data, list):
            return "missing_data"
        if result_count is not None and result_count != len(data):
            return "invalid_result_count"
    elif result_count != 0:
        return "missing_data"
    return ""


def _mention_id_max(page):
    if not isinstance(page, dict):
        return None
    mentions = page.get("data")
    if not isinstance(mentions, list):
        return None
    best = None
    for mention in mentions:
        if not isinstance(mention, dict):
            continue
        raw = mention.get("id")
        if isinstance(raw, bool) or raw is None:
            continue
        text = str(raw).strip()
        if not text or not text.isdigit() or len(text) > 20:
            continue
        if int(text) >= 2**64:
            continue
        if best is None or int(text) > int(best):
            best = text
    return best


def _fetch_posts_paginated(
    fetch_page,
    since_id=None,
    *,
    max_results=POLL_PAGE_SIZE_DEFAULT,
    max_pages=POLL_MAX_PAGES_DEFAULT,
    pagination_token=None,
    on_page=None,
    page_label="mentions",
):
    """Fetch one newest-first post page sequence until exhausted or bounded.

    Each page is fetched, passed to ``on_page`` (before the next page fetch),
    and appended to the bounded ``pages`` list. A repeated pagination token,
    the page cap, or a fetch error stops the loop with a bounded reason; the
    caller must not advance the poll cursor unless ``complete`` is true.
    """
    page_size = max(
        POLL_PAGE_SIZE_MIN, min(int(max_results), POLL_PAGE_SIZE_MAX)
    )
    page_cap = max(POLL_MAX_PAGES_MIN, min(int(max_pages), POLL_MAX_PAGES_MAX))
    token = (
        pagination_token
        if isinstance(pagination_token, str)
        else (str(pagination_token) if pagination_token is not None else "")
    ) or None
    continuation_used = bool(token)
    if token and len(token) > POLL_TOKEN_MAX_CHARS:
        return {
            "pages": [],
            "page_count": 0,
            "max_id": None,
            "complete": False,
            "reason": "poll_malformed_pagination_token",
            "error": None,
            "failed_token": None,
            "next_token": None,
        }
    seen_tokens = set()
    if token:
        seen_tokens.add(token)
    pages = []
    max_id = None
    complete = False
    reason = ""
    error = None
    failed_token = None
    next_token = None
    for page_index in range(page_cap):
        failed_token = token
        kwargs = {"since_id": since_id, "max_results": page_size}
        if token:
            kwargs["pagination_token"] = token
        try:
            page = fetch_page(**kwargs)
        except Exception as exc:  # noqa: BLE001 - caller decides which errors are fatal
            reason = "poll_page_error"
            error = exc
            break
        page_error = _validate_mentions_page(
            page,
            page_index=page_index,
            continuation_used=continuation_used,
        )
        if page_error:
            reason = "poll_page_error"
            error = ValueError(f"malformed {page_label} page: {page_error}")
            break
        if "data" not in page:
            page = dict(page)
            page["data"] = []
        failed_token = None
        pages.append(page)
        page_max = _mention_id_max(page)
        if page_max is not None and (
            max_id is None or int(page_max) > int(max_id)
        ):
            max_id = page_max
        if on_page is not None:
            # Durable ingestion failure propagates: stop before fetching more.
            on_page(page)
        meta = page.get("meta")
        meta = meta if isinstance(meta, dict) else {}
        raw_next = meta.get("next_token")
        next_token = (
            raw_next
            if isinstance(raw_next, str)
            else (
                str(raw_next)
                if isinstance(raw_next, int) and not isinstance(raw_next, bool)
                else ""
            )
        ) or None
        if next_token and len(next_token) > POLL_TOKEN_MAX_CHARS:
            reason = "poll_malformed_pagination_token"
            next_token = None
            break
        if not next_token:
            complete = True
            reason = ""
            break
        if next_token in seen_tokens:
            reason = "poll_repeated_pagination_token"
            break
        if page_index == page_cap - 1:
            reason = "poll_page_cap_reached"
            break
        token = next_token
        seen_tokens.add(token)
        continuation_used = True
    return {
        "pages": pages,
        "page_count": len(pages),
        "max_id": max_id,
        "complete": bool(complete and not reason and error is None),
        "reason": reason,
        "error": error,
        "failed_token": failed_token,
        "next_token": next_token,
    }


def fetch_mentions_paginated(
    user_id,
    since_id=None,
    *,
    max_results=POLL_PAGE_SIZE_DEFAULT,
    max_pages=POLL_MAX_PAGES_DEFAULT,
    pagination_token=None,
    on_page=None,
):
    """Fetch mentions newest-first until exhausted or bounded."""
    return _fetch_posts_paginated(
        lambda **kwargs: get_mentions(user_id, **kwargs),
        since_id=since_id,
        max_results=max_results,
        max_pages=max_pages,
        pagination_token=pagination_token,
        on_page=on_page,
        page_label="mentions",
    )


def search_recent_mentions(
    bot_username,
    since_id=None,
    max_results=100,
    *,
    pagination_token=None,
):
    """Search recent posts mentioning a bot handle (fallback for stale mentions)."""
    handle = str(bot_username or "").strip().lower().lstrip("@")
    if not handle:
        raise XApiError("search_recent_mentions requires bot username")
    q = {
        "query": f"@{handle} -is:retweet",
        "max_results": max(10, min(int(max_results), 100)),
        "tweet.fields": (
            "author_id,created_at,text,conversation_id,referenced_tweets,"
            "attachments,entities,note_tweet"
        ),
        "expansions": (
            "author_id,referenced_tweets.id,"
            "referenced_tweets.id.author_id,attachments.media_keys"
        ),
        "media.fields": "type,url,preview_image_url,alt_text,width,height",
        "user.fields": "username,name",
    }
    if since_id:
        q["since_id"] = str(since_id)
    if pagination_token:
        token = str(pagination_token)
        if len(token) > POLL_TOKEN_MAX_CHARS:
            raise XApiError("pagination_token_too_long")
        q["pagination_token"] = token
    return request("GET", "/tweets/search/recent", q)


def fetch_search_recent_mentions_paginated(
    bot_username,
    since_id=None,
    *,
    max_results=POLL_PAGE_SIZE_DEFAULT,
    max_pages=POLL_MAX_PAGES_DEFAULT,
    pagination_token=None,
    on_page=None,
):
    """Fetch recent-search mention pages with the same bounded validation."""
    return _fetch_posts_paginated(
        lambda **kwargs: search_recent_mentions(bot_username, **kwargs),
        since_id=since_id,
        max_results=max_results,
        max_pages=max_pages,
        pagination_token=pagination_token,
        on_page=on_page,
        page_label="search",
    )


def get_user_tweets(
    user_id,
    max_results=20,
    *,
    since_id=None,
    pagination_token=None,
    include_replies=False,
    start_time=None,
    end_time=None,
    **options,
):
    q = {
        "max_results": max(5, min(int(max_results), 100)),
        "tweet.fields": "created_at,text,entities,note_tweet",
        "exclude": "retweets" if include_replies else "retweets,replies",
    }
    if since_id:
        q["since_id"] = str(since_id)
    if pagination_token:
        q["pagination_token"] = str(pagination_token)
    if start_time:
        q["start_time"] = str(start_time)
    if end_time:
        q["end_time"] = str(end_time)
    uid = _require_numeric_id(user_id, "user_id")
    opts = _request_options(options)
    if opts:
        return request("GET", f"/users/{uid}/tweets", q, **opts)
    return request("GET", f"/users/{uid}/tweets", q)


def _reconciliation_tweet_fields():
    return (
        "id,author_id,created_at,text,conversation_id,referenced_tweets,"
        "entities,attachments,note_tweet"
    )


def get_user_tweets_page(
    user_id,
    max_results=100,
    *,
    since_id=None,
    start_time=None,
    end_time=None,
    pagination_token=None,
    exclude_retweets=False,
    **options,
):
    """Official GET /2/users/:id/tweets including replies, one page."""
    q = {
        "max_results": max(5, min(int(max_results), 100)),
        "tweet.fields": _reconciliation_tweet_fields(),
    }
    if exclude_retweets:
        q["exclude"] = "retweets"
    if since_id:
        q["since_id"] = str(since_id)
    if start_time:
        q["start_time"] = str(start_time)
    if end_time:
        q["end_time"] = str(end_time)
    if pagination_token:
        q["pagination_token"] = str(pagination_token)
    uid = _require_numeric_id(user_id, "user_id")
    opts = _request_options(options)
    path = f"/users/{uid}/tweets"
    if opts:
        return request("GET", path, q, **opts)
    return request("GET", path, q)


# Reconciliation helper alias: never excludes replies.
get_user_tweets_including_replies = get_user_tweets_page


def get_liked_tweets(
    user_id,
    max_results=100,
    *,
    pagination_token=None,
    **options,
):
    """Official GET /2/users/:id/liked_tweets (requires like.read scope)."""
    q = {
        "max_results": max(5, min(int(max_results), 100)),
        "tweet.fields": _reconciliation_tweet_fields(),
    }
    if pagination_token:
        q["pagination_token"] = str(pagination_token)
    uid = _require_numeric_id(user_id, "user_id")
    opts = _request_options(options)
    path = f"/users/{uid}/liked_tweets"
    if opts:
        return request("GET", path, q, **opts)
    return request("GET", path, q)


def get_tweets_by_ids(tweet_ids, **options):
    """Official GET /2/tweets?ids=... lookup for 1-100 post ids."""
    if isinstance(tweet_ids, str):
        ids = [item.strip() for item in tweet_ids.split(",") if item.strip()]
    else:
        ids = [str(item).strip() for item in (tweet_ids or []) if str(item).strip()]
    ids = list(dict.fromkeys(ids))
    if not ids or len(ids) > 100:
        raise XApiError("get_tweets_by_ids requires 1 to 100 tweet ids")
    q = {
        "ids": ",".join(ids),
        "tweet.fields": _reconciliation_tweet_fields(),
    }
    opts = _request_options(options)
    if opts:
        return request("GET", "/tweets", q, **opts)
    return request("GET", "/tweets", q)


get_user_tweets_reconciliation = get_user_tweets_page
get_user_tweets_with_replies = get_user_tweets_page
get_liked_tweets_page = get_liked_tweets
get_tweets = get_tweets_by_ids


def search_recent(
    query,
    max_results=100,
    *,
    since_id=None,
    pagination_token=None,
    **options,
):
    """Bounded optional official GET /2/tweets/search/recent fallback."""
    q = {
        "query": str(query or ""),
        "max_results": max(10, min(int(max_results), 100)),
        "tweet.fields": _reconciliation_tweet_fields(),
    }
    if since_id:
        q["since_id"] = str(since_id)
    if pagination_token:
        q["pagination_token"] = str(pagination_token)
    opts = _request_options(options)
    if opts:
        return request("GET", "/tweets/search/recent", q, **opts)
    return request("GET", "/tweets/search/recent", q)


def post_tweet(text, reply_to=None, **options):
    body = {"text": text}
    if reply_to:
        body["reply"] = {"in_reply_to_tweet_id": str(reply_to)}
    opts = _request_options(options)
    if opts:
        return request("POST", "/tweets", json_body=body, **opts)
    return request("POST", "/tweets", json_body=body)


def like_tweet(user_id, tweet_id, **options):
    """Like one post via the official POST /2/users/:id/likes endpoint."""
    uid = _require_numeric_id(user_id, "user_id")
    tid = _require_numeric_id(tweet_id, "tweet_id")
    opts = _request_options(options)
    if opts:
        return request(
            "POST",
            f"/users/{uid}/likes",
            json_body={"tweet_id": tid},
            **opts,
        )
    return request(
        "POST",
        f"/users/{uid}/likes",
        json_body={"tweet_id": tid},
    )


def unlike_tweet(user_id, tweet_id, **options):
    """Remove a like via the official DELETE /2/users/:id/likes/:tweet_id endpoint."""
    uid = _require_numeric_id(user_id, "user_id")
    tid = _require_numeric_id(tweet_id, "tweet_id")
    opts = _request_options(options)
    if opts:
        return request(
            "DELETE",
            f"/users/{uid}/likes/{tid}",
            **opts,
        )
    return request(
        "DELETE",
        f"/users/{uid}/likes/{tid}",
    )


search_recent_tweets = search_recent


def estimate_cost(reads=0, user_reads=0, writes=0, urls=0, summoned=0) -> float:
    total = (
        reads * COSTS["post_read"]
        + user_reads * COSTS["user_read"]
        + writes * COSTS["post_create"]
        + urls * COSTS["post_create_url"]
        + summoned * COSTS["post_create_summoned"]
    )
    return round(total, 4)
