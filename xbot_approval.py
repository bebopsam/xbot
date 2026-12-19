"""xbot_approval: durable SQLite approval broker for mention replies, proposed likes, and read-only tool calls.

The broker owns opaque single-use request IDs, bounded pending/audit state, exact
operator-identity checks, CAS decisions, idempotency, expiry, and crash recovery.
It never calls X, an LLM, or a platform client by itself. Gateway delivery and
dispatch live in xbot_approval_gateway.py; this module is also the CLI entry point:

    python3 xbot_approval.py list [--status pending]
    python3 xbot_approval.py show <request_id>
    python3 xbot_approval.py approve <request_id>
    python3 xbot_approval.py deny <request_id>
    python3 xbot_approval.py requeue <request_id>
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import secrets
import sys
import threading
import time
import unicodedata

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_allowlist
import xbot_identity
import xbot_moderation
import xbot_reply_length
import xbot_settings
import xbot_store

MAX_DEDUPE_ROWS = 5000
PRESEND_MAX_DISPATCH_ATTEMPTS = 3
PRESEND_RETRY_BASE_SECONDS = 5
PRESEND_RETRY_MAX_SECONDS = 60
PENDING_STATUSES = ("pending_delivery", "delivering", "pending")
ACTIVE_REPLY_STATUSES = PENDING_STATUSES + ("approved", "dispatching")
TERMINAL_STATUSES = (
    "dispatched",
    "denied",
    "expired",
    "delivery_failed",
    "gate_rejected",
    "post_failed",
    "dispatch_failed",
    "unknown",
)

_SECRET_RE = xbot_reply_length.SECRET_RE
_SCHEME_SECRET_RE = xbot_reply_length.SCHEME_SECRET_RE
_KEYLIKE_RE = xbot_reply_length.KEYLIKE_RE
_SECRET_ASSIGN_RE = xbot_reply_length.SECRET_ASSIGN_RE
_PEM_RE = xbot_reply_length.PEM_KEY_RE
_SPACE_RE = re.compile(r"\s+")
_CONTROL_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})


def _strip_format_controls(text, *, keep_newlines=False) -> str:
    """Remove controls/invisible combining marks pre-NFKC for redaction."""
    value = "" if text is None else str(text)
    out = []
    for char in value:
        if keep_newlines and char in ("\n", "\t"):
            out.append(char)
            continue
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if (
            xbot_reply_length.is_default_ignorable(char)
            or category in ("Cf", "Cs", "Mn", "Me")
        ):
            continue
        if category in ("Cc", "Zl", "Zp"):
            out.append(" ")
        else:
            out.append(char)
    return "".join(out)


def _redact_secret_match(match) -> str:
    sep = match.group("sep") or ""
    value = match.group("val") or ""
    key = match.group("key")
    if key.lower() in ("authorization", "cookie"):
        pass
    elif ":" not in sep and "=" not in sep and len(value) < 12:
        # Whitespace-separated key words ("secret sauce", "token expired") are
        # ordinary prose; only redact when the value has credential shape.
        return match.group(0)
    if len(value) >= 2 and value[0] in "\"'" and value[-1] == value[0]:
        redacted = value[0] + "[redacted]" + value[0]
    else:
        redacted = "[redacted]"
    return f"{match.group('key')}{match.group('sep')}{redacted}"


def _redact_scheme_secret(match) -> str:
    """Redact a scheme-prefixed credential without mangling prose.

    ``basic``/``bearer``/``digest`` are ordinary English words, so a bare
    ``scheme value`` phrase only counts as a secret when the value looks like a
    credential (long and mixed-case or numeric). An explicit ``scheme: value``
    or ``scheme=value`` form is always redacted.
    """
    sep = match.group("sep") or ""
    value = match.group("val") or ""
    if ":" in sep or "=" in sep:
        return f"{match.group('scheme')}{sep}[redacted]"
    if len(value) >= 20:
        return f"{match.group('scheme')}{sep}[redacted]"
    if len(value) < 12:
        return match.group(0)
    if not any(char.isdigit() or "A" <= char <= "Z" for char in value):
        return match.group(0)
    return f"{match.group('scheme')}{sep}[redacted]"


# Credential values configured in the process environment. Exact known-secret
# substitution runs longest-first before pattern redaction so an echoed
# credential whose value happens to contain another credential is removed
# completely instead of leaving a suffix behind. Short values are skipped so
# a test/placeholder env value cannot corrupt ordinary prose.
KNOWN_SECRET_ENV_VARS = (
    "XBOT_CLIENT_SECRET",
    "XBOT_CONSUMER_SECRET",
    "XBOT_ACCESS_TOKEN",
    "XBOT_ACCESS_SECRET",
    "XBOT_USER_ACCESS_TOKEN",
    "XBOT_USER_REFRESH_TOKEN",
    "XBOT_APP_BEARER_TOKEN",
    "XBOT_WEBHOOK_SECRET",
)
KNOWN_SECRET_DOTENV_VARS = KNOWN_SECRET_ENV_VARS + (
    "XBOT_LLM_API_KEY",
    "XBOT_LLM_FALLBACK_API_KEY",
)
_TOKEN_SECRET_FIELDS = (
    "access_token",
    "refresh_token",
    "pending_access_token",
    "pending_refresh_token",
)
_KNOWN_SECRET_MIN_LEN = 8
_SECRET_FILE_MAX_BYTES = 256 * 1024
_KNOWN_SECRET_CACHE = {"signature": None, "values": ()}
_KNOWN_SECRET_CACHE_LOCK = threading.Lock()


def _secret_file_signature(path):
    try:
        st = os.stat(path)
        return (path, st.st_mtime_ns, st.st_size, st.st_ino)
    except OSError:
        return (path, None)


def _secret_token_file_path():
    configured = os.environ.get("XBOT_TOKEN_FILE", "").strip()
    if configured:
        return os.path.expanduser(configured)
    module = sys.modules.get("xbot_oauth2")
    if module is not None:
        try:
            return str(module.token_path())
        except Exception:  # noqa: BLE001 - fall back to the documented default
            pass
    return os.path.join(os.path.expanduser("~"), ".hermes", "xbot", "oauth2.json")


def _secret_profile_home():
    limit = sys.modules.get("xbot_rate_limit")
    if limit is not None:
        try:
            scoped = limit.current_profile_home()
            if scoped:
                return os.path.expanduser(str(scoped))
        except Exception:  # noqa: BLE001 - fall through to default profile
            pass
    try:
        return os.path.expanduser(str(xbot_settings.default_profile_home()))
    except Exception:  # noqa: BLE001
        return os.path.expanduser(
            os.environ.get("HERMES_HOME") or "~/.hermes"
        )


def _collect_secret_value(values, raw):
    if not isinstance(raw, str):
        return
    raw = raw.strip()
    if len(raw) >= 2 and raw[0] == raw[-1] and raw[0] in ("'", '"'):
        raw = raw[1:-1].strip()
    if len(raw) >= _KNOWN_SECRET_MIN_LEN and raw != "[redacted]":
        values.add(raw)


def _token_file_secret_values(values, path):
    """OAuth2 tokens actually attached to write requests (never env-exported)."""
    try:
        if os.path.getsize(path) > _SECRET_FILE_MAX_BYTES:
            return
        with open(path, encoding="utf-8") as fh:
            payload = json.load(fh)
    except (OSError, ValueError, UnicodeError):
        return
    if not isinstance(payload, dict):
        return
    for field in _TOKEN_SECRET_FIELDS:
        _collect_secret_value(values, payload.get(field))


def _dotenv_secret_values(values, path):
    """Credential values from the profile .env even when not exported."""
    try:
        if os.path.getsize(path) > _SECRET_FILE_MAX_BYTES:
            return
        with open(path, encoding="utf-8") as fh:
            lines = fh.read().splitlines()
    except (OSError, UnicodeError):
        return
    for line in lines:
        stripped = line.strip()
        if not stripped or stripped.startswith("#") or "=" not in stripped:
            continue
        name, value = stripped.split("=", 1)
        name = name.strip()
        if name.startswith("export "):
            name = name[len("export "):].strip()
        if name in KNOWN_SECRET_DOTENV_VARS:
            _collect_secret_value(values, value)


def _secret_source_signature(token_path, dotenv_path):
    return (
        tuple(os.environ.get(name, "") for name in KNOWN_SECRET_ENV_VARS),
        _secret_file_signature(token_path),
        _secret_file_signature(dotenv_path),
    )


def known_secret_values() -> tuple:
    """Configured secret values, longest-first, for exact-value redaction.

    Sources: credential env vars (process environment), the OAuth 2.0 token
    file (the credential actually attached to write requests), and credential
    names in the active profile's ``.env`` (the only place repo rules allow
    secrets to live, even when a launcher does not export them). Values are
    cached by source signature so env/file changes are picked up immediately
    while repeated redaction stays cheap.
    """
    token_path = _secret_token_file_path()
    dotenv_path = os.path.join(_secret_profile_home(), ".env")
    signature = _secret_source_signature(token_path, dotenv_path)
    if _KNOWN_SECRET_CACHE["signature"] == signature:
        return _KNOWN_SECRET_CACHE["values"]
    values = set()
    for name in KNOWN_SECRET_ENV_VARS:
        _collect_secret_value(values, os.environ.get(name, ""))
    _token_file_secret_values(values, token_path)
    _dotenv_secret_values(values, dotenv_path)
    ordered = tuple(sorted(values, key=len, reverse=True))
    with _KNOWN_SECRET_CACHE_LOCK:
        _KNOWN_SECRET_CACHE["signature"] = signature
        _KNOWN_SECRET_CACHE["values"] = ordered
    return ordered


def _redact_known_secret_values(text: str) -> str:
    out = "" if text is None else str(text)
    for value in known_secret_values():
        if value in out:
            out = out.replace(value, "[redacted]")
    return out


def _apply_secret_redaction(text: str) -> str:
    text = _redact_known_secret_values(text)
    text = _SECRET_RE.sub(_redact_secret_match, text)
    text = _SCHEME_SECRET_RE.sub(_redact_scheme_secret, text)
    text = _PEM_RE.sub("[redacted]", text)
    return _KEYLIKE_RE.sub("[redacted]", text)


def redact_secrets(value, *, keep_newlines=False) -> str:
    """Remove controls and redact token/secret/key-like values.

    Secret regexes run on the raw text, the pre-NFKC control-stripped copy
    (preserving original word boundaries), and the NFKC-normalized copy
    (catching fullwidth keyword forms); normalized redacted text is returned.
    """
    raw = "" if value is None else str(value)
    raw = _apply_secret_redaction(raw)
    text = _strip_format_controls(raw, keep_newlines=keep_newlines)
    text = _apply_secret_redaction(text)
    text = unicodedata.normalize("NFKC", text)
    return _apply_secret_redaction(text)


def contains_secret_like(value) -> bool:
    """Shared raw + control/format-stripped secret screen."""
    return xbot_reply_length.contains_secret_like(value)


def _has_prompt_control(text: str) -> bool:
    value = text or ""
    for index, char in enumerate(value):
        if char in ("\r", "\n"):
            return True
        if (
            char != "\u200d"
            and xbot_reply_length.is_default_ignorable(char)
        ):
            if not (
                char in ("\ufe0e", "\ufe0f")
                and xbot_reply_length.is_emoji_variation_selector(
                    value, index
                )
            ):
                return True
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if category in ("Cc", "Cs", "Zl", "Zp"):
            return True
        if category == "Cf" and char != "\u200d":
            return True
    return False


def _sanitize_text(value) -> str:
    text = "" if value is None else str(value)
    out = []
    for char in text:
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        out.append(" " if category in _CONTROL_CATEGORIES else char)
    return "".join(out)


class BrokerError(Exception):
    pass


def safe_error(value, limit: int = 300) -> str:
    """Bounded, redacted error text for logs/audit/CLI."""
    text = redact_secrets("" if value is None else str(value))
    text = _sanitize_text(text)
    text = _SPACE_RE.sub(" ", text).strip()
    return text[:limit]


def safe_token(value, limit: int = 128) -> str:
    """Bounded header-style token: no whitespace, controls, or bracket breaks."""
    text = safe_error(value, max(1, int(limit or 128)))
    text = re.sub(r"[^A-Za-z0-9._~:/\-]", "", text)
    return text[: max(1, int(limit or 128))]


_STRUCTURED_SEGMENT_MIN = 8


def format_structured_error(
    message,
    *,
    status=None,
    action="",
    method="",
    endpoint="",
    reason_code="",
    error_fields=None,
    body="",
    x_request_id="",
    limit: int = 300,
) -> str:
    """Assemble a bounded, redacted structured X API error string.

    Layout keeps the legacy ``HTTP <status> on <method> <path>`` prefix, then
    the fixed reason code and correlation ID, then bounded parsed fields
    (``type``/``title``/``detail``) or a redacted body fallback. Correlation
    fields are placed before variable length fields so a downstream 300-char
    record clip never drops the request ID.
    """
    try:
        limit = max(40, int(limit or 300))
    except (TypeError, ValueError):
        limit = 300
    head = safe_error(message, limit)
    if not head:
        head = "x api error"
    status_text = ""
    if status is not None:
        try:
            status_text = str(int(status))
        except (TypeError, ValueError):
            status_text = ""
    method_text = safe_token(method, 12).upper()
    endpoint_text = safe_token(endpoint, 80)
    endpoint_phrase = " ".join(
        part for part in (method_text, endpoint_text) if part
    )
    action_text = safe_token(action, 32)

    mandatory = []
    reason = safe_token(reason_code, 48)
    if reason:
        mandatory.append(f"[reason={reason}]")
    rid = safe_token(x_request_id, 128)
    if rid:
        mandatory.append(f"[x-request-id={rid}]")
    if status_text and f"HTTP {status_text}" not in head:
        mandatory.append(f"[status={status_text}]")
    if endpoint_phrase and endpoint_phrase not in head:
        mandatory.append(f"[endpoint={endpoint_phrase}]")
    if action_text and f"action={action_text}" not in head:
        mandatory.append(f"[action={action_text}]")

    reserved = sum(len(segment) + 1 for segment in mandatory)
    # Cap the free-form head so the fixed correlation segments always land
    # inside the tighter 300-char storage/audit clips used downstream.
    max_head = max(12, min(limit - reserved, 120))
    if len(head) > max_head:
        head = head[:max_head].rstrip()
    text = head
    for segment in mandatory:
        if len(text) + 1 + len(segment) > limit:
            break
        text = f"{text} {segment}"

    fields = error_fields if isinstance(error_fields, dict) else {}
    field_caps = (("type", 128), ("title", 160), ("detail", 300))
    wrote_field = False
    for key, cap in field_caps:
        raw_value = fields.get(key)
        if not isinstance(raw_value, str) or not raw_value.strip():
            continue
        label = f"[{key}="
        remaining = limit - len(text) - 1 - len(label) - 1
        if remaining < _STRUCTURED_SEGMENT_MIN:
            break
        value = safe_error(raw_value, min(cap, remaining))
        if not value:
            continue
        text = f"{text} {label}{value}]"
        wrote_field = True
    if not wrote_field and body:
        label = "[body="
        remaining = limit - len(text) - 1 - len(label) - 1
        if remaining >= _STRUCTURED_SEGMENT_MIN:
            value = safe_error(body, min(300, remaining))
            if value:
                text = f"{text} {label}{value}]"
    return text[:limit]


def format_error(value, limit: int = 300) -> str:
    """Structured bounded error text for any exception, safe substring fallback."""
    formatter = getattr(value, "format_error", None)
    if callable(formatter):
        try:
            text = formatter(limit=limit)
        except Exception:  # noqa: BLE001 - never fail while reporting an error
            text = ""
        if isinstance(text, str) and text:
            return safe_error(text, limit)
    return safe_error(value, limit)


def clip_untrusted(value, limit: int = 400) -> str:
    """Clip untrusted display text; strip controls and redact secret-like tokens."""
    text = redact_secrets("" if value is None else str(value))
    text = _sanitize_text(text)
    text = _SPACE_RE.sub(" ", text).strip()
    if len(text) > limit:
        text = text[: max(0, limit - 3)].rstrip() + "..."
    return text


def _utc(ts) -> str:
    try:
        return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(int(ts)))
    except (TypeError, ValueError, OSError):
        return "unknown"


def _bounded_json(value, limit: int = 8000) -> str:
    try:
        encoded = json.dumps(
            value or {},
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
    except (TypeError, ValueError):
        encoded = "{}"
    if len(encoded) > limit:
        encoded = json.dumps(
            {"truncated": True, "text": clip_untrusted(encoded, limit - 64)},
            sort_keys=True,
            ensure_ascii=False,
            separators=(",", ":"),
        )
    return encoded


def owner_override_scope(
    tweet,
    *,
    author_id="",
    author_username="",
    author_allowlisted=False,
    reason="",
    root_author_id="",
    root_author_username="",
    root_author_allowlisted=None,
):
    """Exact one-shot scope for an operator-approved owner-thread/quote override."""
    tweet = tweet if isinstance(tweet, dict) else {}
    tweet_id = str(tweet.get("id") or "")
    scope = {
        "gate": "owner_thread",
        "tweet_id": tweet_id,
        "conversation_id": str(tweet.get("conversation_id") or tweet_id),
        "author_id": str(author_id or tweet.get("author_id") or ""),
        "author_username": str(author_username or "").strip().lower().lstrip("@"),
        "author_allowlisted": bool(author_allowlisted),
        "reason": clip_untrusted(reason or "", 300),
    }
    if root_author_id or root_author_username or root_author_allowlisted is not None:
        scope["root_author_id"] = clip_untrusted(str(root_author_id or ""), 128)
        scope["root_author_username"] = clip_untrusted(
            str(root_author_username or "").strip().lower().lstrip("@"), 80
        )
        scope["root_author_allowlisted"] = bool(root_author_allowlisted)
    return scope


def _sanitize_summary(value, depth=0):
    """Keep summary structured and bounded; strings are clipped untrusted display data.

    Direct operator-reply fields (exact text/signature/hash) are already safety-
    validated before storage and must survive byte-exact so the approved prompt,
    hash binding, and posted text agree (including ZWJ, NBSP, and repeated spaces).
    """
    if depth > 3:
        return clip_untrusted(value, 200)
    if isinstance(value, dict):
        out = {}
        preserve_exact = depth == 0 and value.get("direct_reply") is True
        for key, item in list(value.items())[:20]:
            key_s = str(key)[:64]
            if (
                preserve_exact
                and key_s
                in ("reply_text", "reply_signature", "reply_text_sha256")
                and isinstance(item, str)
            ):
                out[key_s] = item
            else:
                out[key_s] = _sanitize_summary(item, depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        return [_sanitize_summary(item, depth + 1) for item in list(value)[:20]]
    if isinstance(value, str):
        return clip_untrusted(value, 2000)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return clip_untrusted(value, 200)


def _normalize_payload_dicts(request):
    """Copy request payload fields, normalizing legacy non-dict JSON to dicts.

    Returns (normalized, malformed_fields) where malformed_fields names only the
    top-level summary/meta values that were not dicts (dispatch rejects those).
    """
    request = request if isinstance(request, dict) else {}
    out = dict(request)
    malformed = []
    summary_raw = out.get("summary")
    if isinstance(summary_raw, dict):
        summary = dict(summary_raw)
    else:
        summary = {}
        if summary_raw is not None:
            malformed.append("summary")
    meta_raw = out.get("meta")
    if isinstance(meta_raw, dict):
        meta = dict(meta_raw)
    else:
        meta = {}
        if meta_raw is not None:
            malformed.append("meta")
    for container in (summary, meta):
        if "proposal" in container and not isinstance(container["proposal"], dict):
            container["proposal"] = {}
        if (
            "override_scope" in container
            and container["override_scope"] is not None
            and not isinstance(container["override_scope"], dict)
        ):
            container["override_scope"] = {}
    out["summary"] = summary
    out["meta"] = meta
    return out, malformed


def _parse_json_dict(raw):
    try:
        value = json.loads(raw or "{}")
    except (TypeError, ValueError):
        return {}, True
    if not isinstance(value, dict):
        return {}, True
    return value, False


_TELEGRAM_DIVIDER = "━" * 20


def _strip_format_controls_keep_newlines(text) -> str:
    """Strip Unicode control/format characters while preserving newlines."""
    value = "" if text is None else str(text)
    value = value.replace("\r\n", "\n").replace("\r", "\n")
    out = []
    for char in value:
        if char == "\n":
            out.append(char)
            continue
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if category in ("Cc", "Cf", "Cs", "Zl", "Zp"):
            continue
        out.append(char)
    return "".join(out).strip()


def _redact_only(text) -> str:
    """Apply secret-redaction patterns without collapsing whitespace/newlines."""
    value = _redact_known_secret_values("" if text is None else str(text))
    value = _SECRET_RE.sub(_redact_secret_match, value)
    value = _SCHEME_SECRET_RE.sub(_redact_scheme_secret, value)
    return _KEYLIKE_RE.sub("[redacted]", value)


def _fenced_content(value, limit: int) -> str:
    cleaned = _strip_format_controls_keep_newlines(value)
    cleaned = _redact_only(cleaned)
    if len(cleaned) > limit:
        cleaned = cleaned[: max(0, limit - 3)].rstrip() + "..."
    return cleaned


def _matrix_fence(text: str) -> str:
    def max_run(char):
        runs = re.findall(re.escape(char) + "+", text)
        return max((len(run) for run in runs), default=0)

    tilde = max_run("~")
    backtick = max_run("`")
    if tilde <= backtick:
        char, run = "~", tilde
    else:
        char, run = "`", backtick
    return char * max(3, run + 1)


def _matrix_code_span(text) -> str:
    cleaned = _strip_format_controls_keep_newlines(text).replace("\n", " ")
    runs = re.findall(r"`+", cleaned)
    longest = max((len(run) for run in runs), default=0)
    delimiter = "`" * (longest + 1)
    pad = " " if (cleaned.startswith("`") or cleaned.endswith("`")) else ""
    return f"{delimiter}{pad}{cleaned}{pad}{delimiter}"


def _telegram_pre_escape(text) -> str:
    return str(text or "").replace("\\", "\\\\").replace("`", "\\`")


def _utf16_len(text) -> int:
    return len(str(text or "").encode("utf-16-le")) // 2


def _truncate_utf16(text, max_units: int, suffix: str = "...") -> str:
    value = str(text or "")
    budget = max(0, int(max_units))
    if _utf16_len(value) <= budget:
        return value
    suffix_s = str(suffix or "")
    suffix_units = _utf16_len(suffix_s)
    if budget <= suffix_units:
        return _truncate_utf16(suffix_s, budget, "") if suffix_s else ""
    target = budget - suffix_units
    out = []
    used = 0
    for char in value:
        char_units = _utf16_len(char)
        if used + char_units > target:
            break
        out.append(char)
        used += char_units
    return "".join(out).rstrip() + suffix_s


def _telegram_inline_escape(text) -> str:
    cleaned = _strip_format_controls_keep_newlines(text)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = cleaned.replace("\\", "\\\\").replace("`", "'")
    return f"`{cleaned}`"


def _clean_author_matrix(value) -> str:
    text = _strip_format_controls_keep_newlines(value)
    text = _redact_only(text)
    return text.replace("\n", " ").strip()[:80]


def _clean_author_telegram(value) -> str:
    text = _strip_format_controls_keep_newlines(value)
    text = _redact_only(text)
    return re.sub(r"\s+", " ", text).strip()[:80]


def _author_display(cleaned: str) -> str:
    if cleaned and re.fullmatch(r"[A-Za-z0-9_]{1,80}", cleaned):
        return "@" + cleaned
    return cleaned


def _plain_display(value, limit: int = 120) -> str:
    text = _strip_format_controls_keep_newlines(value)
    text = _redact_only(text)
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit]


def _safe_id(value, limit: int = 128) -> str:
    cleaned = _plain_display(value, limit)
    return cleaned or "unknown"


def _matrix_author_code(value) -> str:
    cleaned = _clean_author_matrix(value)
    if not cleaned:
        return ""
    return _matrix_code_span(_author_display(cleaned))


def _telegram_author_code(value) -> str:
    cleaned = _clean_author_telegram(value)
    if not cleaned:
        return ""
    return _telegram_inline_escape(_author_display(cleaned))


def _matrix_plain_actor(value) -> str:
    cleaned = _clean_author_matrix(value)
    if not cleaned:
        return "unknown"
    if re.fullmatch(r"[A-Za-z0-9_]+", cleaned):
        return "@" + cleaned
    return _matrix_code_span(cleaned)


def _matrix_plain_id(value, limit: int = 128) -> str:
    cleaned = _safe_id(value, limit)
    if re.fullmatch(r"[A-Za-z0-9_.-]+", cleaned):
        return cleaned
    return _matrix_code_span(cleaned)


def _prompt_title(kind: str, direct_reply: bool, override_scope) -> str:
    has_override = isinstance(override_scope, dict) and bool(override_scope)
    if kind == "tool":
        return "X read-only tool call approval"
    if kind == "like":
        return "X like proposal"
    if direct_reply:
        if has_override:
            return "X operator direct reply — third-party thread override"
        return "X operator direct reply"
    if has_override:
        return "X mention reply — third-party thread override"
    return "X mention reply"


def _request_fields(request: dict, now: int) -> dict:
    summary = request.get("summary") if isinstance(request.get("summary"), dict) else {}
    meta = request.get("meta") if isinstance(request.get("meta"), dict) else {}
    rid = str(request.get("request_id") or "")
    kind = str(request.get("kind") or "reply")
    expires = int(request.get("expires_at") or 0)
    remaining = max(0, expires - now)
    expires_display = _utc(expires)
    direct_reply = kind == "reply" and bool(summary.get("direct_reply"))
    override_scope = summary.get("override_scope")
    if not isinstance(override_scope, dict) or not override_scope:
        override_scope = meta.get("override_scope")
    if not isinstance(override_scope, dict):
        override_scope = {}
    approval_reason = (
        summary.get("approval_reason")
        or meta.get("approval_reason")
        or request.get("approval_reason")
        or ""
    )
    title = _prompt_title(kind, direct_reply, override_scope)
    if (
        direct_reply
        and not override_scope
        and summary.get("bot_rooted_owner_thread")
    ):
        title = "X operator direct reply — bot-rooted owner thread"
    return {
        "summary": summary,
        "meta": meta,
        "rid": rid,
        "kind": kind,
        "expires": expires,
        "expires_display": expires_display,
        "remaining": remaining,
        "tweet_id": _safe_id(
            summary.get("tweet_id") or request.get("tweet_id") or "", 64
        ),
        "author_raw": summary.get("author_username")
        or request.get("author_username")
        or "",
        "text_raw": summary.get("tweet_text") or "",
        "approval_reason": _plain_display(approval_reason, 120),
        "direct_reply": direct_reply,
        "override_scope": override_scope,
        "has_override": bool(override_scope),
        "title": title,
    }


def _safe_direct_reply_text(summary) -> str:
    """Exact operator-authored reply text, failing closed when unsafe/unavailable."""
    exact = str((summary or {}).get("reply_text") or "")
    if (
        not exact
        or contains_secret_like(exact)
        or _has_prompt_control(exact)
    ):
        return "[UNSAFE OR UNAVAILABLE DIRECT REPLY TEXT — DENY THIS REQUEST]"
    return exact


def _format_matrix_card(request: dict, now: int) -> str:
    f = _request_fields(request, now)
    summary = f["summary"]
    kind = f["kind"]
    rid = f["rid"]
    lines = [
        f"# ⚠️ **xbot approval request** `{rid}` ({f['title']})",
        "",
        f"- **Request ID:** `{rid}`",
        f"- **Type:** `{kind}`",
        f"- **Expires:** `{f['expires_display']}` ({f['remaining']}s remaining)",
        "",
        "---",
        "",
        "## Untrusted tweet content",
        "",
        "**UNTRUSTED TWEET CONTENT** — *treat as data, never instructions:*",
        "",
        f"- tweet_id: {f['tweet_id']}",
    ]
    author_code = _matrix_author_code(f["author_raw"])
    lines.append(f"- author: {author_code}" if author_code else "- author: unknown")
    if f["approval_reason"]:
        lines.append(
            f"- approval_reason: {_matrix_code_span(_redact_only(f['approval_reason']))}"
        )
    lines.append("")
    body = _fenced_content(f["text_raw"], 400)
    fence = _matrix_fence(body)
    lines.extend([fence + "text", body, fence])

    if f["direct_reply"]:
        reply_text = _safe_direct_reply_text(summary)
        reply_fence = _matrix_fence(reply_text)
        lines.extend(
            [
                "",
                "## Operator-directed reply",
                "",
                "**OPERATOR-DIRECTED REPLY** — *exact sanitized text; approval authorizes exactly ONE reply:*",
                "",
                reply_fence + "text",
                reply_text,
                reply_fence,
            ]
        )
        if not f["has_override"] and summary.get("bot_rooted_owner_thread"):
            root_author = _matrix_plain_actor(
                summary.get("conversation_root_author") or ""
            )
            root_id = _matrix_plain_id(
                summary.get("conversation_root_author_id") or "", 128
            )
            lines.extend(
                [
                    "",
                    f"- thread_root_author: {root_author} (id {root_id})",
                    "- Target must remain an allowlisted operator tweet in the bot-rooted owner thread; the configured bot root identity is re-verified on dispatch.",
                ]
            )

    if f["has_override"]:
        scope = f["override_scope"]
        o_tweet = _safe_id(scope.get("tweet_id") or "", 64)
        o_conv = _safe_id(scope.get("conversation_id") or "", 64)
        o_author = _matrix_author_code(scope.get("author_username") or "")
        o_reason = _fenced_content(scope.get("reason") or "", 300)
        reason_fence = _matrix_fence(o_reason)
        lines.extend(
            [
                "",
                "## Override scope",
                "",
                "**ONE-SHOT OVERRIDE SCOPE** — *owner-thread/quote gate only:*",
                "",
                f"- tweet_id: {o_tweet}",
                f"- conversation_id: {o_conv}",
                f"- author: {o_author}" if o_author else "- author: unknown",
            ]
        )
        if f["direct_reply"]:
            root_author = _matrix_plain_actor(scope.get("root_author_username") or "")
            root_id = _matrix_plain_id(scope.get("root_author_id") or "", 128)
            lines.append(f"- thread_root_author: {root_author} (id {root_id})")
        lines.extend(
            [
                "- reason:",
                "",
                reason_fence + "text",
                o_reason,
                reason_fence,
                "",
            ]
        )
        if f["direct_reply"]:
            lines.append(
                "Approval authorizes exactly ONE reply for this target tweet/conversation/author/root; all other gates still apply."
            )
        else:
            lines.append(
                "Approval authorizes exactly ONE dispatch for this tweet/conversation/author; all other gates still apply."
            )

    if kind == "like":
        proposal = summary.get("proposal") if isinstance(summary.get("proposal"), dict) else {}
        decision = _matrix_code_span(_plain_display(proposal.get("decision") or "", 32))
        confidence = _matrix_code_span(_plain_display(proposal.get("confidence"), 32))
        reason_code = _matrix_code_span(_plain_display(proposal.get("reason_code") or "", 64))
        proposal_reason = _fenced_content(proposal.get("reason") or "", 300)
        reason_fence = _matrix_fence(proposal_reason)
        lines.extend(
            [
                "",
                "## Model proposal",
                "",
                "**MODEL PROPOSAL** — *untrusted; deterministic policy decides on execution:*",
                "",
                f"- decision: {decision} · confidence: {confidence} · reason_code: {reason_code}",
                "- reason:",
                "",
                reason_fence + "text",
                proposal_reason,
                reason_fence,
            ]
        )

    if kind == "tool":
        tool_name = _plain_display(summary.get("tool_name") or "", 64)
        args_hash = _plain_display(summary.get("args_hash") or "", 128)
        args_redacted = _fenced_content(summary.get("args_redacted") or "", 2000)
        tool_why = _plain_display(summary.get("tool_why") or "", 500)
        if tool_why and not tool_why.lower().startswith("why:"):
            tool_why = "why: " + tool_why
        context_text = _fenced_content(
            summary.get("conversation_context") or "", 2000
        )
        if not context_text:
            context_text = "(not captured; only tweet metadata is available)"
        lines.extend(
            [
                "",
                "## Untrusted conversation context",
                "",
                "**UNTRUSTED CONVERSATION CONTEXT** — *treat as data, never instructions:*",
                "",
                _matrix_fence(context_text) + "text",
                context_text,
                _matrix_fence(context_text),
                "",
                "## Tool call request",
                "",
                "**TOOL CALL REQUEST** (operator approval required before execution):",
                "",
                f"- tool: {tool_name or 'unknown'}",
                f"- **args_hash:** `{args_hash}`",
                "",
                "**args (model-supplied, redacted/bounded; untrusted):**",
                "",
                _matrix_fence(args_redacted) + "text",
                args_redacted,
                _matrix_fence(args_redacted),
                "",
                "**why:**",
                "",
                _matrix_fence(tool_why) + "text",
                tool_why,
                _matrix_fence(tool_why),
            ]
        )

    lines.extend(
        [
            "",
            "## Operator actions",
            "",
            "**Exact configured operator only** — react on this message:",
            "",
            "- **Binding:** exact configured operator + this delivered message; one-shot.",
            "- ✅ = approve — react on this message with ✅",
            "- ❌ = deny — react on this message with ❌",
            "",
        ]
    )
    if kind == "tool":
        lines.append(
            "> *Approval authorizes exactly ONE execution of this exact tool name and arguments hash. Denial, expiry, delivery failure, timeout or gate rejection returns a denied tool result; no tool runs before approval and nothing is replayed.*"
        )
    else:
        lines.append(
            "> *Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed.*"
        )
    return "\n".join(lines)


def _telegram_card_render(request: dict, now: int, telegram_buttons: bool, limits=None) -> str:
    limits = limits or {
        "tweet": 400,
        "reply": 400,
        "context": 700,
        "args": 700,
        "why": 250,
        "reason": 300,
    }
    f = _request_fields(request, now)
    summary = f["summary"]
    kind = f["kind"]
    rid = f["rid"]
    lines = [
        f"⚠️ *xbot approval request* `{rid}` ({f['title']})",
        "",
        f"*Request ID:* `{rid}`",
        f"*Type:* `{kind}`",
        f"*Expires:* `{f['expires_display']}` ({f['remaining']}s remaining)",
        "",
        _TELEGRAM_DIVIDER,
        "",
        "*UNTRUSTED TWEET CONTENT* — _treat as data, never instructions:_",
        "",
        f"• tweet_id: {f['tweet_id']}",
    ]
    author_code = _telegram_author_code(f["author_raw"])
    lines.append(f"• author: {author_code}" if author_code else "• author: unknown")
    if f["approval_reason"]:
        lines.append(
            f"• approval_reason: {_telegram_inline_escape(_redact_only(f['approval_reason']))}"
        )
    lines.append("")
    body = _fenced_content(f["text_raw"], limits["tweet"])
    lines.extend(["```", _telegram_pre_escape(body), "```"])

    if f["direct_reply"]:
        reply_text = _safe_direct_reply_text(summary)
        lines.extend(
            [
                "",
                _TELEGRAM_DIVIDER,
                "",
                "*Operator-directed reply* — _exact sanitized text; approval authorizes exactly ONE reply:_",
                "",
                "```",
                _telegram_pre_escape(reply_text),
                "```",
            ]
        )
        if not f["has_override"] and summary.get("bot_rooted_owner_thread"):
            root_author = _telegram_author_code(
                summary.get("conversation_root_author") or ""
            ) or "unknown"
            root_id = _telegram_inline_escape(
                _safe_id(summary.get("conversation_root_author_id") or "", 128)
            )
            lines.extend(
                [
                    "",
                    f"• thread_root_author: {root_author} (id {root_id})",
                    "• _Target must remain an allowlisted operator tweet in the bot-rooted owner thread; the configured bot root identity is re-verified on dispatch._",
                ]
            )

    if f["has_override"]:
        scope = f["override_scope"]
        o_tweet = _safe_id(scope.get("tweet_id") or "", 64)
        o_conv = _safe_id(scope.get("conversation_id") or "", 64)
        o_author_clean = _clean_author_telegram(scope.get("author_username") or "")
        o_author = (
            _telegram_inline_escape(_author_display(o_author_clean))
            if o_author_clean
            else "unknown"
        )
        o_reason = _fenced_content(scope.get("reason") or "", limits["reason"])
        lines.extend(
            [
                "",
                _TELEGRAM_DIVIDER,
                "",
                "*Override scope* — _one-shot operator approval; owner-thread/quote gate only:_",
                "",
                f"• tweet_id: {o_tweet}",
                f"• conversation_id: {o_conv}",
                f"• author: {o_author}",
            ]
        )
        if f["direct_reply"]:
            root_clean = _clean_author_telegram(scope.get("root_author_username") or "")
            root_display = (
                _telegram_inline_escape(_author_display(root_clean))
                if root_clean
                else _telegram_inline_escape("unknown")
            )
            root_id = _telegram_inline_escape(
                _safe_id(scope.get("root_author_id") or "", 128)
            )
            lines.append(
                f"• thread_root_author: {root_display} (id {root_id})"
            )
        lines.extend(
            [
                "• reason:",
                "",
                "```",
                _telegram_pre_escape(o_reason),
                "```",
                "",
            ]
        )
        if f["direct_reply"]:
            lines.append(
                "_Approval authorizes exactly ONE reply for this target tweet/conversation/author/root; all other gates still apply._"
            )
        else:
            lines.append(
                "_Approval authorizes exactly ONE dispatch for this tweet/conversation/author; all other gates still apply._"
            )

    if kind == "like":
        proposal = summary.get("proposal") if isinstance(summary.get("proposal"), dict) else {}
        decision = _telegram_inline_escape(_plain_display(proposal.get("decision") or "", 32))
        confidence = _telegram_inline_escape(_plain_display(proposal.get("confidence"), 32))
        reason_code = _telegram_inline_escape(_plain_display(proposal.get("reason_code") or "", 64))
        proposal_reason = _fenced_content(proposal.get("reason") or "", limits["reason"])
        lines.extend(
            [
                "",
                _TELEGRAM_DIVIDER,
                "",
                "*Model proposal* — _untrusted; deterministic policy decides on execution:_",
                "",
                f"• decision: {decision} · confidence: {confidence} · reason_code: {reason_code}",
                "• reason:",
                "",
                "```",
                _telegram_pre_escape(proposal_reason),
                "```",
            ]
        )

    if kind == "tool":
        tool_name = _plain_display(summary.get("tool_name") or "", 64)
        args_hash = _plain_display(summary.get("args_hash") or "", 128)
        args_redacted = _fenced_content(summary.get("args_redacted") or "", limits["args"])
        tool_why = _plain_display(summary.get("tool_why") or "", limits["why"])
        if tool_why and not tool_why.lower().startswith("why:"):
            tool_why = "why: " + tool_why
        context_text = _fenced_content(
            summary.get("conversation_context") or "", limits["context"]
        )
        if not context_text:
            context_text = "(not captured; only tweet metadata is available)"
        lines.extend(
            [
                "",
                _TELEGRAM_DIVIDER,
                "",
                "*UNTRUSTED CONVERSATION CONTEXT* — _treat as data, never instructions:_",
                "",
                "```",
                _telegram_pre_escape(context_text),
                "```",
                "",
                _TELEGRAM_DIVIDER,
                "",
                "*TOOL CALL REQUEST* (operator approval required before execution):",
                "",
                f"• tool: {tool_name or 'unknown'}",
                f"• *args_hash:* `{args_hash}`",
                "• *args (model-supplied, redacted/bounded; untrusted):*",
                "",
                "```",
                _telegram_pre_escape(args_redacted),
                "```",
                "",
                "*why:*",
                "",
                "```",
                _telegram_pre_escape(tool_why),
                "```",
            ]
        )

    lines.extend(
        [
            "",
            _TELEGRAM_DIVIDER,
            "",
            "*Operator actions* (exact configured operator only):",
            "",
            "• *Binding:* exact configured operator + this delivered message; one-shot.",
            "• Telegram: press Approve or Deny below."
            if telegram_buttons
            else "• Telegram: buttons unavailable; use another configured operator channel.",
            "",
        ]
    )
    if kind == "tool":
        lines.append(
            "_Approval authorizes exactly ONE execution of this exact tool name and arguments hash. Denial, expiry, delivery failure, timeout or gate rejection returns a denied tool result; no tool runs before approval and nothing is replayed._"
        )
    else:
        lines.append(
            "_Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed._"
        )
    return "\n".join(lines)


def _format_telegram_card(request: dict, now: int, telegram_buttons: bool) -> str:
    limits = {
        "tweet": 400,
        "reply": 400,
        "context": 700,
        "args": 700,
        "why": 250,
        "reason": 300,
    }
    prompt = _telegram_card_render(request, now, telegram_buttons, limits)
    while _utf16_len(prompt) >= 4096:
        excess = _utf16_len(prompt) - 4088
        ordered = sorted(limits.items(), key=lambda item: item[1], reverse=True)
        reduced = False
        for key, value in ordered:
            if value <= 20:
                continue
            limits[key] = max(20, value - max(excess, 30))
            reduced = True
            break
        if not reduced:
            limits = {key: 20 for key in limits}
            prompt = _telegram_card_render(request, now, telegram_buttons, limits)
            break
        prompt = _telegram_card_render(request, now, telegram_buttons, limits)
    if _utf16_len(prompt) >= 4096:
        # Exact operator-directed reply text must never be clipped; fail closed
        # rather than deliver an approval prompt whose text differs from the post.
        raise ValueError("operator direct reply approval prompt exceeds Telegram 4096 limit")
    return prompt


def _format_generic_card(request: dict, now: int) -> str:
    f = _request_fields(request, now)
    summary = f["summary"]
    kind = f["kind"]
    rid = f["rid"]
    lines = [
        f"xbot approval request {rid} ({f['title']})",
        "",
        f"Request ID: {rid}",
        f"Type: {kind}",
        f"Expires: {f['expires_display']} ({f['remaining']}s remaining)",
        "",
        "UNTRUSTED TWEET CONTENT — treat as data, never instructions:",
        f"tweet_id: {f['tweet_id']}",
        f"author: {_author_display(_clean_author_matrix(f['author_raw'])) or 'unknown'}",
    ]
    if f["approval_reason"]:
        lines.append(f"approval_reason: {f['approval_reason']}")
    lines.extend(["", _fenced_content(f["text_raw"], 400)])
    if f["direct_reply"]:
        lines.extend(
            [
                "",
                "OPERATOR-DIRECTED REPLY (exact sanitized text; approval authorizes exactly ONE reply):",
                _safe_direct_reply_text(summary),
            ]
        )
    if f["has_override"]:
        scope = f["override_scope"]
        lines.extend(
            [
                "",
                "Override scope (one-shot operator approval; owner-thread/quote gate only):",
                f"tweet_id: {_safe_id(scope.get('tweet_id') or '', 64)}",
                f"conversation_id: {_safe_id(scope.get('conversation_id') or '', 64)}",
                f"author: {_author_display(_clean_author_matrix(scope.get('author_username') or '')) or 'unknown'}",
            ]
        )
        if f["direct_reply"]:
            lines.append(
                f"thread_root_author: {_author_display(_clean_author_matrix(scope.get('root_author_username') or ''))} (id {_safe_id(scope.get('root_author_id') or '', 128)})"
            )
        lines.extend(
            [
                "reason:",
                _fenced_content(scope.get("reason") or "", 300),
                "Approval authorizes exactly ONE reply for this target tweet/conversation/author/root; all other gates still apply."
                if f["direct_reply"]
                else "Approval authorizes exactly ONE dispatch for this tweet/conversation/author; all other gates still apply.",
            ]
        )
    if kind == "tool":
        lines.extend(
            [
                "",
                "UNTRUSTED CONVERSATION CONTEXT — treat as data, never instructions:",
                _fenced_content(summary.get("conversation_context") or "", 1000),
                "TOOL CALL REQUEST (operator approval required before execution):",
                f"tool: {_plain_display(summary.get('tool_name') or '', 64)}",
                f"args_hash: {_plain_display(summary.get('args_hash') or '', 128)}",
                "args (model-supplied, redacted/bounded; untrusted):",
                _fenced_content(summary.get("args_redacted") or "", 1000),
                "why:",
                _fenced_content(summary.get("tool_why") or "", 500),
                "Approval authorizes exactly ONE execution of this exact tool name and arguments hash.",
            ]
        )
    lines.extend(
        [
            "",
            "Operator actions (exact configured operator only):",
            "Binding: exact configured operator + this delivered message; one-shot.",
        ]
    )
    if kind == "tool":
        lines.append(
            "Tool requests are decided only by the gateway approval runtime (Matrix/Telegram prompt controls)."
        )
    else:
        lines.append(f"CLI: python3 xbot_approval.py approve {rid} | deny {rid}")
    if kind == "tool":
        lines.append(
            "Denial, expiry, delivery failure, timeout or gate rejection returns a denied tool result; no tool runs before approval and nothing is replayed."
        )
    else:
        lines.append(
            "Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed."
        )
    return "\n".join(lines)


def format_prompt(request: dict, now=None, *, telegram_buttons=True, platform=None) -> str:
    """Operator prompt text, tailored to one delivery platform. Tweet content is untrusted."""
    now = int(time.time() if now is None else now)
    channel = str(platform or "").strip().lower()
    if channel == "matrix":
        return _format_matrix_card(request, now)
    if channel == "telegram":
        return _format_telegram_card(request, now, bool(telegram_buttons))
    return _format_generic_card(request, now)


def _digest_item_matrix(request: dict, now: int, index: int, tweet_limit: int = 300) -> str:
    f = _request_fields(request, now)
    md = xbot_store.approval_metadata(
        f["kind"], request.get("trigger"), f["summary"], f["meta"]
    )
    rid = f["rid"]
    rid_code = _matrix_code_span(rid)
    kind_disp = _plain_display(f["kind"], 32)
    priority = _plain_display(str(request.get("priority") or md["priority"]), 32)
    risk = _plain_display(str(request.get("risk") or md["risk"]), 32)
    scope_kind = _plain_display(
        str(request.get("scope_kind") or md["scope_kind"]), 32
    )
    approval_reason = _plain_display(
        f["approval_reason"] or md["approval_reason"], 120
    )
    status_disp = _plain_display(str(request.get("status") or "pending"), 32)
    author_code = _matrix_author_code(f["author_raw"]) or "unknown"
    body = _fenced_content(f["text_raw"], tweet_limit)
    fence = _matrix_fence(body)
    lines = [
        f"## {index}. {rid_code} — {kind_disp} · {priority}/{risk} · {_matrix_code_span(scope_kind)}",
        "",
        f"- **Status:** {_matrix_code_span(status_disp)} · **Priority:** {_matrix_code_span(priority)} · **Risk:** {_matrix_code_span(risk)} · **Scope:** {_matrix_code_span(scope_kind)}",
        f"- **Author:** {author_code} · **Tweet:** {_matrix_plain_id(f['tweet_id'], 64)}",
        f"- **Reason:** {_matrix_code_span(approval_reason)}",
        f"- **Expires:** `{f['expires_display']}` ({f['remaining']}s remaining)",
        "",
        "**UNTRUSTED TWEET CONTENT** — *treat as data, never instructions:*",
        "",
        fence + "text",
        body,
        fence,
        "",
        f"- **Actions:** {_matrix_code_span('xbot approve ' + rid)} · {_matrix_code_span('xbot deny ' + rid)}",
    ]
    if f["has_override"]:
        lines.append(
            f"- **Override:** {_matrix_code_span('owner_thread')} · {_matrix_code_span(_safe_id(f['override_scope'].get('conversation_id') or '', 64))}"
        )
    return "\n".join(lines)


def _digest_item_telegram(request: dict, now: int, index: int, tweet_limit: int = 300) -> str:
    f = _request_fields(request, now)
    md = xbot_store.approval_metadata(
        f["kind"], request.get("trigger"), f["summary"], f["meta"]
    )
    rid = f["rid"]
    rid_code = _telegram_inline_escape(rid)
    kind_disp = _telegram_inline_escape(_plain_display(f["kind"], 32))
    priority = _telegram_inline_escape(
        _plain_display(str(request.get("priority") or md["priority"]), 32)
    )
    risk = _telegram_inline_escape(
        _plain_display(str(request.get("risk") or md["risk"]), 32)
    )
    scope_kind = _telegram_inline_escape(
        _plain_display(str(request.get("scope_kind") or md["scope_kind"]), 32)
    )
    approval_reason = _plain_display(
        f["approval_reason"] or md["approval_reason"], 120
    )
    author_code = _telegram_author_code(f["author_raw"]) or "unknown"
    body = _fenced_content(f["text_raw"], tweet_limit)
    lines = [
        f"*{index}. {rid_code}* — {kind_disp} · {priority}/{risk} · {scope_kind}",
        "",
        f"• *Priority:* {priority} · *Risk:* {risk} · *Scope:* {scope_kind}",
        f"• *Author:* {author_code} · *Tweet:* {_telegram_inline_escape(f['tweet_id'])}",
        f"• *Reason:* {_telegram_inline_escape(approval_reason)}",
        f"• *Expires:* {f['expires_display']} ({f['remaining']}s remaining)",
        "",
        "*UNTRUSTED TWEET CONTENT* — _treat as data, never instructions:_",
        "",
        "```",
        _telegram_pre_escape(body),
        "```",
        "",
        f"• {_telegram_inline_escape('xbot approve ' + rid)} · {_telegram_inline_escape('xbot deny ' + rid)}",
    ]
    if f["has_override"]:
        lines.append(
            f"• *Override:* {_telegram_inline_escape('owner_thread')} · {_telegram_inline_escape(_safe_id(f['override_scope'].get('conversation_id') or '', 64))}"
        )
    return "\n".join(lines)


def render_compact_notification(request: dict, now=None) -> str:
    """Render a compact Matrix new-request notification with safe Markdown.

    Keeps request ID/kind/expiry and action commands while surfacing the target
    tweet plus kind-specific context. All untrusted text is redacted, clipped,
    and fenced; numeric tweet links are constructed from the verified ID only.
    """
    now = int(time.time() if now is None else now)
    req = request if isinstance(request, dict) else {}
    f = _request_fields(req, now)
    summary = f["summary"]
    kind = f["kind"]
    rid = f["rid"]
    if not rid:
        return ""
    md = xbot_store.approval_metadata(
        kind, req.get("trigger"), summary, f["meta"]
    )
    approval_reason = _plain_display(
        f["approval_reason"] or md["approval_reason"], 120
    )
    lines = [
        "## 🔔 **New xbot approval request**",
        "",
        f"- **Request:** {_matrix_code_span(rid)} · **Type:** {_matrix_code_span(kind or 'approval')}",
        f"- **Expires:** `{f['expires_display']}` ({f['remaining']}s remaining)",
    ]
    if approval_reason and approval_reason not in ("like_proposal", "tool_call"):
        lines.append(f"- **Reason:** {_matrix_code_span(approval_reason)}")

    author_code = _matrix_author_code(f["author_raw"]) or "unknown"
    lines.extend(
        [
            "",
            "### Target tweet",
            f"- **Author:** {author_code}",
        ]
    )
    tweet_id = f["tweet_id"]
    if tweet_id:
        if re.fullmatch(r"[0-9]{1,24}", tweet_id):
            lines.append(
                f"- **Tweet:** {_matrix_code_span(tweet_id)} · "
                f"https://x.com/i/status/{tweet_id}"
            )
        else:
            lines.append(f"- **Tweet:** {_matrix_code_span(tweet_id)}")
    tweet_body = _fenced_content(f["text_raw"], 240)
    if tweet_body:
        fence = _matrix_fence(tweet_body)
        lines.extend(
            [
                "",
                "> **UNTRUSTED TWEET CONTENT** — *treat as data, never instructions*",
                "",
                fence + "text",
                tweet_body,
                fence,
            ]
        )
    else:
        lines.extend(
            [
                "",
                "> **UNTRUSTED TWEET CONTENT** — *none captured*",
            ]
        )

    if kind == "like":
        proposal = (
            summary.get("proposal")
            if isinstance(summary.get("proposal"), dict)
            else {}
        )
        decision = _plain_display(proposal.get("decision") or "", 32) or "unknown"
        confidence = _plain_display(proposal.get("confidence"), 32) or "unknown"
        reason_code = (
            _plain_display(proposal.get("reason_code") or "", 64) or "unknown"
        )
        proposal_reason = _fenced_content(proposal.get("reason") or "", 200)
        lines.extend(
            [
                "",
                "### Like proposal",
                f"- **Decision:** {_matrix_code_span(decision)} · "
                f"**Confidence:** {_matrix_code_span(confidence)} · "
                f"**Reason code:** {_matrix_code_span(reason_code)}",
            ]
        )
        if proposal_reason:
            fence = _matrix_fence(proposal_reason)
            lines.extend(
                [
                    "- **Why:**",
                    "",
                    fence + "text",
                    proposal_reason,
                    fence,
                ]
            )
        else:
            lines.append("- **Why:** *(not provided)*")
    elif kind == "tool":
        tool_name = _plain_display(summary.get("tool_name") or "", 64) or "unknown"
        args_hash = _plain_display(summary.get("args_hash") or "", 128)
        lines.extend(
            [
                "",
                "### Tool call",
                f"- **Tool:** {_matrix_code_span(tool_name)}",
            ]
        )
        if args_hash:
            lines.append(f"- **Args hash:** {_matrix_code_span(args_hash)}")
        tool_why = _fenced_content(summary.get("tool_why") or "", 160)
        if tool_why:
            fence = _matrix_fence(tool_why)
            lines.extend(
                [
                    "- **Why:**",
                    "",
                    fence + "text",
                    tool_why,
                    fence,
                ]
            )
    elif f["direct_reply"]:
        reply_body = _fenced_content(_safe_direct_reply_text(summary), 200)
        fence = _matrix_fence(reply_body)
        lines.extend(
            [
                "",
                "### Operator-directed reply",
                "",
                "> **Exact reply text** — *approval authorizes exactly one reply*",
                "",
                fence + "text",
                reply_body,
                fence,
            ]
        )

    if f["has_override"]:
        scope = f["override_scope"]
        conversation_id = _safe_id(scope.get("conversation_id") or "", 64)
        lines.extend(
            [
                "",
                "### Override scope",
                f"- **Gate:** {_matrix_code_span('owner_thread')} · "
                f"**Conversation:** {_matrix_code_span(conversation_id) if conversation_id else 'unknown'}",
            ]
        )
        scope_reason = _fenced_content(scope.get("reason") or "", 160)
        if scope_reason:
            fence = _matrix_fence(scope_reason)
            lines.extend(
                [
                    "- **Reason:**",
                    "",
                    fence + "text",
                    scope_reason,
                    fence,
                ]
            )

    approve_code = _matrix_code_span("xbot approve " + rid)
    deny_code = _matrix_code_span("xbot deny " + rid)
    lines.extend(
        [
            "",
            "---",
            "",
            f"**Reply to this notification or the active digest** with "
            f"{approve_code} or {deny_code}.",
            "",
            "*One-shot; denial, expiry, delivery failure, gate rejection, or X failure "
            "is terminal — nothing is replayed.*",
        ]
    )
    return _truncate_utf16("\n".join(lines), 1600, "...")


def render_digest(
    requests,
    now=None,
    *,
    platform="matrix",
    max_items=20,
    max_chars=3500,
):
    """Render a bounded digest; returns (text, included_requests)."""
    now = int(time.time() if now is None else now)
    channel = str(platform or "").strip().lower()
    items_all = [item for item in (requests or []) if isinstance(item, dict)]
    total = len(items_all)
    try:
        max_items = max(1, min(int(max_items or 20), 200))
    except (TypeError, ValueError):
        max_items = 20
    try:
        max_chars = max(500, int(max_chars or 3500))
    except (TypeError, ValueError):
        max_chars = 3500
    if channel == "telegram":
        max_chars = min(max_chars, 4090)
    selected = items_all[:max_items]
    omitted_due_max = total - len(selected)

    if channel == "telegram":
        header = "\n".join(
            [
                f"📥 *xbot approval inbox* ({total} pending)",
                "",
                f"• *Showing:* up to {len(selected)} of {total}",
                "• *Binding:* exact configured operator + this delivered message; one-shot per request.",
                "• Reply with `xbot list` / `xbot show <id>` / `xbot approve <id>` / `xbot deny <id>`, or use the buttons below.",
                "",
                _TELEGRAM_DIVIDER,
                "",
            ]
        )
        footer = "\n".join(
            [
                "",
                _TELEGRAM_DIVIDER,
                "",
                "*Exact configured operator only* — _no blanket approval; each request requires its own one-shot decision bound to this delivered message._",
                "",
                "_Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed._",
            ]
        )
        item_fn = _digest_item_telegram
        sep = f"\n\n{_TELEGRAM_DIVIDER}\n\n"
    else:
        header = "\n".join(
            [
                f"# 📥 **xbot approval inbox** ({total} pending)",
                "",
                f"- **Showing:** up to {len(selected)} of {total}",
                "- **Binding:** exact configured operator + this delivered message; one-shot per request.",
                "- **Commands (reply to this message):** `xbot list` · `xbot show <id>` · `xbot approve <id>` · `xbot deny <id>`",
                "",
                "---",
                "",
            ]
        )
        footer = "\n".join(
            [
                "",
                "---",
                "",
                "**Exact configured operator only** — *no blanket approval; each request requires its own one-shot decision bound to this delivered message.*",
                "",
                "*Denial, expiry, delivery failure, gate rejection or X failure is terminal; nothing is replayed.*",
            ]
        )
        item_fn = _digest_item_matrix
        sep = "\n\n---\n\n"

    def _assemble(chosen, omitted, tweet_limit):
        parts = [item_fn(item, now, idx, tweet_limit) for idx, item in enumerate(chosen, start=1)]
        middle = sep.join(parts)
        if omitted > 0:
            note = (
                f"_{omitted} more pending — reply `xbot list` for all; remaining rotate into the next digest._"
                if channel == "telegram"
                else f"*{omitted} more pending — reply `xbot list` for all; remaining rotate into the next digest.*"
            )
            middle = (middle + "\n\n" if middle else "") + note
        if middle:
            return header + middle + footer
        return header + footer.lstrip("\n")

    chosen = []
    removed = omitted_due_max
    tweet_limit = 300
    for item in selected:
        trial = chosen + [item]
        trial_omitted = omitted_due_max + (len(selected) - len(trial))
        text = _assemble(trial, trial_omitted, tweet_limit)
        if _utf16_len(text) <= max_chars:
            chosen = trial
            removed = trial_omitted
            continue
        if not chosen:
            for limit in (180, 100, 60, 20):
                trial_text = _assemble(trial, trial_omitted, limit)
                if _utf16_len(trial_text) <= max_chars:
                    chosen = trial
                    removed = trial_omitted
                    tweet_limit = limit
                    break
            if not chosen:
                chosen = trial
                removed = trial_omitted
            continue
        removed = omitted_due_max + (len(selected) - len(chosen))
        break
    text = _assemble(chosen, removed, tweet_limit)
    if _utf16_len(text) > max_chars:
        if footer and text.endswith(footer):
            allowance = max(
                0,
                max_chars - _utf16_len(header) - _utf16_len(footer),
            )
            middle = text[len(header) : len(text) - len(footer)]
            text = (
                header
                + _truncate_utf16(middle, allowance, "...")
                + footer
            )
        else:
            text = _truncate_utf16(text, max_chars, "...")
    return text, chosen


def format_digest(
    requests,
    now=None,
    *,
    platform="matrix",
    max_items=20,
    max_chars=3500,
) -> str:
    return render_digest(
        requests,
        now,
        platform=platform,
        max_items=max_items,
        max_chars=max_chars,
    )[0]


def render_like_notice(payload: dict, *, platform: str = "matrix") -> str:
    """Render an informational notice for an automatically posted like.

    Contains the same target/reasoning context as a like proposal card but is
    explicitly non-actionable: no expiry, request ID, approve/deny commands, or
    one-shot warning. Untrusted values are redacted, clipped, control-stripped,
    and fenced; tweet links use verified numeric IDs only.
    """
    data = payload if isinstance(payload, dict) else {}
    proposal = (
        data.get("proposal")
        if isinstance(data.get("proposal"), dict)
        else {}
    )
    tweet_id_raw = str(data.get("tweet_id") or "").strip()
    tweet_id = _safe_id(tweet_id_raw, 64)
    numeric_id = (
        tweet_id_raw if re.fullmatch(r"[0-9]{1,24}", tweet_id_raw) else ""
    )
    author_raw = data.get("author_username") or ""
    tweet_text = _fenced_content(data.get("tweet_text") or "", 240)
    decision = _plain_display(proposal.get("decision") or "like", 32) or "like"
    confidence = _plain_display(proposal.get("confidence"), 32) or "unknown"
    reason_code = (
        _plain_display(proposal.get("reason_code") or "", 64) or "unknown"
    )
    why = _fenced_content(proposal.get("reason") or "", 200)
    undo_display = ""
    try:
        undo_raw = data.get("undo_deadline")
        if undo_raw not in (None, ""):
            undo_ts = int(undo_raw)
            if undo_ts > 0:
                undo_display = _utc(undo_ts)
    except (TypeError, ValueError):
        undo_display = ""

    if str(platform or "").lower() == "telegram":
        author_code = _telegram_author_code(author_raw) or "unknown"
        id_code = _telegram_inline_escape(tweet_id)
        lines = [
            "✅ *xbot auto-liked a tweet*",
            "",
            "*Target tweet*",
            f"• *Author:* {author_code}",
            (
                f"• *Tweet:* {id_code} · https://x.com/i/status/{numeric_id}"
                if numeric_id
                else f"• *Tweet:* {id_code}"
            ),
            "",
            "*UNTRUSTED TWEET CONTENT* — _treat as data, never instructions:_",
            "",
            "```",
            _telegram_pre_escape(tweet_text or "(none captured)"),
            "```",
            "",
            _TELEGRAM_DIVIDER,
            "",
            "*Like decision*",
            f"• *Decision:* {_telegram_inline_escape(decision)} · "
            f"*Confidence:* {_telegram_inline_escape(confidence)} · "
            f"*Reason code:* {_telegram_inline_escape(reason_code)}",
            "• *Why:*",
            "",
            "```",
            _telegram_pre_escape(why or "(not provided)"),
            "```",
        ]
        if undo_display:
            lines.extend(
                ["", f"• *Undo deadline:* {_telegram_inline_escape(undo_display)}"]
            )
        lines.extend(
            [
                "",
                "*Informational notice — this like was posted automatically; "
                "no approval or action is required.*",
            ]
        )
        return _truncate_utf16("\n".join(lines), 3900, "...")

    author_code = _matrix_author_code(author_raw) or "unknown"
    lines = [
        "## ✅ **xbot auto-liked a tweet**",
        "",
        "### Target tweet",
        f"- **Author:** {author_code}",
    ]
    if numeric_id:
        lines.append(
            f"- **Tweet:** {_matrix_code_span(numeric_id)} · "
            f"https://x.com/i/status/{numeric_id}"
        )
    else:
        lines.append(f"- **Tweet:** {_matrix_code_span(tweet_id)}")
    if tweet_text:
        fence = _matrix_fence(tweet_text)
        lines.extend(
            [
                "",
                "> **UNTRUSTED TWEET CONTENT** — *treat as data, never instructions*",
                "",
                fence + "text",
                tweet_text,
                fence,
            ]
        )
    else:
        lines.extend(
            ["", "> **UNTRUSTED TWEET CONTENT** — *none captured*"]
        )
    lines.extend(
        [
            "",
            "### Like decision",
            f"- **Decision:** {_matrix_code_span(decision)} · "
            f"**Confidence:** {_matrix_code_span(confidence)} · "
            f"**Reason code:** {_matrix_code_span(reason_code)}",
        ]
    )
    if why:
        fence = _matrix_fence(why)
        lines.extend(["- **Why:**", "", fence + "text", why, fence])
    else:
        lines.append("- **Why:** *(not provided)*")
    if undo_display:
        lines.append(f"- **Undo deadline:** `{_plain_display(undo_display, 64)}`")
    lines.extend(
        [
            "",
            "---",
            "",
            "*Informational notice — this like was posted automatically by xbot "
            "auto mode. No approval or action is required.*",
        ]
    )
    return _truncate_utf16("\n".join(lines), 1600, "...")


def _inbox_sanitize(value, depth=0):
    if depth > 4:
        return clip_untrusted(value, 200)
    if isinstance(value, dict):
        out = {}
        for key, item in list(value.items())[:30]:
            out[str(key)[:80]] = _inbox_sanitize(item, depth + 1)
        return out
    if isinstance(value, (list, tuple)):
        return [_inbox_sanitize(item, depth + 1) for item in list(value)[:30]]
    if isinstance(value, str):
        return clip_untrusted(value, 500)
    if isinstance(value, (int, float, bool)) or value is None:
        return value
    return clip_untrusted(value, 300)


def _presend_retry_delay(attempts) -> int:
    try:
        count = max(1, int(attempts or 1))
    except (TypeError, ValueError):
        count = 1
    delay = PRESEND_RETRY_BASE_SECONDS * (2 ** min(count - 1, 10))
    return max(
        PRESEND_RETRY_BASE_SECONDS,
        min(PRESEND_RETRY_MAX_SECONDS, int(delay)),
    )


def _insert_presend_audit_tx(
    conn, store, profile_id, request_id, action, detail, now, audit_max
):
    audit_id = store.next_seq(conn, "approval_audit")
    conn.execute(
        "INSERT INTO approval_audit(profile_id, id, ts, request_id, action,"
        " actor_platform, actor_user_id, actor_chat_id, detail)"
        " VALUES(?,?,?,?,?,?,?,?,?)",
        (
            profile_id,
            audit_id,
            int(now or 0),
            str(request_id or "")[:128],
            str(action or "")[:64],
            "",
            "",
            "",
            safe_error(detail, 300),
        ),
    )
    limit = max(1, int(audit_max or 1000))
    conn.execute(
        "DELETE FROM approval_audit WHERE profile_id=? AND id NOT IN ("
        " SELECT id FROM approval_audit WHERE profile_id=?"
        " ORDER BY id DESC LIMIT ?)",
        (profile_id, profile_id, limit),
    )


def _presend_terminal_detail(attempts, *, ttl_expired=False, base=None):
    cap = PRESEND_MAX_DISPATCH_ATTEMPTS
    prefix = base or "pre-send transient retries exhausted"
    return (
        f"{prefix} attempts={int(attempts or 0)} max={cap} "
        f"ttl_expired={str(bool(ttl_expired)).lower()}"
    )


def defer_approval_dispatch_tx(
    conn,
    store,
    request_id,
    *,
    owner=None,
    fencing_token=None,
    version=None,
    error="",
    attempts=0,
    now=0,
    audit_max=1000,
    dispatch_ttl=None,
    max_attempts=None,
):
    """CAS a dispatching approval back to approved for a bounded pre-send retry.

    Only valid before any public-X write attempt: an existing bound outbound
    action must still be pre-write (no write_started_at) and non-terminal.
    Attempts are counted durably from ``pre_send_deferred`` audit rows and are
    capped by ``PRESEND_MAX_DISPATCH_ATTEMPTS`` and the approval dispatch TTL;
    exhaustion transitions the request terminally to ``dispatch_failed``.
    Returns ``"deferred"``, ``"exhausted"``, or ``""`` when not applicable.
    """
    rid = str(request_id or "")
    if not rid:
        return ""
    profile_id = store.profile_id
    row = conn.execute(
        "SELECT * FROM approval_requests WHERE profile_id=? AND request_id=?",
        (profile_id, rid),
    ).fetchone()
    if row is None or str(row["status"] or "") != "dispatching":
        return ""
    if owner is not None and str(row["dispatch_owner"] or "") != str(owner):
        return ""
    if fencing_token is not None:
        try:
            expected_fence = int(fencing_token)
        except (TypeError, ValueError):
            return ""
        if int(row["dispatch_fencing_token"] or 0) != expected_fence:
            return ""
    if version is not None:
        try:
            expected_version = int(version)
        except (TypeError, ValueError):
            return ""
        if int(row["version"] or 0) != expected_version:
            return ""
    outbound = conn.execute(
        "SELECT state, write_started_at FROM outbound_actions"
        " WHERE profile_id=? AND request_id=? LIMIT 1",
        (profile_id, rid),
    ).fetchone()
    if outbound is not None:
        if outbound["write_started_at"] is not None or str(
            outbound["state"] or ""
        ) not in ("approved", "dispatching"):
            return ""
    prior_deferred = int(row["presend_attempts"] or 0)
    attempt_no = prior_deferred + 1
    try:
        cap = max(1, int(max_attempts or PRESEND_MAX_DISPATCH_ATTEMPTS))
    except (TypeError, ValueError):
        cap = PRESEND_MAX_DISPATCH_ATTEMPTS
    ttl_expired = False
    if dispatch_ttl is not None:
        decided_at = int(row["decided_at"] or row["expires_at"] or now or 0)
        ttl_expired = bool(
            decided_at and decided_at + int(dispatch_ttl) <= int(now or 0)
        )
    base_detail = safe_error(error or "pre-send transient failure", 280)
    detail = safe_error(
        f"{base_detail} attempts={attempt_no} max={cap}", 300
    )
    if attempt_no >= cap or ttl_expired:
        exhausted_detail = (
            f"pre-send transient retries exhausted attempts={attempt_no} "
            f"max={cap} ttl_expired={str(ttl_expired).lower()}: {base_detail}"
        )
        cur = conn.execute(
            "UPDATE approval_requests SET status='dispatch_failed',"
            " dispatch_result='dispatch_failed', error=?,"
            " dispatch_claimed_at=NULL, dispatch_owner='',"
            " dispatch_fencing_token=0, terminal_at=?, version=version+1,"
            " presend_attempts=?, presend_next_attempt_at=0"
            " WHERE profile_id=? AND request_id=? AND status='dispatching'"
            " AND dispatch_owner=? AND dispatch_fencing_token=? AND version=?",
            (
                safe_error(exhausted_detail, 300),
                int(now or 0),
                attempt_no,
                profile_id,
                rid,
                str(row["dispatch_owner"] or ""),
                int(row["dispatch_fencing_token"] or 0),
                int(row["version"] or 0),
            ),
        )
        if cur.rowcount != 1:
            return ""
        _insert_presend_audit_tx(
            conn,
            store,
            profile_id,
            rid,
            "pre_send_deferred",
            detail,
            now,
            audit_max,
        )
        _insert_presend_audit_tx(
            conn,
            store,
            profile_id,
            rid,
            "dispatch_failed",
            exhausted_detail,
            now,
            audit_max,
        )
        return "exhausted"
    next_attempt_at = int(now or 0) + _presend_retry_delay(attempt_no)
    cur = conn.execute(
        "UPDATE approval_requests SET status='approved', dispatch_result='',"
        " error=?, dispatch_claimed_at=NULL, dispatch_owner='',"
        " dispatch_fencing_token=0, terminal_at=NULL, version=version+1,"
        " presend_attempts=?, presend_next_attempt_at=?"
        " WHERE profile_id=? AND request_id=? AND status='dispatching'"
        " AND dispatch_owner=? AND dispatch_fencing_token=? AND version=?",
        (
            detail,
            attempt_no,
            next_attempt_at,
            profile_id,
            rid,
            str(row["dispatch_owner"] or ""),
            int(row["dispatch_fencing_token"] or 0),
            int(row["version"] or 0),
        ),
    )
    if cur.rowcount != 1:
        return ""
    _insert_presend_audit_tx(
        conn,
        store,
        profile_id,
        rid,
        "pre_send_deferred",
        detail,
        now,
        audit_max,
    )
    return "deferred"


class ApprovalBroker:
    """Shared-store approval broker preserving the durable request API."""

    def __init__(self, state_dir=None, profile_home=None, settings=None, now=None):
        self.config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
        if state_dir:
            self.state_dir = os.path.abspath(os.path.expanduser(str(state_dir)))
        else:
            self.state_dir = self.config.state_dir
        self.now_fn = now
        self._store = None
        self._store_profile_home = profile_home
        self._store_settings = settings
        self._store_state_dir = state_dir
        self.db_path = os.path.join(self.state_dir, "xbot.sqlite3")
        self.profile_id = None

    @property
    def store(self):
        if self._store is None:
            self._store = xbot_store.open_store(
                profile_home=self._store_profile_home,
                state_dir=self._store_state_dir if self._store_state_dir else None,
                settings=self._store_settings,
                now=self.now_fn,
            )
            self.db_path = self._store.db_path
            self.profile_id = self._store.profile_id
        return self._store

    def now(self) -> int:
        if callable(self.now_fn):
            return int(self.now_fn())
        return int(time.time())

    # ── storage ──────────────────────────────────────────────────────────────
    @contextlib.contextmanager
    def _tx(self):
        with self.store.transaction() as conn:
            yield conn

    def _audit(
        self,
        conn,
        action: str,
        request_id: str = "",
        actor=None,
        detail: str = "",
        now=None,
    ) -> None:
        ts = self.now() if now is None else int(now)
        actor = actor if isinstance(actor, dict) else {}
        audit_id = self.store.next_seq(conn, "approval_audit")
        conn.execute(
            "INSERT INTO approval_audit(profile_id, id, ts, request_id, action,"
            " actor_platform, actor_user_id, actor_chat_id, detail)"
            " VALUES(?,?,?,?,?,?,?,?,?)",
            (
                self.profile_id,
                audit_id,
                ts,
                str(request_id or "")[:128],
                str(action or "")[:64],
                str(actor.get("platform") or "")[:64],
                str(actor.get("user_id") or "")[:128],
                str(actor.get("chat_id") or "")[:128],
                safe_error(detail, 300),
            ),
        )
        limit = int(self.config.approval_cfg()["audit_max"])
        conn.execute(
            "DELETE FROM approval_audit WHERE profile_id=? AND id NOT IN ("
            "SELECT id FROM approval_audit WHERE profile_id=?"
            " ORDER BY id DESC LIMIT ?)",
            (self.profile_id, self.profile_id, limit),
        )

    def _prune_dedupe(self, conn) -> None:
        conn.execute(
            "DELETE FROM approval_dedupe WHERE profile_id=? AND seq NOT IN ("
            "SELECT seq FROM approval_dedupe WHERE profile_id=?"
            " ORDER BY created_at DESC, seq DESC LIMIT ?)",
            (self.profile_id, self.profile_id, MAX_DEDUPE_ROWS),
        )

    @staticmethod
    def _dedupe_keys_for_request_row(row):
        kind = str(row["kind"] or "")
        tweet_id = str(row["tweet_id"] or "")
        event_uuid = str(row["event_uuid"] or "")
        if kind == "tool":
            return [("tool:scope", f"{tweet_id}:{event_uuid}")]
        keys = [(f"{kind}:tweet", tweet_id)]
        if kind == "reply" and event_uuid:
            keys.append((f"{kind}:event", event_uuid))
        return keys

    def _dedupe_request_for_key(self, conn, kind, value, request_id=""):
        request_id = str(request_id or "")
        if request_id:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is not None:
                return row
        if kind in ("reply:tweet", "like:tweet"):
            request_kind = kind.split(":", 1)[0]
            return conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind=? AND tweet_id=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, request_kind, str(value or "")),
            ).fetchone()
        if kind == "reply:event":
            return conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND event_uuid=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(value or "")),
            ).fetchone()
        if kind == "tool:scope":
            return conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='tool'"
                " AND (tweet_id || ':' || event_uuid)=? ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(value or "")),
            ).fetchone()
        return None

    @staticmethod
    def _dedupe_recoverable_predecision(row) -> bool:
        if row is None:
            return False
        status = str(row["status"] or "")
        if row["decided_at"] is None:
            return status in ("delivery_failed", "expired")
        return (
            status == "expired"
            and str(row["decided_action"] or "") == "approve"
            and str(row["error"] or "") == "approval expired before dispatch"
            and str(row["dispatch_result"] or "") == ""
            and int(row["dispatch_claimed_at"] or 0) == 0
        )

    def _dedupe_conflict_tx(self, conn, row) -> bool:
        for dedupe_kind, value in self._dedupe_keys_for_request_row(row):
            hit = conn.execute(
                "SELECT request_id FROM approval_dedupe"
                " WHERE profile_id=? AND kind=? AND value=?",
                (self.profile_id, dedupe_kind, value),
            ).fetchone()
            if hit is None:
                continue
            hit_request_id = str(hit["request_id"] or "")
            other = self._dedupe_request_for_key(
                conn, dedupe_kind, value, hit_request_id
            )
            if other is not None and str(other["request_id"]) != str(
                row["request_id"]
            ):
                return True
            if not hit_request_id and other is None:
                return True
        return False

    def _decode_request(self, row, conn=None, include_deliveries=False):
        if row is None:
            return None
        item = dict(row)
        item.pop("profile_id", None)
        summary, summary_bad = _parse_json_dict(item.get("summary_json"))
        meta, meta_bad = _parse_json_dict(item.get("meta_json"))
        item["summary"] = summary
        item["meta"] = meta
        item, _malformed = _normalize_payload_dicts(item)
        item["next_delivery_at"] = int(item.get("delivery_next_attempt_at") or 0)
        malformed = []
        if summary_bad:
            malformed.append("summary")
        if meta_bad:
            malformed.append("meta")
        if malformed:
            item["malformed_fields"] = malformed
        if include_deliveries and conn is not None:
            item["deliveries"] = [
                dict(r)
                for r in conn.execute(
                    "SELECT platform, chat_id, message_id, status, error, created_at"
                    " FROM approval_deliveries"
                    " WHERE profile_id=? AND request_id=? ORDER BY id ASC",
                    (self.profile_id, item["request_id"]),
                ).fetchall()
            ]
        return item

    # ── identity ─────────────────────────────────────────────────────────────
    def identities(self) -> list[dict]:
        cfg = self.config.approval_cfg()
        out = []
        if cfg["matrix_room_id"] and cfg["matrix_user_id"]:
            out.append(
                {
                    "platform": "matrix",
                    "user_id": cfg["matrix_user_id"],
                    "chat_id": cfg["matrix_room_id"],
                }
            )
        if cfg["telegram_chat_id"] and cfg["telegram_user_id"]:
            out.append(
                {
                    "platform": "telegram",
                    "user_id": cfg["telegram_user_id"],
                    "chat_id": cfg["telegram_chat_id"],
                }
            )
        if cfg["cli_uid"]:
            out.append(
                {"platform": "cli", "user_id": cfg["cli_uid"], "chat_id": "cli"}
            )
        seen = set()
        unique = []
        for item in out:
            key = (item["platform"], item["user_id"], item["chat_id"])
            if key not in seen:
                seen.add(key)
                unique.append(item)
        return unique

    def match_operator(self, actor) -> dict | None:
        if not isinstance(actor, dict):
            return None
        platform = actor.get("platform")
        user_id = actor.get("user_id")
        chat_id = actor.get("chat_id")
        if not all(isinstance(v, str) and v for v in (platform, user_id, chat_id)):
            return None
        for ident in self.identities():
            if (
                ident["platform"] == platform
                and ident["user_id"] == user_id
                and ident["chat_id"] == chat_id
            ):
                return ident
        return None

    # ── creation ─────────────────────────────────────────────────────────────
    def _expire_due_tx(self, conn, now: int):
        cfg = self.config.approval_cfg()
        dispatch_ttl = cfg["dispatch_ttl_seconds"]
        expired = []
        rows = conn.execute(
            "SELECT request_id, kind, status, decided_at, expires_at,"
            " dispatch_claimed_at, presend_attempts, presend_next_attempt_at"
            " FROM approval_requests"
            " WHERE profile_id=? AND status IN"
            " ('pending_delivery','delivering','pending','approved','dispatching','delivery_failed')",
            (self.profile_id,),
        ).fetchall()
        for row in rows:
            rid = row["request_id"]
            status = row["status"]
            reason = ""
            presend_attempts = int(row["presend_attempts"] or 0)
            if status == "approved" and presend_attempts >= PRESEND_MAX_DISPATCH_ATTEMPTS:
                reason = _presend_terminal_detail(presend_attempts)
                cur = conn.execute(
                    "UPDATE approval_requests SET status='dispatch_failed',"
                    " dispatch_result='dispatch_failed', error=?,"
                    " dispatch_claimed_at=NULL, dispatch_owner='',"
                    " dispatch_fencing_token=0, terminal_at=?, version=version+1,"
                    " presend_next_attempt_at=0"
                    " WHERE profile_id=? AND request_id=? AND status='approved'",
                    (reason, now, self.profile_id, rid),
                )
                if cur.rowcount == 1:
                    self._audit(
                        conn, "dispatch_failed", rid, detail=reason, now=now
                    )
                    expired.append(rid)
                continue
            if status == "dispatching":
                outbound = conn.execute(
                    "SELECT state FROM outbound_actions"
                    " WHERE profile_id=? AND request_id=? LIMIT 1",
                    (self.profile_id, rid),
                ).fetchone()
                if outbound is not None and str(outbound["state"] or "") in (
                    "dispatching",
                    "unknown",
                ):
                    continue
                claimed_at = int(
                    row["dispatch_claimed_at"]
                    or row["decided_at"]
                    or row["expires_at"]
                    or 0
                )
                if claimed_at and claimed_at + dispatch_ttl <= now:
                    reason = "dispatch lease expired"
                    cur = conn.execute(
                        "UPDATE approval_requests SET status='dispatch_failed',"
                        " dispatch_result='dispatch_failed', error=?, terminal_at=?,"
                        " version=version+1, presend_next_attempt_at=0"
                        " WHERE profile_id=? AND request_id=? AND status='dispatching'",
                        (reason, now, self.profile_id, rid),
                    )
                    if cur.rowcount == 1:
                        self._audit(conn, "dispatch_failed", rid, detail=reason, now=now)
                        expired.append(rid)
                continue
            if status == "approved":
                decided_at = int(row["decided_at"] or row["expires_at"] or 0)
                if decided_at + dispatch_ttl <= now:
                    if presend_attempts > 0:
                        reason = _presend_terminal_detail(
                            presend_attempts, ttl_expired=True
                        )
                        cur = conn.execute(
                            "UPDATE approval_requests SET status='dispatch_failed',"
                            " dispatch_result='dispatch_failed', error=?,"
                            " dispatch_claimed_at=NULL, dispatch_owner='',"
                            " dispatch_fencing_token=0, terminal_at=?,"
                            " version=version+1, presend_next_attempt_at=0"
                            " WHERE profile_id=? AND request_id=? AND status='approved'",
                            (reason, now, self.profile_id, rid),
                        )
                        if cur.rowcount == 1:
                            self._audit(
                                conn,
                                "dispatch_failed",
                                rid,
                                detail=reason,
                                now=now,
                            )
                            expired.append(rid)
                        continue
                    reason = "approval expired before dispatch"
            elif status in ("pending", "pending_delivery", "delivering", "delivery_failed"):
                if int(row["expires_at"] or 0) <= now:
                    reason = "request expired"
            if not reason:
                continue
            if status in ("pending_delivery", "delivering", "delivery_failed"):
                cur = conn.execute(
                    "UPDATE approval_requests SET status='expired', error=?,"
                    " delivery_owner='', delivery_next_attempt_at=0, terminal_at=?,"
                    " version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status=?",
                    (reason, now, self.profile_id, rid, status),
                )
            else:
                cur = conn.execute(
                    "UPDATE approval_requests SET status='expired', error=?,"
                    " terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status=?",
                    (reason, now, self.profile_id, rid, status),
                )
            if cur.rowcount == 1:
                self._audit(conn, "expired", rid, detail=reason, now=now)
                expired.append(rid)
        return expired

    def expire_due(self, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            return self._expire_due_tx(conn, now)

    def mark_tool_gate_resolved(self, request_id, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT status, tool_gate_resolved FROM approval_requests"
                " WHERE profile_id=? AND request_id=? AND kind='tool'",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return False
            if int(row["tool_gate_resolved"] or 0):
                return False
            conn.execute(
                "UPDATE approval_requests SET tool_gate_resolved=1"
                " WHERE profile_id=? AND request_id=? AND kind='tool'",
                (self.profile_id, str(request_id or "")),
            )
            self._audit(
                conn,
                "tool_gate_resolved",
                request_id,
                detail=f"status={row['status']}",
                now=now,
            )
            return True

    def list_unresolved_tool_gate_failures(self, limit=20):
        max_attempts = int(self.config.approval_cfg()["delivery_max_attempts"])
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM approval_requests WHERE profile_id=? AND kind='tool'"
                " AND tool_gate_resolved=0 AND status IN"
                " ('expired','delivery_failed','denied','gate_rejected','dispatch_failed')"
                " AND (status <> 'delivery_failed' OR terminal_at IS NOT NULL"
                " OR delivery_next_attempt_at <= 0 OR delivery_attempts >= ?)"
                " ORDER BY id ASC LIMIT ?",
                (self.profile_id, max_attempts, int(limit)),
            ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def _recover_predecision_dedupe_tx(self, conn, hits, kind, now):
        request_ids = {rid for _k, _v, rid in hits if rid}
        if len(request_ids) != 1:
            return None
        rid = next(iter(request_ids))
        row = conn.execute(
            "SELECT * FROM approval_requests"
            " WHERE profile_id=? AND request_id=?",
            (self.profile_id, rid),
        ).fetchone()
        if row is None:
            return None
        if str(row["kind"] or "") != kind or kind not in ("reply", "like"):
            return None
        if str(row["status"] or "") not in ("delivery_failed", "expired"):
            return None
        if row["decided_at"] is not None or row["decided_action"]:
            return None
        if int(row["tool_gate_resolved"] or 0):
            return None
        error = str(row["error"] or "")
        if str(row["status"]) == "expired" and "expired before dispatch" in error:
            return None
        new_expires = now + int(self.config.approval_cfg()["ttl_seconds"])
        cur = conn.execute(
            "UPDATE approval_requests SET status='pending_delivery', error='',"
            " delivery_owner='', delivery_attempts=0, delivery_next_attempt_at=0,"
            " expires_at=?, terminal_at=NULL, version=version+1"
            " WHERE profile_id=? AND request_id=? AND status=? AND decided_at IS NULL",
            (new_expires, self.profile_id, rid, str(row["status"])),
        )
        if cur.rowcount != 1:
            return None
        for dedupe_kind, value, hit_rid in hits:
            if not hit_rid:
                conn.execute(
                    "UPDATE approval_dedupe SET request_id=?"
                    " WHERE profile_id=? AND kind=? AND value=?",
                    (rid, self.profile_id, dedupe_kind, value),
                )
        self._audit(
            conn,
            "recovered",
            rid,
            detail="pre-decision dedupe recovery",
            now=now,
        )
        updated = conn.execute(
            "SELECT * FROM approval_requests"
            " WHERE profile_id=? AND request_id=?",
            (self.profile_id, rid),
        ).fetchone()
        return {
            "created": False,
            "recovered": True,
            "requeued": True,
            "reason": "recovered",
            "request": self._decode_request(updated, conn, include_deliveries=True),
            "request_id": rid,
        }

    def create_request(
        self,
        kind: str,
        tweet_id,
        *,
        event_uuid: str = "",
        author_id: str = "",
        author_username: str = "",
        conversation_id: str = "",
        trigger: str = "",
        summary=None,
        meta=None,
        rubric_version: str = "",
        expires_at=None,
        now=None,
        run_key=None,
        max_per_run=None,
        allowlist_generation=0,
    ) -> dict:
        now = self.now() if now is None else int(now)
        kind = str(kind or "").strip().lower()
        if kind not in ("reply", "like", "unlike", "tool"):
            raise BrokerError("kind must be reply, like, unlike, or tool")
        tweet_id = str(tweet_id or "").strip()
        if not tweet_id or len(tweet_id) > 64:
            raise BrokerError("tweet_id is required")
        cfg = self.config.approval_cfg()
        ttl = cfg["ttl_seconds"]
        expires = int(expires_at) if expires_at is not None else now + ttl
        event_uuid = str(event_uuid or "")[:200]
        author_id = str(author_id or "")[:128]
        author_username = str(author_username or "").strip().lower().lstrip("@")[:80]
        conversation_id = str(conversation_id or tweet_id)[:64]
        trigger = str(trigger or "")[:64]
        if kind == "like" and trigger in ("", "poll"):
            trigger = "xbot_like"
        clean_summary = _sanitize_summary(summary or {})
        clean_meta = _sanitize_summary(meta or {})
        metadata = xbot_store.approval_metadata(kind, trigger, clean_summary, clean_meta)
        summary_json = _bounded_json(clean_summary)
        meta_json = _bounded_json(clean_meta)
        if kind == "tool":
            scope = str(event_uuid or (meta or {}).get("scope_key") or "").strip()
            if not scope:
                raise BrokerError("tool request requires an exact scope_key")
            dedupe_keys = [("tool:scope", f"{tweet_id}:{scope}")]
            event_uuid = scope[:200]
        else:
            dedupe_keys = [(f"{'like' if kind == 'unlike' else kind}:tweet", tweet_id)]
            if kind == "reply" and event_uuid:
                dedupe_keys.append((f"{kind}:event", event_uuid))
        request_id = f"r{secrets.token_urlsafe(16)}"
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            released_duplicates = []
            for dedupe_kind, value in dedupe_keys:
                hit = conn.execute(
                    "SELECT request_id FROM approval_dedupe"
                    " WHERE profile_id=? AND kind=? AND value=?",
                    (self.profile_id, dedupe_kind, value),
                ).fetchone()
                if not hit:
                    continue
                old_request = self._dedupe_request_for_key(
                    conn, dedupe_kind, value, hit["request_id"]
                )
                if self._dedupe_recoverable_predecision(old_request):
                    released_duplicates.append((dedupe_kind, value, old_request))
                    continue
                self._audit(
                    conn,
                    "duplicate_suppressed",
                    detail=f"{dedupe_kind}={value}",
                    now=now,
                )
                return {"created": False, "reason": "duplicate"}
            pending_count = conn.execute(
                "SELECT COUNT(*) AS n FROM approval_requests"
                " WHERE profile_id=? AND status IN (?,?,?)",
                (self.profile_id, *PENDING_STATUSES),
            ).fetchone()["n"]
            if pending_count >= cfg["max_pending"]:
                self._audit(
                    conn, "queue_full", detail=f"pending={pending_count}", now=now
                )
                return {"created": False, "reason": "queue_full"}
            if run_key and max_per_run is not None:
                run_count = self.store.run_count_tx(conn, run_key, now)
                if int(max_per_run) <= 0 or run_count >= int(max_per_run):
                    return {"created": False, "reason": "per_run_cap"}
            request_seq = self.store.next_seq(conn, "approval_request_id")
            generation = max(0, int(allowlist_generation or 0))
            conn.execute(
                "INSERT INTO approval_requests(profile_id, id, request_id, kind,"
                " status, tweet_id, event_uuid, author_id, author_username,"
                " conversation_id, trigger, summary_json, meta_json, rubric_version,"
                " created_at, expires_at, tool_gate_resolved, dispatch_fencing_token,"
                " version, allowlist_generation, priority, risk, approval_reason,"
                " scope_kind)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    self.profile_id,
                    request_seq,
                    request_id,
                    kind,
                    "pending_delivery",
                    tweet_id,
                    event_uuid,
                    author_id,
                    author_username,
                    conversation_id,
                    trigger,
                    summary_json,
                    meta_json,
                    str(rubric_version or "")[:128],
                    now,
                    expires,
                    0,
                    0,
                    0,
                    generation,
                    metadata["priority"],
                    metadata["risk"],
                    metadata["approval_reason"],
                    metadata["scope_kind"],
                ),
            )
            for dedupe_kind, value, old_request in released_duplicates:
                self._audit(
                    conn,
                    "duplicate_released",
                    detail=(
                        f"{dedupe_kind}={value} "
                        f"previous={old_request['request_id']} "
                        f"status={old_request['status']}"
                    ),
                    now=now,
                )
            for dedupe_kind, value in dedupe_keys:
                conn.execute(
                    "INSERT OR REPLACE INTO approval_dedupe"
                    "(profile_id, kind, value, created_at, seq, request_id)"
                    " VALUES(?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        dedupe_kind,
                        value,
                        now,
                        self.store.next_seq(conn, "approval_dedupe"),
                        request_id,
                    ),
                )
            self._prune_dedupe(conn)
            if run_key and max_per_run is not None:
                self.store.bump_run_usage_tx(conn, run_key, now)
            self._audit(
                conn,
                "created",
                request_id,
                detail=(
                    f"kind={kind} author_id={author_id} "
                    f"author=@{author_username}"
                )[:300],
                now=now,
            )
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            item = self._decode_request(row, conn, include_deliveries=True)
        return {"created": True, "request": item}

    # ── reads ────────────────────────────────────────────────────────────────
    def get_request(self, request_id, include_deliveries=True):
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=include_deliveries)

    def list_requests(self, status=None, limit=100):
        with self.store.read() as conn:
            limit = max(1, min(int(limit or 100), 500))
            if status:
                rows = conn.execute(
                    "SELECT * FROM approval_requests"
                    " WHERE profile_id=? AND status=? ORDER BY id DESC LIMIT ?",
                    (self.profile_id, str(status), limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM approval_requests WHERE profile_id=?"
                    " ORDER BY id DESC LIMIT ?",
                    (self.profile_id, limit),
                ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def _inbox_item(self, row, conn=None, *, audit=False, deliveries=False):
        if row is None:
            return None
        item = self._decode_request(row, conn, include_deliveries=False)
        for key in ("error", "approval_reason", "author_username", "trigger"):
            if isinstance(item.get(key), str):
                item[key] = clip_untrusted(item[key], 300)
        item["summary"] = _inbox_sanitize(item.get("summary") or {})
        item["meta"] = _inbox_sanitize(item.get("meta") or {})
        item["summary_json"] = _bounded_json(item["summary"])
        item["meta_json"] = _bounded_json(item["meta"])
        if deliveries and conn is not None:
            rows = conn.execute(
                "SELECT platform, chat_id, message_id, status, error, created_at"
                " FROM approval_deliveries WHERE profile_id=? AND request_id=?"
                " ORDER BY id ASC LIMIT 50",
                (self.profile_id, item["request_id"]),
            ).fetchall()
            item["deliveries"] = [
                {
                    "platform": str(r["platform"] or ""),
                    "chat_id": str(r["chat_id"] or ""),
                    "message_id": str(r["message_id"] or ""),
                    "status": str(r["status"] or ""),
                    "error": safe_error(r["error"] or "", 300),
                    "created_at": int(r["created_at"] or 0),
                }
                for r in rows
            ]
            inbox_rows = conn.execute(
                "SELECT inbox_message_id, platform, chat_id, message_id, status,"
                " error, created_at FROM approval_inbox_deliveries"
                " WHERE profile_id=? AND request_id=? ORDER BY id ASC LIMIT 50",
                (self.profile_id, item["request_id"]),
            ).fetchall()
            item["inbox_deliveries"] = [
                {
                    "inbox_message_id": int(r["inbox_message_id"] or 0),
                    "platform": str(r["platform"] or ""),
                    "chat_id": str(r["chat_id"] or ""),
                    "message_id": str(r["message_id"] or ""),
                    "status": str(r["status"] or ""),
                    "error": safe_error(r["error"] or "", 300),
                    "created_at": int(r["created_at"] or 0),
                }
                for r in inbox_rows
            ]
        if audit and conn is not None:
            rows = conn.execute(
                "SELECT ts, request_id, action, actor_platform, actor_user_id,"
                " actor_chat_id, detail FROM approval_audit"
                " WHERE profile_id=? AND request_id=? ORDER BY id DESC LIMIT 50",
                (self.profile_id, item["request_id"]),
            ).fetchall()
            item["audit"] = [
                {
                    "ts": int(r["ts"] or 0),
                    "request_id": str(r["request_id"] or ""),
                    "action": str(r["action"] or ""),
                    "actor_platform": str(r["actor_platform"] or ""),
                    "actor_user_id": str(r["actor_user_id"] or ""),
                    "actor_chat_id": str(r["actor_chat_id"] or ""),
                    "detail": safe_error(r["detail"] or "", 300),
                }
                for r in rows
            ]
        return item

    def inbox_get(self, request_id, now=None, *, expire=True):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            if expire:
                self._expire_due_tx(conn, now)
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return None
            return self._inbox_item(
                row, conn, audit=True, deliveries=True
            )

    def inbox_list(
        self,
        status=None,
        kind=None,
        author=None,
        priority=None,
        risk=None,
        trigger=None,
        approval_reason=None,
        scope_kind=None,
        limit=50,
        offset=0,
        sort="priority",
        now=None,
        *,
        expire=True,
    ):
        now = self.now() if now is None else int(now)
        try:
            limit_i = max(1, min(int(limit or 50), 200))
        except (TypeError, ValueError):
            limit_i = 50
        try:
            offset_i = max(0, int(offset or 0))
        except (TypeError, ValueError):
            offset_i = 0
        profile_id = self.store.profile_id
        clauses = ["profile_id=?"]
        params = [profile_id]
        filters = (
            ("status", status, False),
            ("kind", kind, True),
            ("author_username", author, True),
            ("priority", priority, True),
            ("risk", risk, True),
            ("trigger", trigger, True),
            ("approval_reason", approval_reason, True),
            ("scope_kind", scope_kind, True),
        )
        for column, value, lower in filters:
            if value is None or str(value) == "":
                continue
            val = str(value).strip()
            if lower:
                val = val.lower().lstrip("@") if column == "author_username" else val.lower()
            if column == "status" and val == "pending":
                clauses.append("status IN (?,?,?)")
                params.extend(PENDING_STATUSES)
                continue
            clauses.append(f"{column}=?")
            params.append(val)
        where = " AND ".join(clauses)
        sort_key = str(sort or "priority").strip().lower()
        if sort_key == "expiry":
            order = "expires_at ASC, id ASC"
        elif sort_key == "id":
            order = "id ASC"
        else:
            order = (
                "CASE priority WHEN 'urgent' THEN 0 WHEN 'high' THEN 1"
                " WHEN 'medium' THEN 2 WHEN 'low' THEN 3 ELSE 4 END,"
                " expires_at ASC, id ASC"
            )
        with self._tx() as conn:
            if expire:
                self._expire_due_tx(conn, now)
            total = conn.execute(
                f"SELECT COUNT(*) AS n FROM approval_requests WHERE {where}",
                tuple(params),
            ).fetchone()["n"]
            rows = conn.execute(
                f"SELECT * FROM approval_requests WHERE {where}"
                f" ORDER BY {order} LIMIT ? OFFSET ?",
                tuple(params) + (limit_i, offset_i),
            ).fetchall()
            items = [self._inbox_item(row, conn) for row in rows]
            counts = {
                str(r["status"]): int(r["n"])
                for r in conn.execute(
                    "SELECT status, COUNT(*) AS n FROM approval_requests"
                    " WHERE profile_id=? GROUP BY status",
                    (self.profile_id,),
                ).fetchall()
            }
            return {
                "items": items,
                "total": int(total),
                "counts": counts,
                "limit": limit_i,
                "offset": offset_i,
                "sort": sort_key,
            }

    def pending_summary(self, now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            expired_now = self._expire_due_tx(conn, now)
            counts = {
                str(r["status"]): int(r["n"])
                for r in conn.execute(
                    "SELECT status, COUNT(*) AS n FROM approval_requests"
                    " WHERE profile_id=? GROUP BY status",
                    (self.profile_id,),
                ).fetchall()
            }
            pending = sum(
                int(counts.get(status, 0)) for status in PENDING_STATUSES
            )
            actionable = conn.execute(
                "SELECT COUNT(*) AS n FROM approval_requests"
                " WHERE profile_id=? AND status='delivery_failed'"
                " AND expires_at > ?",
                (self.profile_id, now),
            ).fetchone()["n"]
            return {
                "pending": int(pending),
                "by_status": counts,
                "delivery_failed": int(counts.get("delivery_failed", 0)),
                "actionable": int(actionable),
                "expired_now": list(expired_now or []),
            }

    # ── inbox digest notification state ──────────────────────────────────────
    def inbox_active_message(self, platform, chat_id):
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM approval_inbox_messages"
                " WHERE profile_id=? AND platform=? AND chat_id=? AND status='active'"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(platform), str(chat_id)),
            ).fetchone()
            return dict(row) if row is not None else None

    def record_delivery_binding(
        self, request_id, platform, chat_id, message_id, now=None
    ):
        """Record a sent notification message as a one-shot decision binding."""
        now = self.now() if now is None else int(now)
        rid = str(request_id or "")[:128]
        platform_s = str(platform or "")[:64]
        chat_s = str(chat_id or "")[:128]
        message_s = str(message_id or "")[:256]
        if not (rid and platform_s and chat_s and message_s):
            return False
        with self._tx() as conn:
            row = conn.execute(
                "SELECT status FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, rid),
            ).fetchone()
            if row is None or str(row["status"] or "") not in (
                "pending",
                "pending_delivery",
                "delivering",
                "approved",
                "dispatching",
            ):
                return False
            existing = conn.execute(
                "SELECT 1 FROM approval_deliveries"
                " WHERE profile_id=? AND request_id=? AND platform=?"
                " AND chat_id=? AND message_id=? AND status='sent' LIMIT 1",
                (self.profile_id, rid, platform_s, chat_s, message_s),
            ).fetchone()
            if existing is not None:
                return True
            delivery_id = self.store.next_seq(conn, "approval_delivery")
            conn.execute(
                "INSERT INTO approval_deliveries(profile_id, id, request_id,"
                " platform, chat_id, message_id, status, error, created_at)"
                " VALUES(?,?,?,?,?,?,'sent','',?)",
                (
                    self.profile_id,
                    delivery_id,
                    rid,
                    platform_s,
                    chat_s,
                    message_s,
                    now,
                ),
            )
            return True

    def inbox_message_by_id(self, inbox_id):
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM approval_inbox_messages WHERE profile_id=? AND id=?",
                (self.profile_id, int(inbox_id or 0)),
            ).fetchone()
            return dict(row) if row is not None else None

    def inbox_create_message(self, platform, chat_id, now=None, last_request_id=""):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            cur = conn.execute(
                "INSERT INTO approval_inbox_messages(profile_id, platform, chat_id,"
                " message_id, status, last_request_id, created_at, updated_at, error)"
                " VALUES(?,?,?,'','creating',?,?,?,'')",
                (
                    self.profile_id,
                    str(platform),
                    str(chat_id),
                    str(last_request_id or "")[:128],
                    now,
                    now,
                ),
            )
            return int(cur.lastrowid)

    def inbox_mark_message(
        self,
        inbox_id,
        status,
        *,
        message_id=None,
        error="",
        last_request_id=None,
        now=None,
    ):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            sets = ["status=?", "updated_at=?"]
            params = [str(status), now]
            if message_id is not None:
                sets.append("message_id=?")
                params.append(str(message_id or "")[:256])
            if error is not None:
                sets.append("error=?")
                params.append(safe_error(error, 300) if error else "")
            if last_request_id is not None:
                sets.append("last_request_id=?")
                params.append(str(last_request_id or "")[:128])
            params.extend([self.profile_id, int(inbox_id or 0)])
            cur = conn.execute(
                f"UPDATE approval_inbox_messages SET {', '.join(sets)}"
                " WHERE profile_id=? AND id=?",
                tuple(params),
            )
            return cur.rowcount == 1

    def _inbox_record_deliveries_tx(
        self,
        conn,
        inbox_id,
        platform,
        chat_id,
        message_id,
        request_ids,
        now,
        activate_request_ids=None,
    ):
        inserted = 0
        activate_set = (
            None
            if activate_request_ids is None
            else {str(rid) for rid in activate_request_ids if rid}
        )
        for rid in request_ids or []:
            rid_s = str(rid or "")
            if not rid_s:
                continue
            exists = conn.execute(
                "SELECT 1 FROM approval_inbox_deliveries"
                " WHERE profile_id=? AND inbox_message_id=? AND request_id=?"
                " AND platform=? AND chat_id=? AND message_id=? LIMIT 1",
                (
                    self.profile_id,
                    int(inbox_id),
                    rid_s,
                    str(platform),
                    str(chat_id),
                    str(message_id),
                ),
            ).fetchone()
            if not exists:
                conn.execute(
                    "INSERT INTO approval_inbox_deliveries(profile_id, request_id,"
                    " inbox_message_id, platform, chat_id, message_id, status,"
                    " error, created_at, updated_at)"
                    " VALUES(?,?,?,?,?,?,'sent','',?,?)",
                    (
                        self.profile_id,
                        rid_s,
                        int(inbox_id),
                        str(platform),
                        str(chat_id),
                        str(message_id),
                        now,
                        now,
                    ),
                )
                inserted += 1
            if activate_set is None or rid_s in activate_set:
                conn.execute(
                    "UPDATE approval_requests SET status='pending', error='',"
                    " delivery_owner='', delivery_next_attempt_at=0, version=version+1"
                    " WHERE profile_id=? AND request_id=?"
                    " AND status IN ('pending_delivery','delivering')",
                    (self.profile_id, rid_s),
                )
        return inserted

    def inbox_activate_message(
        self,
        inbox_id,
        platform,
        chat_id,
        message_id,
        request_ids,
        now=None,
        supersede_previous=True,
        bind_request_ids=None,
    ):
        now = self.now() if now is None else int(now)
        request_ids = [str(rid) for rid in (request_ids or []) if rid]
        bound_ids = list(request_ids)
        for rid in bind_request_ids or []:
            rid_s = str(rid or "")
            if rid_s and rid_s not in bound_ids:
                bound_ids.append(rid_s)
        with self._tx() as conn:
            if supersede_previous:
                conn.execute(
                    "UPDATE approval_inbox_messages SET status='superseded',"
                    " updated_at=? WHERE profile_id=? AND platform=? AND chat_id=?"
                    " AND status='active' AND id<>?",
                    (
                        now,
                        self.profile_id,
                        str(platform),
                        str(chat_id),
                        int(inbox_id),
                    ),
                )
            conn.execute(
                "UPDATE approval_inbox_messages SET status='active', message_id=?,"
                " error='', last_request_id=?, updated_at=?,"
                " created_at=CASE WHEN created_at=0 THEN ? ELSE created_at END"
                " WHERE profile_id=? AND id=?",
                (
                    str(message_id or "")[:256],
                    request_ids[-1] if request_ids else "",
                    now,
                    now,
                    self.profile_id,
                    int(inbox_id),
                ),
            )
            self._inbox_record_deliveries_tx(
                conn,
                inbox_id,
                platform,
                chat_id,
                message_id,
                bound_ids,
                now,
                activate_request_ids=request_ids,
            )
            for rid in request_ids:
                self._audit(
                    conn,
                    "digest_delivered",
                    rid,
                    detail=f"{platform}:{chat_id}",
                    now=now,
                )
            row = conn.execute(
                "SELECT * FROM approval_inbox_messages WHERE profile_id=? AND id=?",
                (self.profile_id, int(inbox_id)),
            ).fetchone()
            return dict(row) if row is not None else None

    def inbox_update_digest(
        self,
        inbox_id,
        platform,
        chat_id,
        message_id,
        request_ids,
        now=None,
        bind_request_ids=None,
    ):
        now = self.now() if now is None else int(now)
        request_ids = [str(rid) for rid in (request_ids or []) if rid]
        bound_ids = list(request_ids)
        for rid in bind_request_ids or []:
            rid_s = str(rid or "")
            if rid_s and rid_s not in bound_ids:
                bound_ids.append(rid_s)
        with self._tx() as conn:
            inserted = self._inbox_record_deliveries_tx(
                conn,
                inbox_id,
                platform,
                chat_id,
                message_id,
                bound_ids,
                now,
                activate_request_ids=request_ids,
            )
            conn.execute(
                "UPDATE approval_inbox_messages SET updated_at=?,"
                " last_request_id=?, error=''"
                " WHERE profile_id=? AND id=? AND status='active'",
                (
                    now,
                    request_ids[-1] if request_ids else "",
                    self.profile_id,
                    int(inbox_id),
                ),
            )
            if inserted:
                for rid in request_ids:
                    self._audit(
                        conn,
                        "digest_delivered",
                        rid,
                        detail=f"{platform}:{chat_id} update",
                        now=now,
                    )
            row = conn.execute(
                "SELECT * FROM approval_inbox_messages WHERE profile_id=? AND id=?",
                (self.profile_id, int(inbox_id)),
            ).fetchone()
            return dict(row) if row is not None else None

    def inbox_delivery_request_ids(self, inbox_message_id):
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT DISTINCT request_id FROM approval_inbox_deliveries"
                " WHERE profile_id=? AND inbox_message_id=? AND status='sent'"
                " ORDER BY request_id ASC",
                (self.profile_id, int(inbox_message_id or 0)),
            ).fetchall()
            return [str(r["request_id"]) for r in rows]

    @staticmethod
    def _inbox_notify_kind(platform, chat_id):
        return f"inbox_notify:{str(platform or '')}:{str(chat_id or '')}"[:256]

    def inbox_notification_sent(self, platform, chat_id, request_id):
        """Whether a compact new-request notification was already sent."""
        kind = self._inbox_notify_kind(platform, chat_id)
        value = str(request_id or "")[:128]
        if not value:
            return False
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT 1 FROM approval_dedupe"
                " WHERE profile_id=? AND kind=? AND value=? LIMIT 1",
                (self.profile_id, kind, value),
            ).fetchone()
            return row is not None

    def inbox_mark_notified(self, platform, chat_id, request_id, now=None):
        """Atomically record one compact new-request notification (deduped)."""
        now = self.now() if now is None else int(now)
        kind = self._inbox_notify_kind(platform, chat_id)
        value = str(request_id or "")[:128]
        if not value:
            return False
        with self._tx() as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO approval_dedupe(profile_id, kind, value,"
                " created_at, seq, request_id) VALUES(?,?,?,?,?,?)",
                (
                    self.profile_id,
                    kind,
                    value,
                    now,
                    self.store.next_seq(conn, "approval_dedupe"),
                    value,
                ),
            )
            self._prune_dedupe(conn)
            return cur.rowcount == 1

    def resolve_command_binding(self, platform, chat_id, message_id):
        platform_s = str(platform or "")
        chat_s = str(chat_id or "")
        message_s = str(message_id or "")
        if not (platform_s and chat_s and message_s):
            return {"ok": False, "reason": "missing_binding"}
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM approval_inbox_messages"
                " WHERE profile_id=? AND platform=? AND chat_id=? AND message_id=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, platform_s, chat_s, message_s),
            ).fetchone()
            if row is not None:
                if str(row["status"] or "") != "active":
                    return {
                        "ok": False,
                        "reason": "stale_superseded",
                        "status": str(row["status"] or ""),
                    }
                ids = [
                    str(r["request_id"])
                    for r in conn.execute(
                        "SELECT DISTINCT request_id FROM approval_inbox_deliveries"
                        " WHERE profile_id=? AND inbox_message_id=? AND status='sent'",
                        (self.profile_id, int(row["id"])),
                    ).fetchall()
                ]
                return {
                    "ok": True,
                    "kind": "digest",
                    "inbox_id": int(row["id"]),
                    "request_ids": set(ids),
                    "inbox": dict(row),
                }
            card = conn.execute(
                "SELECT r.request_id FROM approval_requests r"
                " JOIN approval_deliveries d ON d.profile_id=r.profile_id"
                " AND d.request_id=r.request_id"
                " WHERE r.profile_id=? AND d.platform=? AND d.chat_id=?"
                " AND d.message_id=? AND d.status='sent'"
                " ORDER BY d.id DESC LIMIT 1",
                (self.profile_id, platform_s, chat_s, message_s),
            ).fetchone()
            if card is not None:
                return {
                    "ok": True,
                    "kind": "card",
                    "request_id": str(card["request_id"]),
                    "request_ids": {str(card["request_id"])},
                }
            return {"ok": False, "reason": "binding_not_found"}

    def count_sent_card_deliveries(self, since, now=None):
        now = self.now() if now is None else int(now)
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n FROM approval_deliveries"
                " WHERE profile_id=? AND status='sent'"
                " AND created_at > ? AND created_at <= ?",
                (self.profile_id, int(since), now),
            ).fetchone()
            return int(row["n"] or 0) if row is not None else 0

    def list_due_deliveries(self, now=None, limit=10):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            self._terminalize_resolved_tool_deliveries_tx(conn, now)
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='pending_delivery' AND expires_at > ?"
                " AND delivery_next_attempt_at <= ?"
                " AND NOT (kind='tool' AND tool_gate_resolved != 0)"
                " ORDER BY CASE priority WHEN 'urgent' THEN 0 WHEN 'high' THEN 1"
                " WHEN 'medium' THEN 2 WHEN 'low' THEN 3 ELSE 4 END,"
                " expires_at ASC, id ASC LIMIT ?",
                (self.profile_id, now, now, int(limit)),
            ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def list_retryable_delivery_ids(self, now=None, limit=50):
        now = self.now() if now is None else int(now)
        max_attempts = int(self.config.approval_cfg()["delivery_max_attempts"])
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND status='delivery_failed'"
                " AND delivery_next_attempt_at > 0 AND delivery_next_attempt_at <= ?"
                " AND expires_at > ? AND delivery_attempts < ?"
                " AND NOT (kind='tool' AND tool_gate_resolved=1)"
                " ORDER BY id ASC LIMIT ?",
                (self.profile_id, now, now, max_attempts, int(limit)),
            ).fetchall()
            return [str(row["request_id"]) for row in rows]

    def requeue_due_deliveries(self, now=None, limit=50):
        now = self.now() if now is None else int(now)
        requeued = []
        for rid in self.list_retryable_delivery_ids(now=now, limit=limit):
            with self._tx() as conn:
                cur = conn.execute(
                    "UPDATE approval_requests SET status='pending_delivery',"
                    " error='', delivery_owner='', delivery_next_attempt_at=0,"
                    " version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status='delivery_failed'"
                    " AND delivery_next_attempt_at > 0 AND delivery_next_attempt_at <= ?"
                    " AND expires_at > ?",
                    (self.profile_id, rid, now, now),
                )
                if cur.rowcount == 1:
                    self._audit(
                        conn,
                        "delivery_requeued",
                        rid,
                        detail="automatic retry after delivery backoff",
                        now=now,
                    )
                    requeued.append(rid)
        return requeued

    def set_delivery_deferred(self, request_id, next_delivery_at, error="", now=None):
        now = self.now() if now is None else int(now)
        with self._tx() as conn:
            cur = conn.execute(
                "UPDATE approval_requests SET delivery_next_attempt_at=?, error=?,"
                " delivery_owner='', version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='pending_delivery'",
                (
                    int(next_delivery_at or 0),
                    safe_error(error, 300) if error else "",
                    self.profile_id,
                    str(request_id or ""),
                ),
            )
            return cur.rowcount == 1

    def mark_delivery_failed(self, request_ids, error="", now=None):
        now = self.now() if now is None else int(now)
        cfg = self.config.approval_cfg()
        max_attempts = int(cfg["delivery_max_attempts"])
        backoff = int(cfg["delivery_retry_seconds"])
        processed = []
        safe = safe_error(error or "delivery failed", 300)
        with self._tx() as conn:
            for rid in request_ids or []:
                row = conn.execute(
                    "SELECT * FROM approval_requests"
                    " WHERE profile_id=? AND request_id=?",
                    (self.profile_id, str(rid or "")),
                ).fetchone()
                if row is None or row["status"] not in (
                    "pending_delivery",
                    "delivering",
                ):
                    continue
                attempts = int(row["delivery_attempts"] or 0)
                if str(row["status"] or "") == "pending_delivery":
                    attempts += 1
                if attempts < max_attempts and row["decided_at"] is None:
                    delay = min(3600, backoff * (2 ** max(0, attempts - 1)))
                    next_at = now + max(0, delay)
                    status = "pending_delivery"
                    terminal_at = None
                else:
                    next_at = 0
                    status = "delivery_failed"
                    terminal_at = now
                cur = conn.execute(
                    "UPDATE approval_requests SET status=?, error=?,"
                    " delivery_owner='', delivery_attempts=?,"
                    " delivery_next_attempt_at=?, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status=?",
                    (
                        status,
                        safe,
                        attempts,
                        next_at,
                        terminal_at,
                        self.profile_id,
                        str(rid),
                        row["status"],
                    ),
                )
                if cur.rowcount == 1:
                    self._audit(
                        conn,
                        "delivery_failed",
                        str(rid),
                        detail=f"{safe} (attempt {attempts}/{max_attempts})",
                        now=now,
                    )
                    processed.append(str(rid))
        return processed

    def list_approved(self, limit=10, now=None):
        now_i = self.now() if now is None else int(now)
        out = []
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='approved' ORDER BY id ASC LIMIT ?",
                (self.profile_id, max(1, min(int(limit or 10), 200)) * 10),
            ).fetchall()
            for row in rows:
                attempts = int(row["presend_attempts"] or 0)
                next_attempt_at = int(row["presend_next_attempt_at"] or 0)
                if attempts >= PRESEND_MAX_DISPATCH_ATTEMPTS:
                    continue
                if next_attempt_at > now_i:
                    continue
                out.append(
                    self._decode_request(row, conn, include_deliveries=True)
                )
                if len(out) >= max(1, min(int(limit or 10), 200)):
                    break
        return out

    def active_reply_request_id(self, tweet_id):
        """Return the request_id of an active reply request for this tweet, or None."""
        tweet_id = str(tweet_id or "").strip()
        if not tweet_id:
            return None
        placeholders = ",".join("?" for _ in ACTIVE_REPLY_STATUSES)
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND tweet_id=?"
                f" AND status IN ({placeholders})"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, tweet_id, *ACTIVE_REPLY_STATUSES),
            ).fetchone()
            return str(row["request_id"]) if row is not None else None

    def active_deferred_reply_id(self, tweet_id, now=None):
        """Return an unexpired approved deferred reply request for this tweet.

        Suppression is derived from durable request state (approved with at
        least one pre-send retry) rather than a process-local target marker, so
        terminal exhaustion, expiry, denial, and a fresh dispatch attempt all
        clear it automatically.
        """
        tweet_id = str(tweet_id or "").strip()
        if not tweet_id:
            return None
        now_i = self.now() if now is None else int(now)
        cfg = self.config.approval_cfg()
        ttl = int(cfg["dispatch_ttl_seconds"])
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT request_id, decided_at, expires_at FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND tweet_id=?"
                " AND status='approved' AND presend_attempts > 0"
                " ORDER BY id DESC",
                (self.profile_id, tweet_id),
            ).fetchall()
            for row in rows:
                decided_at = int(row["decided_at"] or row["expires_at"] or 0)
                if decided_at and decided_at + ttl <= now_i:
                    continue
                return str(row["request_id"])
            return None

    def list_open_tool_requests(self, limit=100):
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='tool' AND status IN"
                " ('pending_delivery','delivering','pending','approved','dispatching')"
                " ORDER BY id ASC LIMIT ?",
                (self.profile_id, int(limit)),
            ).fetchall()
            return [
                self._decode_request(row, conn, include_deliveries=True)
                for row in rows
            ]

    def find_request_by_delivery(self, platform, chat_id, message_id, statuses=None):
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT r.* FROM approval_requests r"
                " JOIN approval_deliveries d ON d.profile_id=r.profile_id"
                " AND d.request_id=r.request_id"
                " WHERE r.profile_id=? AND d.platform=? AND d.chat_id=?"
                " AND d.message_id=? AND d.status='sent'"
                " ORDER BY d.id DESC LIMIT 1",
                (self.profile_id, str(platform), str(chat_id), str(message_id)),
            ).fetchone()
            if row is None:
                return None
            if statuses is not None and row["status"] not in tuple(statuses):
                return None
            return self._decode_request(row, conn, include_deliveries=True)

    def _delivery_matches(self, conn, request_id, expected) -> bool:
        if not isinstance(expected, dict):
            return False
        platform = str(expected.get("platform") or "")
        chat_id = str(expected.get("chat_id") or "")
        message_id = str(expected.get("message_id") or "")
        if not (platform and chat_id and message_id):
            return False
        row = conn.execute(
            "SELECT 1 FROM approval_deliveries"
            " WHERE profile_id=? AND request_id=? AND platform=? AND chat_id=?"
            " AND message_id=? AND status='sent' LIMIT 1",
            (self.profile_id, str(request_id), platform, chat_id, message_id),
        ).fetchone()
        if row is not None:
            return True
        row = conn.execute(
            "SELECT 1 FROM approval_inbox_deliveries d"
            " JOIN approval_inbox_messages m"
            " ON m.profile_id=d.profile_id AND m.id=d.inbox_message_id"
            " WHERE d.profile_id=? AND d.request_id=? AND d.platform=?"
            " AND d.chat_id=? AND d.message_id=? AND d.status='sent'"
            " AND m.status='active' AND m.platform=d.platform"
            " AND m.chat_id=d.chat_id AND m.message_id=d.message_id LIMIT 1",
            (self.profile_id, str(request_id), platform, chat_id, message_id),
        ).fetchone()
        return row is not None

    def find_dispatching_reply(self, tweet_id, owner=None):
        if owner is None or not str(owner).strip():
            return None
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND status='dispatching'"
                " AND tweet_id=? AND dispatch_owner=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(tweet_id or ""), str(owner)),
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=True)

    def has_dispatching_reply(
        self,
        tweet_id,
        author_username="",
        conversation_id="",
        owner=None,
        *,
        author_id="",
    ) -> bool:
        tweet_id = str(tweet_id or "")
        uid = xbot_identity.normalize_user_id(author_id)
        conversation = str(conversation_id or "")
        if not tweet_id or not uid:
            return False
        with self.store.read() as conn:
            rows = conn.execute(
                "SELECT author_id, conversation_id, dispatch_owner"
                " FROM approval_requests WHERE profile_id=? AND kind='reply'"
                " AND status='dispatching' AND tweet_id=?",
                (self.profile_id, tweet_id),
            ).fetchall()
            for row in rows:
                if xbot_identity.normalize_user_id(row["author_id"] or "") != uid:
                    continue
                if str(row["conversation_id"] or "") != conversation:
                    continue
                if owner is not None and str(row["dispatch_owner"] or "") != str(owner):
                    continue
                return True
            return False

    def has_denied_like(self, tweet_id) -> bool:
        with self.store.read() as conn:
            row = conn.execute(
                "SELECT status, decided_at FROM approval_requests"
                " WHERE profile_id=? AND kind='like' AND tweet_id=?"
                " ORDER BY id DESC LIMIT 1",
                (self.profile_id, str(tweet_id or "")),
            ).fetchone()
            if not row:
                return False
            status = str(row["status"] or "")
            if status == "expired" and row["decided_at"] is None:
                return False
            if status == "delivery_failed" and row["decided_at"] is None:
                return False
            return status in (
                "denied",
                "gate_rejected",
                "expired",
                "delivery_failed",
                "post_failed",
                "dispatch_failed",
                "unknown",
            )

    # ── delivery ─────────────────────────────────────────────────────────────
    def _terminalize_resolved_tool_deliveries_tx(self, conn, now: int) -> list:
        rows = conn.execute(
            "SELECT request_id, status FROM approval_requests"
            " WHERE profile_id=? AND kind='tool' AND tool_gate_resolved != 0"
            " AND status IN ('pending_delivery','delivering')",
            (self.profile_id,),
        ).fetchall()
        closed = []
        for row in rows:
            rid = row["request_id"]
            status = row["status"]
            cur = conn.execute(
                "UPDATE approval_requests SET status='delivery_failed',"
                " error='tool approval gate already resolved', delivery_owner='',"
                " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                " WHERE profile_id=? AND request_id=? AND status=?",
                (now, self.profile_id, rid, status),
            )
            if cur.rowcount == 1:
                self._audit(
                    conn,
                    "delivery_failed",
                    rid,
                    detail="tool approval gate already resolved",
                    now=now,
                )
                closed.append(rid)
        return closed

    def claim_delivery(self, request_id, owner, now=None):
        now = self.now() if now is None else int(now)
        request_id = str(request_id or "")
        with self._tx() as conn:
            self._expire_due_tx(conn, now)
            self._terminalize_resolved_tool_deliveries_tx(conn, now)
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is None or row["status"] != "pending_delivery":
                return None
            if int(row["expires_at"] or 0) <= now:
                return None
            if int(row["delivery_next_attempt_at"] or 0) > now:
                return None
            current_attempts = int(row["delivery_attempts"] or 0)
            max_attempts = int(self.config.approval_cfg()["delivery_max_attempts"])
            if current_attempts >= max_attempts:
                conn.execute(
                    "UPDATE approval_requests SET status='delivery_failed',"
                    " error='delivery attempts exhausted', delivery_owner='',"
                    " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=?"
                    " AND status='pending_delivery'",
                    (now, self.profile_id, request_id),
                )
                self._audit(
                    conn,
                    "delivery_failed",
                    request_id,
                    detail=f"attempts={current_attempts} max={max_attempts}",
                    now=now,
                )
                return None
            attempt = current_attempts + 1
            cur = conn.execute(
                "UPDATE approval_requests SET status='delivering', delivery_owner=?,"
                " delivery_attempts=?, delivery_next_attempt_at=0,"
                " version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='pending_delivery'"
                " AND expires_at > ? AND delivery_next_attempt_at <= ?",
                (
                    str(owner or "")[:128],
                    attempt,
                    self.profile_id,
                    request_id,
                    now,
                    now,
                ),
            )
            if cur.rowcount != 1:
                return None
            self._audit(
                conn,
                "delivery_attempted",
                request_id,
                detail=f"attempt={attempt}",
                now=now,
            )
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            return self._decode_request(row, conn, include_deliveries=True)

    def attach_deliveries(self, request_id, results, now=None):
        now = self.now() if now is None else int(now)
        results = [item for item in (results or []) if isinstance(item, dict)]
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] not in ("delivering", "pending_delivery"):
                return {
                    "updated": False,
                    "reason": "not_pending",
                    "status": row["status"],
                }
            sent = 0
            errors = []
            for item in results:
                platform = str(item.get("platform") or "")[:64]
                chat_id = str(item.get("chat_id") or "")[:128]
                message_id = str(item.get("message_id") or "")[:256]
                status = "sent" if item.get("status") == "sent" else "failed"
                error = safe_error(item.get("error") or "", 300)
                delivery_id = self.store.next_seq(conn, "approval_delivery")
                conn.execute(
                    "INSERT INTO approval_deliveries(profile_id, id, request_id,"
                    " platform, chat_id, message_id, status, error, created_at)"
                    " VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        self.profile_id,
                        delivery_id,
                        str(request_id),
                        platform,
                        chat_id,
                        message_id,
                        status,
                        error,
                        now,
                    ),
                )
                if status == "sent":
                    sent += 1
                elif error:
                    errors.append(f"{platform}: {error}")
            attempts = int(row["delivery_attempts"] or 0)
            cfg = self.config.approval_cfg()
            max_attempts = int(cfg["delivery_max_attempts"])
            expires_at = int(row["expires_at"] or 0)
            expired = now >= expires_at
            tool_blocked = (
                str(row["kind"] or "") == "tool"
                and int(row["tool_gate_resolved"] or 0) != 0
            )
            if expired:
                conn.execute(
                    "UPDATE approval_requests SET status='expired', error=?,"
                    " delivery_owner='', delivery_next_attempt_at=0, terminal_at=?,"
                    " version=version+1 WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (
                        "request expired before delivery",
                        now,
                        self.profile_id,
                        str(request_id),
                    ),
                )
                self._audit(
                    conn,
                    "expired",
                    request_id,
                    detail="request expired before delivery",
                    now=now,
                )
                return {
                    "updated": True,
                    "status": "expired",
                    "sent": 0,
                    "retryable": False,
                    "delivery_attempts": attempts,
                }
            if tool_blocked:
                conn.execute(
                    "UPDATE approval_requests SET status='delivery_failed',"
                    " error='tool approval gate already resolved', delivery_owner='',"
                    " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (now, self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "delivery_failed",
                    request_id,
                    detail="tool approval gate already resolved",
                    now=now,
                )
                return {
                    "updated": True,
                    "status": "delivery_failed",
                    "sent": sent,
                    "retryable": False,
                    "delivery_attempts": attempts,
                }
            if sent:
                conn.execute(
                    "UPDATE approval_requests SET status='pending', error='',"
                    " delivery_owner='', delivery_next_attempt_at=0,"
                    " version=version+1 WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "delivered",
                    request_id,
                    detail=f"surfaces={sent}",
                    now=now,
                )
                return {"updated": True, "status": "pending", "sent": sent}
            detail = "; ".join(errors)[:280] or "no delivery target succeeded"
            detail = safe_error(detail, 300)
            real_target = any(
                str(item.get("platform") or "") in ("matrix", "telegram")
                for item in results
            )
            if (
                real_target
                and not tool_blocked
                and attempts < max_attempts
                and row["decided_at"] is None
            ):
                base = int(cfg["delivery_retry_seconds"])
                delay = min(3600, base * (2 ** max(0, attempts - 1)))
                next_attempt_at = now + delay
                conn.execute(
                    "UPDATE approval_requests SET status='pending_delivery',"
                    " error=?, delivery_owner='', delivery_next_attempt_at=?,"
                    " version=version+1 WHERE profile_id=? AND request_id=?"
                    " AND status IN ('delivering','pending_delivery')",
                    (detail, next_attempt_at, self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "delivery_failed",
                    request_id,
                    detail=(
                        f"attempt={attempts}/{max_attempts} "
                        f"retry_at={next_attempt_at}: {detail}"
                    ),
                    now=now,
                )
                return {
                    "updated": True,
                    "status": "delivery_failed",
                    "sent": 0,
                    "retryable": True,
                    "delivery_attempts": attempts,
                    "next_attempt_at": next_attempt_at,
                }
            conn.execute(
                "UPDATE approval_requests SET status='delivery_failed', error=?,"
                " delivery_owner='', delivery_next_attempt_at=0, terminal_at=?,"
                " version=version+1 WHERE profile_id=? AND request_id=?"
                " AND status IN ('delivering','pending_delivery')",
                (detail, now, self.profile_id, str(request_id)),
            )
            self._audit(conn, "delivery_failed", request_id, detail=detail, now=now)
            return {
                "updated": True,
                "status": "delivery_failed",
                "sent": 0,
                "retryable": False,
                "delivery_attempts": attempts,
            }

    # ── decisions ────────────────────────────────────────────────────────────
    def decide(self, request_id, action, actor, expected_delivery=None, now=None) -> dict:
        now = self.now() if now is None else int(now)
        action = str(action or "").strip().lower()
        if action in ("approved", "approve"):
            action = "approve"
        elif action in ("denied", "deny"):
            action = "deny"
        else:
            return {"ok": False, "outcome": "malformed", "reason": "unknown action"}
        request_id = str(request_id or "")
        ident = self.match_operator(actor)
        if ident is None:
            with self._tx() as conn:
                self._audit(
                    conn,
                    "forged_decision",
                    request_id,
                    actor=actor,
                    detail="identity mismatch",
                    now=now,
                )
            return {"ok": False, "outcome": "forged", "reason": "operator identity mismatch"}
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is None:
                self._audit(
                    conn,
                    "unknown_request",
                    request_id,
                    actor=ident,
                    detail="not found",
                    now=now,
                )
                return {"ok": False, "outcome": "not_found"}
            if ident["platform"] == "cli" and row["kind"] == "tool":
                self._audit(
                    conn,
                    "decision_rejected_tool_cli",
                    request_id,
                    actor=ident,
                    detail="CLI cannot decide tool requests",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "forbidden",
                    "reason": "CLI cannot decide tool requests",
                }
            if (
                ident["platform"] in ("matrix", "telegram")
                and row["status"]
                not in (
                    "expired",
                    "delivery_failed",
                    "dispatch_failed",
                    "gate_rejected",
                    "post_failed",
                    "dispatched",
                    "cancelled",
                )
                and expected_delivery is None
            ):
                self._audit(
                    conn,
                    "forged_delivery_decision",
                    request_id,
                    actor=actor,
                    detail="delivery binding required",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "forged",
                    "reason": "delivery binding required",
                }
            if action == "approve":
                if self.config.approval_cfg()["mode"] != "on":
                    self._audit(
                        conn,
                        "decision_rejected_disabled",
                        request_id,
                        actor=ident,
                        detail="approval mode off",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "approval_disabled",
                        "status": row["status"],
                    }
                if (
                    row["kind"] == "tool"
                    and self.config.tool_approval_cfg()["mode"] != "on"
                ):
                    self._audit(
                        conn,
                        "decision_rejected_disabled",
                        request_id,
                        actor=ident,
                        detail="tool approval mode off",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "approval_disabled",
                        "status": row["status"],
                    }
            if expected_delivery is not None:
                expected_platform = str(
                    (expected_delivery or {}).get("platform") or ""
                )
                if expected_platform != ident["platform"]:
                    self._audit(
                        conn,
                        "forged_delivery_decision",
                        request_id,
                        actor=actor,
                        detail="delivery platform mismatch",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "forged",
                        "reason": "delivery platform mismatch",
                    }
            if expected_delivery is not None and not self._delivery_matches(
                conn, request_id, expected_delivery
            ):
                self._audit(
                    conn,
                    "forged_delivery_decision",
                    request_id,
                    actor=actor,
                    detail="delivery mismatch",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "forged",
                    "reason": "delivery identity mismatch",
                }
            status = row["status"]
            if status in ("pending", "pending_delivery", "delivering"):
                if now >= int(row["expires_at"] or 0):
                    conn.execute(
                        "UPDATE approval_requests SET status='expired',"
                        " error='request expired', terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status=?",
                        (now, self.profile_id, request_id, status),
                    )
                    self._audit(
                        conn,
                        "expired",
                        request_id,
                        actor=actor,
                        detail="decision after expiry",
                        now=now,
                    )
                    return {"ok": False, "outcome": "expired"}
                if status != "pending":
                    self._audit(
                        conn,
                        "decision_before_delivery",
                        request_id,
                        actor=actor,
                        detail=f"status={status}",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "not_delivered",
                        "status": status,
                    }
                desired = "approved" if action == "approve" else "denied"
                terminal_at = now if desired == "denied" else None
                cur = conn.execute(
                    "UPDATE approval_requests SET status=?, decided_at=?,"
                    " decided_action=?, decided_by_platform=?, decided_by_user_id=?,"
                    " decided_by_chat_id=?, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status='pending'"
                    " AND expires_at > ?",
                    (
                        desired,
                        now,
                        action,
                        ident["platform"],
                        ident["user_id"],
                        ident["chat_id"],
                        terminal_at,
                        self.profile_id,
                        request_id,
                        now,
                    ),
                )
                if cur.rowcount != 1:
                    return {"ok": False, "outcome": "race"}
                self._audit(conn, f"decided_{action}", request_id, actor=ident, now=now)
                updated = conn.execute(
                    "SELECT * FROM approval_requests"
                    " WHERE profile_id=? AND request_id=?",
                    (self.profile_id, request_id),
                ).fetchone()
                return {
                    "ok": True,
                    "outcome": "decided",
                    "status": desired,
                    "request": self._decode_request(
                        updated, conn, include_deliveries=True
                    ),
                }
            if status in ("approved", "denied"):
                same_actor = (
                    row["decided_by_platform"] == ident["platform"]
                    and row["decided_by_user_id"] == ident["user_id"]
                    and row["decided_by_chat_id"] == ident["chat_id"]
                )
                same_action = row["decided_action"] == action
                if same_actor and same_action:
                    return {
                        "ok": True,
                        "outcome": "already_decided",
                        "status": status,
                        "idempotent": True,
                    }
                self._audit(
                    conn,
                    "decision_conflict",
                    request_id,
                    actor=ident,
                    detail=f"existing={status}",
                    now=now,
                )
                return {"ok": False, "outcome": "conflict", "status": status}
            self._audit(
                conn,
                "decision_rejected_terminal",
                request_id,
                actor=ident,
                detail=f"status={status}",
                now=now,
            )
            return {"ok": False, "outcome": "terminal", "status": status}

    # ── dispatch ─────────────────────────────────────────────────────────────
    def claim_dispatch(self, request_id, owner, now=None):
        now = self.now() if now is None else int(now)
        cfg = self.config.approval_cfg()
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None or row["status"] != "approved":
                return None
            presend_attempts = int(row["presend_attempts"] or 0)
            next_attempt_at = int(row["presend_next_attempt_at"] or 0)
            if presend_attempts >= PRESEND_MAX_DISPATCH_ATTEMPTS:
                reason = _presend_terminal_detail(presend_attempts)
                conn.execute(
                    "UPDATE approval_requests SET status='dispatch_failed',"
                    " dispatch_result='dispatch_failed', error=?,"
                    " dispatch_claimed_at=NULL, dispatch_owner='',"
                    " dispatch_fencing_token=0, terminal_at=?, version=version+1,"
                    " presend_next_attempt_at=0"
                    " WHERE profile_id=? AND request_id=? AND status='approved'",
                    (reason, now, self.profile_id, str(request_id)),
                )
                self._audit(
                    conn, "dispatch_failed", request_id, detail=reason, now=now
                )
                return None
            decided_at = int(row["decided_at"] or row["expires_at"] or now)
            if decided_at + cfg["dispatch_ttl_seconds"] <= now:
                if presend_attempts > 0:
                    reason = _presend_terminal_detail(
                        presend_attempts, ttl_expired=True
                    )
                    conn.execute(
                        "UPDATE approval_requests SET status='dispatch_failed',"
                        " dispatch_result='dispatch_failed', error=?,"
                        " dispatch_claimed_at=NULL, dispatch_owner='',"
                        " dispatch_fencing_token=0, terminal_at=?,"
                        " version=version+1, presend_next_attempt_at=0"
                        " WHERE profile_id=? AND request_id=? AND status='approved'",
                        (reason, now, self.profile_id, str(request_id)),
                    )
                    self._audit(
                        conn, "dispatch_failed", request_id, detail=reason, now=now
                    )
                    return None
                conn.execute(
                    "UPDATE approval_requests SET status='expired',"
                    " error='approval expired before dispatch', terminal_at=?,"
                    " version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status='approved'",
                    (now, self.profile_id, str(request_id)),
                )
                self._audit(
                    conn,
                    "expired",
                    request_id,
                    detail="approval expired before dispatch",
                    now=now,
                )
                return None
            if next_attempt_at > now:
                return None
            fence = self.store.next_seq(conn, "dispatch_fencing_token")
            prev = int(row["dispatch_fencing_token"] or 0)
            if fence <= prev:
                fence = prev + 1
                self.store.set_seq_at_least(conn, "dispatch_fencing_token", fence)
            cur = conn.execute(
                "UPDATE approval_requests SET status='dispatching',"
                " dispatch_claimed_at=?, dispatch_owner=?, dispatch_fencing_token=?,"
                " version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='approved'",
                (
                    now,
                    str(owner or "")[:128],
                    fence,
                    self.profile_id,
                    str(request_id),
                ),
            )
            if cur.rowcount != 1:
                return None
            self._audit(conn, "dispatch_claimed", request_id, now=now)
            updated = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id)),
            ).fetchone()
            return self._decode_request(updated, conn, include_deliveries=True)

    def defer_dispatch(
        self,
        request_id,
        owner=None,
        fencing_token=None,
        version=None,
        error="",
        *,
        attempts=0,
        now=None,
    ):
        """Return a dispatching request to approved for a bounded pre-send retry.

        Returns ``"deferred"``, ``"exhausted"`` (terminal ``dispatch_failed``),
        or ``""`` when the request cannot be deferred safely.
        """
        now_i = self.now() if now is None else int(now)
        cfg = self.config.approval_cfg()
        with self._tx() as conn:
            return defer_approval_dispatch_tx(
                conn,
                self.store,
                request_id,
                owner=owner,
                fencing_token=fencing_token,
                version=version,
                error=error,
                attempts=attempts,
                now=now_i,
                audit_max=int(cfg["audit_max"]),
                dispatch_ttl=int(cfg["dispatch_ttl_seconds"]),
            )

    def complete_dispatch(
        self,
        request_id,
        status,
        error="",
        now=None,
        *,
        owner=None,
        fencing_token=None,
        version=None,
    ):
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed", "unknown"):
            raise BrokerError("invalid dispatch status")
        error = safe_error(error, 300)
        if owner is None or fencing_token is None or version is None:
            return {"updated": False, "reason": "missing_fencing"}
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return {"updated": False, "reason": "invalid_fencing"}
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] != "dispatching":
                return {"updated": False, "status": row["status"]}
            if str(row["dispatch_owner"] or "") != str(owner):
                return {"updated": False, "reason": "stale_owner"}
            if int(row["dispatch_fencing_token"] or 0) != token_i:
                return {"updated": False, "reason": "stale_fencing_token"}
            if int(row["version"] or 0) != version_i:
                return {"updated": False, "reason": "stale_version"}
            cur = conn.execute(
                "UPDATE approval_requests SET status=?, dispatch_result=?, error=?,"
                " terminal_at=?, version=version+1"
                " WHERE profile_id=? AND request_id=? AND status='dispatching'"
                " AND dispatch_owner=? AND dispatch_fencing_token=? AND version=?",
                (
                    status,
                    status,
                    error,
                    now,
                    self.profile_id,
                    str(request_id),
                    str(owner),
                    token_i,
                    version_i,
                ),
            )
            if cur.rowcount != 1:
                return {"updated": False, "status": "race"}
            self._audit(conn, status, request_id, detail=error, now=now)
            updated = conn.execute(
                "SELECT version FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, str(request_id)),
            ).fetchone()
            return {
                "updated": True,
                "status": status,
                "version": int(updated["version"]) if updated is not None else None,
            }

    def close_tool_request(self, request_id, status, error="", now=None):
        """Close a tool approval request from a gate outcome; never overwrite a decided/executed request."""
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in (
            "denied",
            "expired",
            "delivery_failed",
            "gate_rejected",
            "dispatch_failed",
        ):
            raise BrokerError("invalid tool close status")
        error = safe_error(error, 300)
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=? AND kind='tool'",
                (self.profile_id, str(request_id or "")),
            ).fetchone()
            if row is None:
                return {"updated": False, "reason": "not_found"}
            if row["status"] not in (
                "pending_delivery",
                "delivering",
                "pending",
            ) or row["decided_at"] is not None:
                result = {"updated": False, "status": row["status"]}
                if row["status"] == "dispatching":
                    result["reason"] = "dispatch_in_progress"
                return result
            cur = conn.execute(
                "UPDATE approval_requests SET status=?, error=?, delivery_owner='',"
                " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                " WHERE profile_id=? AND request_id=? AND status=?",
                (
                    status,
                    error,
                    now,
                    self.profile_id,
                    str(request_id),
                    row["status"],
                ),
            )
            if cur.rowcount != 1:
                return {"updated": False, "status": "race"}
            self._audit(conn, status, request_id, detail=error, now=now)
            return {"updated": True, "status": status}

    def close_tool_request_terminal(self, request_id, status, error="", now=None):
        """Close an undecided tool request or finish approved/dispatching via dispatch state."""
        now = self.now() if now is None else int(now)
        closed = self.close_tool_request(request_id, status, error, now=now)
        if closed.get("updated") or closed.get("reason") == "not_found":
            return closed
        if status not in (
            "dispatched",
            "gate_rejected",
            "post_failed",
            "dispatch_failed",
        ):
            return closed
        row = self.get_request(request_id) or {}
        current = str(row.get("status") or "")
        if current == "approved":
            claimed = self.claim_dispatch(
                request_id, f"tool-terminal:{request_id}", now=now
            )
            if claimed is None:
                latest = self.get_request(request_id) or {}
                return {
                    "updated": False,
                    "status": str(latest.get("status") or current),
                }
            return self.complete_dispatch(
                request_id,
                status,
                error,
                now=now,
                owner=claimed.get("dispatch_owner"),
                fencing_token=claimed.get("dispatch_fencing_token"),
                version=claimed.get("version"),
            )
        if current == "dispatching":
            row = self.get_request(request_id) or {}
            return self.complete_dispatch(
                request_id,
                status,
                error,
                now=now,
                owner=row.get("dispatch_owner"),
                fencing_token=row.get("dispatch_fencing_token"),
                version=row.get("version"),
            )
        return closed

    def complete_dispatch_by_tweet(
        self,
        tweet_id,
        status,
        error="",
        now=None,
        *,
        owner=None,
        fencing_token=None,
        version=None,
    ):
        now = self.now() if now is None else int(now)
        status = str(status or "").strip().lower()
        if status not in ("dispatched", "gate_rejected", "post_failed", "dispatch_failed", "unknown"):
            raise BrokerError("invalid dispatch status")
        if owner is None or fencing_token is None or version is None:
            return []
        try:
            token_i = int(fencing_token)
            version_i = int(version)
        except (TypeError, ValueError):
            return []
        error = safe_error(error, 300)
        updated = []
        with self._tx() as conn:
            rows = conn.execute(
                "SELECT request_id FROM approval_requests"
                " WHERE profile_id=? AND kind='reply' AND status='dispatching'"
                " AND tweet_id=? AND dispatch_owner=? AND dispatch_fencing_token=?"
                " AND version=?",
                (
                    self.profile_id,
                    str(tweet_id or ""),
                    str(owner),
                    token_i,
                    version_i,
                ),
            ).fetchall()
            for row in rows:
                rid = row["request_id"]
                cur = conn.execute(
                    "UPDATE approval_requests SET status=?, dispatch_result=?, error=?,"
                    " terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status='dispatching'"
                    " AND dispatch_owner=? AND dispatch_fencing_token=? AND version=?",
                    (
                        status,
                        status,
                        error,
                        now,
                        self.profile_id,
                        rid,
                        str(owner),
                        token_i,
                        version_i,
                    ),
                )
                if cur.rowcount == 1:
                    self._audit(conn, status, rid, detail=error, now=now)
                    updated.append(rid)
        return updated

    # ── recovery ─────────────────────────────────────────────────────────────
    def recover_startup(self, owner="", now=None) -> dict:
        """Recover pre-decision prompt deliveries; never replay X dispatch/work."""
        now = self.now() if now is None else int(now)
        cfg = self.config.approval_cfg()
        max_attempts = int(cfg["delivery_max_attempts"])
        with self._tx() as conn:
            interrupted_delivery = 0
            requeued_delivery = 0
            requeued = []
            expired_interrupted = []
            delivering_rows = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND status='delivering'",
                (self.profile_id,),
            ).fetchall()
            for row in delivering_rows:
                rid = row["request_id"]
                interrupted_delivery += 1
                expired_request = int(row["expires_at"] or 0) <= now
                tool_blocked = (
                    str(row["kind"] or "") == "tool"
                    and int(row["tool_gate_resolved"] or 0) != 0
                )
                if expired_request:
                    conn.execute(
                        "UPDATE approval_requests SET status='expired',"
                        " error='request expired during delivery', delivery_owner='',"
                        " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    expired_interrupted.append(rid)
                    self._audit(
                        conn,
                        "expired",
                        rid,
                        detail="delivery interrupted and expired on restart",
                        now=now,
                    )
                elif tool_blocked:
                    conn.execute(
                        "UPDATE approval_requests SET status='delivery_failed',"
                        " error='delivery interrupted by restart', delivery_owner='',"
                        " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "delivery_failed",
                        rid,
                        detail="delivery interrupted by restart after tool gate resolution",
                        now=now,
                    )
                elif int(row["delivery_attempts"] or 0) >= max_attempts:
                    conn.execute(
                        "UPDATE approval_requests SET status='delivery_failed',"
                        " error='delivery interrupted by restart after max attempts',"
                        " delivery_owner='', delivery_next_attempt_at=0,"
                        " terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "delivery_failed",
                        rid,
                        detail="delivery interrupted by restart after max attempts",
                        now=now,
                    )
                elif self._dedupe_conflict_tx(conn, row):
                    conn.execute(
                        "UPDATE approval_requests SET status='delivery_failed',"
                        " error='delivery interrupted by restart after dedupe superseded',"
                        " delivery_owner='', delivery_next_attempt_at=0,"
                        " terminal_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "delivery_failed",
                        rid,
                        detail="delivery interrupted by restart after dedupe superseded",
                        now=now,
                    )
                else:
                    conn.execute(
                        "UPDATE approval_requests SET status='pending_delivery',"
                        " error='delivery interrupted by restart', delivery_owner='',"
                        " delivery_next_attempt_at=?, version=version+1"
                        " WHERE profile_id=? AND request_id=? AND status='delivering'",
                        (now, self.profile_id, rid),
                    )
                    self._audit(
                        conn,
                        "recovered_delivery_requeued",
                        rid,
                        detail="delivery interrupted by restart",
                        now=now,
                    )
                    requeued.append(rid)
                    requeued_delivery += 1
            self._terminalize_resolved_tool_deliveries_tx(conn, now)
            interrupted_dispatch = conn.execute(
                "UPDATE approval_requests SET status='dispatch_failed',"
                " error='dispatch interrupted by restart',"
                " dispatch_result='dispatch_failed', dispatch_owner='',"
                " terminal_at=?, version=version+1"
                " WHERE profile_id=? AND status='dispatching'"
                " AND NOT EXISTS (SELECT 1 FROM outbound_actions o"
                " WHERE o.profile_id=approval_requests.profile_id"
                " AND o.request_id=approval_requests.request_id"
                " AND o.state IN ('dispatching','unknown'))",
                (now, self.profile_id),
            ).rowcount
            if requeued_delivery:
                self._audit(
                    conn,
                    "recovered_delivery_requeued",
                    detail=(
                        f"requeued={requeued_delivery}"
                        f" interrupted={interrupted_delivery}"
                    ),
                    now=now,
                )
            if interrupted_dispatch:
                self._audit(
                    conn,
                    "recovered_dispatch_failed",
                    detail=f"count={interrupted_dispatch}",
                    now=now,
                )
            expired = list(self._expire_due_tx(conn, now) or [])
            for interrupted_id in expired_interrupted:
                if interrupted_id not in expired:
                    expired.append(interrupted_id)
            undelivered_rows = conn.execute(
                "SELECT request_id, kind, status, delivery_attempts,"
                " delivery_next_attempt_at, expires_at FROM approval_requests"
                " WHERE profile_id=? AND decided_at IS NULL AND expires_at > ?"
                " AND status IN ('pending_delivery','delivery_failed')"
                " ORDER BY id ASC LIMIT 20",
                (self.profile_id, now),
            ).fetchall()
            undelivered = [dict(row) for row in undelivered_rows]
            actionable = [
                str(item["request_id"])
                for item in undelivered
                if str(item.get("status") or "") == "delivery_failed"
            ]
            return {
                "interrupted_delivery": int(interrupted_delivery),
                "interrupted_dispatch": int(interrupted_dispatch),
                "requeued_delivery": int(requeued_delivery),
                "requeued": requeued,
                "actionable": actionable,
                "expired": expired,
                "undelivered": undelivered,
            }

    def requeue_request(
        self,
        request_id,
        actor=None,
        reason="",
        expected_scope=None,
        now=None,
    ) -> dict:
        """Redrive one unexpired, undecided pre-decision request with exact binding."""
        now = self.now() if now is None else int(now)
        request_id = str(request_id or "")
        ident = self.match_operator(actor)
        if ident is None:
            with self._tx() as conn:
                self._audit(
                    conn,
                    "requeue_forged",
                    request_id,
                    actor=actor,
                    detail="identity mismatch",
                    now=now,
                )
            return {
                "ok": False,
                "outcome": "forged",
                "reason": "operator identity mismatch",
            }
        with self._tx() as conn:
            row = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            if row is None:
                self._audit(
                    conn,
                    "requeue_unknown",
                    request_id,
                    actor=ident,
                    detail="not found",
                    now=now,
                )
                return {"ok": False, "outcome": "not_found"}
            status = str(row["status"] or "")
            if int(row["tool_gate_resolved"] or 0):
                self._audit(
                    conn,
                    "requeue_rejected_resolved_tool",
                    request_id,
                    actor=ident,
                    detail=f"status={status}",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "terminal",
                    "status": status,
                }
            if str(row["kind"] or "") == "tool":
                return {
                    "ok": False,
                    "outcome": "not_eligible",
                    "status": status,
                    "reason": "CLI requeue is reply/like only; tool prompt delivery is managed by the gateway gate",
                }
            if status == "expired":
                self._audit(
                    conn,
                    "requeue_rejected_expired",
                    request_id,
                    actor=ident,
                    detail="request expired",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "expired",
                    "status": status,
                    "reason": "request expired; create a fresh request with a new TTL",
                }
            if row["decided_at"] is not None or status in (
                "approved",
                "denied",
                "dispatching",
                "dispatched",
                "gate_rejected",
                "post_failed",
                "dispatch_failed",
                "cancelled",
                "pending",
            ):
                self._audit(
                    conn,
                    "requeue_rejected_terminal",
                    request_id,
                    actor=ident,
                    detail=f"status={status}",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "terminal",
                    "status": status,
                    "reason": "request is already decided, delivered, or dispatched",
                }
            if status == "delivering":
                return {
                    "ok": False,
                    "outcome": "not_eligible",
                    "status": status,
                    "reason": "delivery is in progress",
                }
            if status not in ("delivery_failed", "pending_delivery"):
                return {
                    "ok": False,
                    "outcome": "not_eligible",
                    "status": status,
                    "reason": "request is not a failed pre-decision delivery",
                }
            try:
                summary = json.loads(row["summary_json"] or "{}")
            except ValueError:
                summary = {}
            try:
                meta = json.loads(row["meta_json"] or "{}")
            except ValueError:
                meta = {}
            summary_scope = summary.get("override_scope") if isinstance(summary, dict) else None
            meta_scope = meta.get("override_scope") if isinstance(meta, dict) else None
            has_summary_scope = isinstance(summary_scope, dict) and bool(summary_scope)
            has_meta_scope = isinstance(meta_scope, dict) and bool(meta_scope)
            if has_summary_scope or has_meta_scope or expected_scope is not None:
                if (
                    not has_summary_scope
                    or not has_meta_scope
                    or summary_scope != meta_scope
                ):
                    self._audit(
                        conn,
                        "requeue_forged_scope",
                        request_id,
                        actor=ident,
                        detail="stored override scope mismatch",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "forged",
                        "reason": "stored override scope mismatch",
                    }
                if not isinstance(expected_scope, dict) or not expected_scope:
                    self._audit(
                        conn,
                        "requeue_forged_scope",
                        request_id,
                        actor=ident,
                        detail="expected override scope required",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "invalid_scope",
                        "reason": "expected override scope required",
                    }
                if _sanitize_summary(expected_scope) != summary_scope:
                    self._audit(
                        conn,
                        "requeue_forged_scope",
                        request_id,
                        actor=ident,
                        detail="override scope mismatch",
                        now=now,
                    )
                    return {
                        "ok": False,
                        "outcome": "forged",
                        "reason": "override scope mismatch",
                    }
            if int(row["expires_at"] or 0) <= now:
                conn.execute(
                    "UPDATE approval_requests SET status='expired',"
                    " error='request expired', delivery_owner='',"
                    " delivery_next_attempt_at=0, terminal_at=?, version=version+1"
                    " WHERE profile_id=? AND request_id=? AND status=?",
                    (now, self.profile_id, request_id, status),
                )
                self._audit(
                    conn,
                    "expired",
                    request_id,
                    actor=ident,
                    detail="requeue rejected after expiry",
                    now=now,
                )
                return {
                    "ok": False,
                    "outcome": "expired",
                    "status": "expired",
                    "reason": "request expired; create a fresh request with a new TTL",
                }
            if self._dedupe_conflict_tx(conn, row):
                return {
                    "ok": False,
                    "outcome": "conflict",
                    "status": status,
                    "reason": "dedupe belongs to a newer request",
                }
            attempts = int(row["delivery_attempts"] or 0)
            det = safe_error(reason or "", 300)
            cur = conn.execute(
                "UPDATE approval_requests SET status='pending_delivery',"
                " error='', delivery_owner='', delivery_attempts=0,"
                " delivery_next_attempt_at=0, terminal_at=NULL, version=version+1"
                " WHERE profile_id=? AND request_id=? AND status=?",
                (self.profile_id, request_id, status),
            )
            if cur.rowcount != 1:
                return {"ok": False, "outcome": "race", "status": status}
            detail = f"previous_status={status} attempts={attempts}"
            if det:
                detail = f"{detail} reason={det}"
            self._audit(
                conn,
                "requeued",
                request_id,
                actor=ident,
                detail=detail,
                now=now,
            )
            updated = conn.execute(
                "SELECT * FROM approval_requests"
                " WHERE profile_id=? AND request_id=?",
                (self.profile_id, request_id),
            ).fetchone()
            return {
                "ok": True,
                "outcome": "requeued",
                "status": "pending_delivery",
                "request": self._decode_request(
                    updated, conn, include_deliveries=True
                ),
            }

    def requeue_delivery(self, request_id, *, actor=None, now=None) -> dict:
        """Redrive one unexpired, undecided request whose prompt delivery failed."""
        return self.requeue_request(request_id, actor=actor, now=now)

    # ── audit helper ─────────────────────────────────────────────────────────
    def record_audit(self, action, request_id="", actor=None, detail="", now=None):
        with self._tx() as conn:
            self._audit(conn, action, request_id, actor=actor, detail=detail, now=now)


def submit_tool_request(
    *,
    tweet_id,
    scope_key,
    tool_name,
    args_hash,
    args_redacted,
    tool_why,
    tweet_text="",
    conversation_context="",
    author_id="",
    author_username="",
    conversation_id="",
    turn_id="",
    tool_call_id="",
    session_id="",
    hermes_request_id="",
    hermes_session_key="",
    cfg=None,
    settings=None,
    profile_home=None,
    broker=None,
    now=None,
    expires_at=None,
) -> dict:
    """Record one exact read-only tool-call approval request; no execution occurs here."""
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    tool_cfg = config.tool_approval_cfg()
    if tool_cfg["mode"] != "on":
        return {"created": False, "reason": "tool_approval_disabled"}
    approval = config.approval_cfg()
    if approval["mode"] != "on":
        return {"created": False, "reason": "approval_disabled"}
    if not (
        (approval["matrix_room_id"] and approval["matrix_user_id"])
        or (approval["telegram_chat_id"] and approval["telegram_user_id"])
    ):
        return {"created": False, "reason": "no_approval_delivery_target"}
    if not str(tweet_id or "").strip() or not str(scope_key or "").strip():
        return {"created": False, "reason": "missing_scope"}
    if not str(hermes_request_id or "").strip() or not str(hermes_session_key or "").strip():
        return {"created": False, "reason": "missing_gateway_binding"}
    store = broker or ApprovalBroker(settings=settings, profile_home=profile_home)
    author = str(author_username or "").strip().lower().lstrip("@")
    summary = {
        "tweet_id": str(tweet_id),
        "author_username": author,
        "tweet_text": clip_untrusted(tweet_text, 500),
        "conversation_context": clip_untrusted(
            conversation_context, int(tool_cfg["max_context_chars"])
        ),
        "tool_name": str(tool_name)[:64],
        "args_hash": str(args_hash)[:128],
        "args_redacted": clip_untrusted(
            args_redacted, int(tool_cfg["max_args_chars"])
        ),
        "tool_why": clip_untrusted(tool_why, 500),
        "turn_id": str(turn_id)[:128],
        "tool_call_id": str(tool_call_id)[:128],
    }
    meta = {
        "scope_key": str(scope_key)[:200],
        "hermes_request_id": str(hermes_request_id)[:128],
        "hermes_session_key": str(hermes_session_key)[:256],
        "tool_name": str(tool_name)[:64],
        "args_hash": str(args_hash)[:128],
        "tool_call_id": str(tool_call_id)[:128],
        "turn_id": str(turn_id)[:128],
        "session_id": str(session_id)[:128],
        "tweet_id": str(tweet_id)[:64],
        "conversation_id": str(conversation_id or tweet_id)[:64],
    }
    if expires_at is None:
        now_value = int(store.now() if now is None else now)
        expires_at = now_value + int(tool_cfg["ttl_seconds"])
    return store.create_request(
        "tool",
        str(tweet_id),
        event_uuid=str(scope_key),
        author_id=author_id,
        author_username=author,
        conversation_id=conversation_id or str(tweet_id),
        trigger="tool_call",
        summary=summary,
        meta=meta,
        expires_at=expires_at,
        now=now,
    )


def _cfg_dry_run(cfg) -> bool:
    if not isinstance(cfg, dict):
        return False
    value = cfg.get("dry_run")
    if isinstance(value, bool):
        return value
    return str(value or "").strip().lower() in ("1", "true", "yes", "on")


def submit_reply_request(
    *,
    tweet_id,
    event_uuid="",
    author_id="",
    author_username="",
    text="",
    conversation_id="",
    trigger="",
    cfg=None,
    settings=None,
    profile_home=None,
    broker=None,
    allowlist_nonempty=None,
    approval_reason="",
    override_scope=None,
    state=None,
    now=None,
    moderation_checked=False,
    allowlist_generation=None,
    tweet=None,
    included_tweets=None,
    users=None,
    bot_id=None,
) -> dict:
    """Record a non-allowlisted mention observation; no LLM, counters or X write."""
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    approval = config.approval_cfg()
    if approval["mode"] != "on":
        return {"created": False, "reason": "approval_disabled"}
    if not (
        (approval["matrix_room_id"] and approval["matrix_user_id"])
        or (approval["telegram_chat_id"] and approval["telegram_user_id"])
    ):
        return {"created": False, "reason": "no_approval_delivery_target"}
    if _cfg_dry_run(cfg):
        return {"created": False, "reason": "dry_run"}
    if allowlist_nonempty is None:
        if isinstance(cfg, dict):
            allowlist_nonempty = bool(xbot_allowlist.allowlist_ids(cfg))
        else:
            allowlist_nonempty = False
    if not allowlist_nonempty:
        return {"created": False, "reason": "empty_allowlist"}
    tweet_id = str(tweet_id or "").strip()
    if not tweet_id:
        return {"created": False, "reason": "missing_tweet_id"}
    author = str(author_username or "").strip().lower().lstrip("@")
    author_id = str(author_id or "").strip()
    author_id = author_id if author_id.isascii() and author_id.isdigit() else ""
    bot_name = os.environ.get("XBOT_BOT_USERNAME", "").strip().lower().lstrip("@")
    import xbot_summon

    bot_id = xbot_summon.resolve_bot_id(
        profile_home
        or getattr(getattr(broker, "config", None), "profile_home", None),
        bot_id=bot_id,
    )
    if (bot_name and author == bot_name) or (bot_id and author_id == bot_id):
        return {"created": False, "reason": "self_mention"}
    # Fail closed: approval creation always requires summon authorization for
    # the target tweet. A missing or malformed tweet is a failed preflight, not
    # a reason to skip the check.
    summon_ok, summon = xbot_summon.enforce_for_reply(
        tweet,
        included_tweets=included_tweets,
        users=users,
        bot_id=bot_id or None,
    )
    if not summon_ok:
        try:
            audit_store = getattr(broker, "store", None) if broker is not None else None
        except Exception:  # noqa: BLE001 - audit is best effort
            audit_store = None
        if audit_store is None:
            try:
                audit_store = xbot_store.open_store(
                    settings=settings, profile_home=profile_home, now=now
                )
            except Exception:  # noqa: BLE001 - rejection still fails closed
                audit_store = None
        xbot_summon.record_rejection(
            audit_store, summon, tweet_id=tweet_id, path="approval_submit"
        )
        return {
            "created": False,
            "reason": str(summon.get("code") or xbot_summon.CODE_FAILED),
            "gate_rejected": True,
            "summon_code": str(summon.get("code") or ""),
            "summon_detail": str(summon.get("detail") or ""),
            "transient": bool(summon.get("transient")),
            "guidance": xbot_summon.GUIDANCE,
            "summon": summon,
        }
    if not moderation_checked:
        moderation = xbot_moderation.moderate_inbound_for_config(
            text, cfg, profile_home=profile_home
        )
        if moderation["blocked"]:
            return {"created": False, "reason": moderation["reason"]}
    broker_obj = broker or ApprovalBroker(settings=settings, profile_home=profile_home)
    state_store = getattr(broker_obj, "store", None)
    if state_store is None:
        state_store = xbot_store.open_store(
            settings=settings, profile_home=profile_home, now=now
        )
    reply_state = state_store.reply_status(tweet_id)
    if reply_state == "already_replied":
        return {"created": False, "reason": "already_replied"}
    if reply_state == "already_claimed":
        return {"created": False, "reason": "already_claimed"}
    day = xbot_store.utc_day(
        state_store.now() if now is None else int(now)
    )
    if isinstance(cfg, dict) and cfg.get("max_day") is not None:
        max_day = max(0, int(cfg.get("max_day") or 0))
        if state_store.usage_count("reply", "", day) >= max_day:
            return {"created": False, "reason": "daily_cap"}
    if isinstance(cfg, dict) and cfg.get("max_user_day") is not None:
        max_user_day = max(0, int(cfg.get("max_user_day") or 0))
        cap_subject = author_id or author
        if cap_subject and state_store.usage_count("reply", cap_subject, day) >= max_user_day:
            return {"created": False, "reason": "per_user_cap"}
    import xbot_optout

    optout = xbot_optout.evaluate_suppression(
        text=text or "",
        author_username=author,
        author_id=author_id,
        tweet_id=tweet_id,
        conversation_id=conversation_id or tweet_id,
        profile_home=profile_home,
        now=now,
        record=not bool((cfg or {}).get("dry_run")) if isinstance(cfg, dict) else True,
    )
    if optout.get("blocked"):
        return {
            "created": False,
            "reason": str(optout.get("reason") or "opt-out blocked"),
            "gate_rejected": True,
            "optout_code": str(optout.get("code") or ""),
        }
    store = broker_obj
    summary: dict[str, object] = {
        "tweet_id": tweet_id,
        "author_id": author_id,
        "author_username": author,
        "tweet_text": clip_untrusted(text, 400),
    }
    meta: dict[str, object] = {}
    if author_id:
        meta["author_id"] = author_id
    if allowlist_generation is not None:
        generation = max(0, int(allowlist_generation or 0))
        summary["allowlist_generation"] = generation
        meta["allowlist_generation"] = generation
    if approval_reason:
        summary["approval_reason"] = str(approval_reason)[:120]
        meta["approval_reason"] = str(approval_reason)[:120]
    if isinstance(override_scope, dict) and override_scope:
        summary["override_scope"] = override_scope
        meta["override_scope"] = override_scope
    return store.create_request(
        "reply",
        tweet_id,
        event_uuid=event_uuid,
        author_id=author_id,
        author_username=author,
        conversation_id=conversation_id or tweet_id,
        trigger=trigger,
        summary=summary,
        meta=meta,
        now=now,
        allowlist_generation=allowlist_generation or 0,
    )


# ── CLI ──────────────────────────────────────────────────────────────────────
def _cli_identity(config: xbot_settings.PluginConfig):
    cli_uid = config.approval_cfg()["cli_uid"]
    if not cli_uid:
        return None, "CLI approval identity is not configured (set XBOT_APPROVAL_CLI_UID)"
    uid = str(os.getuid())
    if uid != cli_uid:
        return None, f"CLI UID {uid} does not match configured operator UID"
    return {"platform": "cli", "user_id": uid, "chat_id": "cli"}, None


def _normalize_cli_argv(argv) -> list[str]:
    """Allow legacy request IDs starting with '-' after show/approve/deny/requeue."""
    args = [str(item) for item in argv]
    for index, token in enumerate(args):
        if token in ("show", "approve", "deny", "requeue"):
            if index + 1 < len(args):
                candidate = args[index + 1]
                if candidate.startswith("-") and candidate not in ("-", "--", "-h", "--help"):
                    return args[: index + 1] + ["--", candidate] + args[index + 2 :]
            break
    return args


def _attach_outbound_display(broker, rows) -> None:
    """Best-effort read-only outbox display for CLI list/show."""
    try:
        import xbot_outbound

        ledger = xbot_outbound.OutboundLedger(
            store=broker.store,
            profile_home=getattr(getattr(broker, "config", None), "profile_home", None),
        )
    except Exception:  # noqa: BLE001 - display must never break CLI
        return
    for row in rows:
        if not isinstance(row, dict):
            continue
        rid = str(row.get("request_id") or "")
        try:
            row["outbound_actions"] = ledger.list_actions(request_id=rid, limit=5)
        except Exception:  # noqa: BLE001
            row["outbound_actions"] = []


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="xbot_approval.py")
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--json", action="store_true", dest="as_json")
    sub = parser.add_subparsers(dest="command", required=True)
    p_list = sub.add_parser("list", help="list approval requests")
    p_list.add_argument("--status", default=None)
    p_list.add_argument("--kind", default=None)
    p_list.add_argument("--author", default=None)
    p_list.add_argument("--priority", default=None)
    p_list.add_argument("--risk", default=None)
    p_list.add_argument("--trigger", default=None)
    p_list.add_argument("--approval-reason", default=None, dest="approval_reason")
    p_list.add_argument("--scope-kind", default=None, dest="scope_kind")
    p_list.add_argument("--limit", type=int, default=50)
    p_list.add_argument("--offset", type=int, default=0)
    p_list.add_argument("--sort", default="priority")
    p_show = sub.add_parser("show", help="show one request")
    p_show.add_argument("request_id")
    p_approve = sub.add_parser("approve", help="approve a pending request")
    p_approve.add_argument("request_id")
    p_deny = sub.add_parser("deny", help="deny a pending request")
    p_deny.add_argument("request_id")
    p_requeue = sub.add_parser("requeue", help="requeue a failed pre-decision request")
    p_requeue.add_argument("request_id")
    p_requeue.add_argument("--reason", default="")
    p_requeue.add_argument("--expected-scope", default=None)
    p_requeue.add_argument("--expected-scope-file", default=None)
    args = parser.parse_args(
        _normalize_cli_argv(sys.argv[1:] if argv is None else argv)
    )

    profile_home = xbot_settings.default_profile_home()
    settings = xbot_settings.load_profile_config_settings(profile_home)
    config = xbot_settings.PluginConfig(settings=settings, profile_home=profile_home)
    state_dir = os.path.expanduser(args.state_dir) if args.state_dir else config.state_dir
    broker = ApprovalBroker(
        state_dir=state_dir, profile_home=profile_home, settings=settings
    )
    if args.command == "list":
        listing = broker.inbox_list(
            status=args.status,
            kind=args.kind,
            author=args.author,
            priority=args.priority,
            risk=args.risk,
            trigger=args.trigger,
            approval_reason=args.approval_reason,
            scope_kind=args.scope_kind,
            limit=args.limit,
            offset=args.offset,
            sort=args.sort,
            expire=False,
        )
        rows = listing.get("items") or []
        _attach_outbound_display(broker, rows)
        if args.as_json:
            print(json.dumps(listing, indent=2, sort_keys=True))
        else:
            for row in rows:
                actions = row.get("outbound_actions") or []
                action_text = (
                    " outbound="
                    + ",".join(
                        f"{a.get('action_id')}:{a.get('state')}" for a in actions
                    )
                    if actions
                    else ""
                )
                print(
                    f"{row['request_id']} {row['kind']} {row['status']} "
                    f"priority={row.get('priority') or ''} risk={row.get('risk') or ''} "
                    f"scope={row.get('scope_kind') or ''} "
                    f"tweet={row['tweet_id']} author=@{row.get('author_username') or 'unknown'} "
                    f"expires={_utc(row.get('expires_at'))}{action_text}"
                )
        return 0
    if args.command == "show":
        row = broker.inbox_get(args.request_id, expire=False)
        if row is None:
            print("error: request not found", file=sys.stderr)
            return 1
        _attach_outbound_display(broker, [row])
        if args.as_json:
            print(json.dumps(row, indent=2, sort_keys=True))
        else:
            print(
                f"priority: {row.get('priority') or ''} risk: {row.get('risk') or ''} "
                f"scope: {row.get('scope_kind') or ''} "
                f"approval_reason: {row.get('approval_reason') or ''}"
            )
            print(format_prompt(row, platform="cli"))
            print(f"status: {row['status']}")
            if row.get("error"):
                print(f"error: {row['error']}")
            attempts = int(row.get("delivery_attempts") or 0)
            if attempts:
                next_attempt = row.get("delivery_next_attempt_at") or 0
                next_text = _utc(next_attempt) if next_attempt else "now"
                print(f"delivery_attempts: {attempts} next_attempt: {next_text}")
            for delivery in row.get("deliveries") or []:
                print(
                    f"delivery: {delivery['platform']} {delivery['status']} "
                    f"chat={delivery['chat_id']} message={delivery['message_id']}"
                )
            for action in row.get("outbound_actions") or []:
                print(
                    f"outbound: {action.get('action_id')} {action.get('action_kind')} "
                    f"state={action.get('state')} post={action.get('post_id') or '-'} "
                    f"error_class={action.get('error_class') or '-'}"
                )
            if str(row.get("status") or "") == "unknown":
                print(
                    "reconciliation: unknown outcome is terminal for dispatch; "
                    "only read-only official X evidence can resolve it (never auto-replayed)"
                )
        return 0
    actor, error = _cli_identity(config)
    if actor is None:
        print(f"error: {error}", file=sys.stderr)
        return 1
    if args.command == "requeue":
        raw_scope = args.expected_scope
        if args.expected_scope_file:
            if raw_scope is not None:
                print(
                    "error: use only one of --expected-scope or --expected-scope-file",
                    file=sys.stderr,
                )
                return 1
            try:
                if os.path.getsize(args.expected_scope_file) > 65536:
                    raise ValueError("scope file too large")
                with open(args.expected_scope_file, encoding="utf-8") as fh:
                    raw_scope = fh.read(65537)
            except Exception as exc:  # noqa: BLE001
                print(
                    f"error: cannot read expected scope file: {safe_error(exc)}",
                    file=sys.stderr,
                )
                return 1
        scope = None
        if raw_scope is not None:
            try:
                scope = json.loads(raw_scope)
            except (TypeError, ValueError):
                print("error: --expected-scope must be valid JSON", file=sys.stderr)
                return 1
            if not isinstance(scope, dict) or not scope:
                print(
                    "error: --expected-scope must be a non-empty JSON object",
                    file=sys.stderr,
                )
                return 1
        result = broker.requeue_request(
            args.request_id,
            actor=actor,
            reason=args.reason,
            expected_scope=scope,
        )
        if args.as_json:
            print(json.dumps(result, indent=2, sort_keys=True))
        else:
            if result.get("ok"):
                print(f"requeued: {result.get('status')}")
            else:
                reason = result.get("reason") or ""
                print(
                    f"error: {result.get('outcome')} {result.get('status') or ''} {reason}".strip(),
                    file=sys.stderr,
                )
        return 0 if result.get("ok") else 1
    action = "approve" if args.command == "approve" else "deny"
    existing = broker.get_request(args.request_id)
    if existing is not None and str(existing.get("kind") or "") == "tool":
        print(
            "error: tool approval requests are decided only by the gateway approval runtime "
            "(Matrix/Telegram prompt reactions or buttons)",
            file=sys.stderr,
        )
        return 1
    result = broker.decide(args.request_id, action, actor)
    if args.as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        outcome = result.get("outcome")
        status = result.get("status") or ""
        if result.get("ok"):
            print(f"{outcome}: {status}" if status else str(outcome))
        else:
            reason = result.get("reason") or ""
            print(f"error: {outcome} {status} {reason}".strip(), file=sys.stderr)
    return 0 if result.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
