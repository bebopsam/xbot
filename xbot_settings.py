"""xbot_settings: environment + Hermes profile-scoped configuration for approvals and reactions.

Every new capability is opt-in: defaults are off/empty. Environment variables win over
optional Hermes plugin settings (``plugins.entries.xbot.settings``); missing or malformed
values fall back to the safe default. Existing reply safety gates still live in
``xbot_worker.load_config`` (dry-run + allowlist dual-source rules unchanged).
"""
from __future__ import annotations

import math
import os

import xbot_identity

# env name, plugin settings key, default
APPROVAL_KEYS = {
    "mode": ("XBOT_APPROVAL_MODE", "approval_mode", "off"),
    "ttl_seconds": ("XBOT_APPROVAL_TTL_SECONDS", "approval_ttl_seconds", 3600),
    "max_pending": ("XBOT_APPROVAL_MAX_PENDING", "approval_max_pending", 20),
    "dispatch_ttl_seconds": (
        "XBOT_APPROVAL_DISPATCH_TTL_SECONDS",
        "approval_dispatch_ttl_seconds",
        300,
    ),
    "audit_max": ("XBOT_APPROVAL_AUDIT_MAX", "approval_audit_max", 1000),
    "delivery_timeout_seconds": ("XBOT_APPROVAL_DELIVERY_TIMEOUT_SECONDS", "approval_delivery_timeout_seconds", 15.0),
    "delivery_max_attempts": ("XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS", "approval_delivery_max_attempts", 3),
    "delivery_retry_seconds": ("XBOT_APPROVAL_DELIVERY_RETRY_SECONDS", "approval_delivery_retry_seconds", 30),
    "poll_seconds": ("XBOT_APPROVAL_POLL_SECONDS", "approval_poll_seconds", 5.0),
    "matrix_room_id": ("XBOT_APPROVAL_MATRIX_ROOM_ID", "approval_matrix_room_id", ""),
    "matrix_user_id": ("XBOT_APPROVAL_MATRIX_USER_ID", "approval_matrix_user_id", ""),
    "telegram_chat_id": ("XBOT_APPROVAL_TELEGRAM_CHAT_ID", "approval_telegram_chat_id", ""),
    "telegram_user_id": ("XBOT_APPROVAL_TELEGRAM_USER_ID", "approval_telegram_user_id", ""),
    "cli_uid": ("XBOT_APPROVAL_CLI_UID", "approval_cli_uid", ""),
    "notify_mode": ("XBOT_APPROVAL_NOTIFY_MODE", "approval_notify_mode", "hybrid"),
    "card_kinds": ("XBOT_APPROVAL_CARD_KINDS", "approval_card_kinds", ""),
    "card_priorities": ("XBOT_APPROVAL_CARD_PRIORITIES", "approval_card_priorities", ""),
    "commands": ("XBOT_APPROVAL_COMMANDS", "approval_commands", "on"),
}

REPLY_OUTCOME_NOTICE = ("XBOT_REPLY_OUTCOME_NOTICE", "reply_outcome_notice", "off")

NOTIFY_KEYS = {
    "card_rate_max": ("XBOT_NOTIFY_CARD_RATE_MAX", "notify_card_rate_max", 60),
    "rate_window_seconds": (
        "XBOT_NOTIFY_RATE_WINDOW_SECONDS",
        "notify_rate_window_seconds",
        60,
    ),
    "digest_interval_seconds": (
        "XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS",
        "notify_digest_interval_seconds",
        0,
    ),
    "digest_max_items": ("XBOT_DIGEST_MAX_ITEMS", "digest_max_items", 20),
    "digest_max_chars": ("XBOT_DIGEST_MAX_CHARS", "digest_max_chars", 3500),
}

OPERATOR_REPLY_KEYS = {
    "allow": ("XBOT_ALLOW_OPERATOR_REPLIES", "allow_operator_replies", False),
    "cooldown_seconds": (
        "XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS",
        "operator_reply_cooldown_seconds",
        0,
    ),
}

TOOL_APPROVAL_KEYS = {
    "mode": ("XBOT_TOOL_APPROVAL_MODE", "tool_approval_mode", "off"),
    "guard_policy": (
        "XBOT_TOOL_APPROVAL_GUARD_POLICY",
        "tool_approval_guard_policy",
        "warn",
    ),
    "ttl_seconds": ("XBOT_TOOL_APPROVAL_TTL_SECONDS", "tool_approval_ttl_seconds", 300),
    "max_args_chars": (
        "XBOT_TOOL_APPROVAL_MAX_ARGS_CHARS",
        "tool_approval_max_args_chars",
        1000,
    ),
    "max_context_chars": (
        "XBOT_TOOL_APPROVAL_MAX_CONTEXT_CHARS",
        "tool_approval_max_context_chars",
        1000,
    ),
    "max_result_chars": (
        "XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS",
        "tool_approval_max_result_chars",
        8000,
    ),
}

OWNER_KEYS = {
    "owner_user_ids": ("XBOT_OWNER_USER_IDS", "owner_user_ids", ""),
    "owner_handles": ("XBOT_OWNER_HANDLES", "owner_handles", ""),
}

POLL_KEYS = {
    "max_pages": ("XBOT_POLL_MAX_PAGES", "poll_max_pages", 5),
    "page_size": ("XBOT_POLL_PAGE_SIZE", "poll_page_size", 100),
}

INGRESS_KEYS = {
    "max_payload_bytes": (
        "XBOT_INGRESS_MAX_PAYLOAD_BYTES",
        "ingress_max_payload_bytes",
        262144,
    ),
    "max_attempts": ("XBOT_INGRESS_MAX_ATTEMPTS", "ingress_max_attempts", 5),
    "claim_lease_seconds": (
        "XBOT_INGRESS_CLAIM_LEASE_SECONDS",
        "ingress_claim_lease_seconds",
        120,
    ),
    "retry_base_seconds": (
        "XBOT_INGRESS_RETRY_BASE_SECONDS",
        "ingress_retry_base_seconds",
        5,
    ),
    "retry_max_seconds": (
        "XBOT_INGRESS_RETRY_MAX_SECONDS",
        "ingress_retry_max_seconds",
        300,
    ),
    "retention_seconds": (
        "XBOT_INGRESS_RETENTION_SECONDS",
        "ingress_retention_seconds",
        7 * 86400,
    ),
    "dead_letter_retention_seconds": (
        "XBOT_INGRESS_DEAD_LETTER_RETENTION_SECONDS",
        "ingress_dead_letter_retention_seconds",
        30 * 86400,
    ),
    "retention_max_rows": (
        "XBOT_INGRESS_RETENTION_MAX_ROWS",
        "ingress_retention_max_rows",
        1000,
    ),
    "audit_max": ("XBOT_INGRESS_AUDIT_MAX", "ingress_audit_max", 5000),
    "stream_lease_seconds": (
        "XBOT_INGRESS_STREAM_LEASE_SECONDS",
        "ingress_stream_lease_seconds",
        300,
    ),
    "metrics_interval_seconds": (
        "XBOT_INGRESS_METRICS_INTERVAL_SECONDS",
        "ingress_metrics_interval_seconds",
        60,
    ),
    "max_pending": ("XBOT_INGRESS_MAX_PENDING", "ingress_max_pending", 10000),
}

RATE_LIMIT_KEYS = {
    "safety_margin": (
        "XBOT_X_RATE_LIMIT_SAFETY_MARGIN",
        "x_rate_limit_safety_margin",
        1.0,
    ),
    "writer_ttl_seconds": (
        "XBOT_X_RATE_LIMIT_WRITER_TTL_SECONDS",
        "x_rate_limit_writer_ttl_seconds",
        60,
    ),
    "max_backoff_seconds": (
        "XBOT_X_RATE_LIMIT_MAX_BACKOFF_SECONDS",
        "x_rate_limit_max_backoff_seconds",
        86400,
    ),
    "audit_max": (
        "XBOT_X_RATE_LIMIT_AUDIT_MAX",
        "x_rate_limit_audit_max",
        1000,
    ),
    "get_retries": (
        "XBOT_X_RATE_LIMIT_GET_RETRIES",
        "x_rate_limit_get_retries",
        0,
    ),
}

OUTBOUND_KEYS = {
    "reconcile_max_actions": (
        "XBOT_OUTBOUND_RECONCILE_MAX_ACTIONS",
        "outbound_reconcile_max_actions",
        5,
    ),
    "reconcile_max_pages": (
        "XBOT_OUTBOUND_RECONCILE_MAX_PAGES",
        "outbound_reconcile_max_pages",
        5,
    ),
    "reconcile_base_backoff_seconds": (
        "XBOT_OUTBOUND_RECONCILE_BASE_BACKOFF_SECONDS",
        "outbound_reconcile_base_backoff_seconds",
        60,
    ),
    "reconcile_max_backoff_seconds": (
        "XBOT_OUTBOUND_RECONCILE_MAX_BACKOFF_SECONDS",
        "outbound_reconcile_max_backoff_seconds",
        3600,
    ),
}

REACTION_KEYS = {
    "mode": ("XBOT_LIKE_MODE", "like_mode", "off"),
    "allow_likes": ("XBOT_ALLOW_LIKES", "allow_likes", False),
    "rubric_path": ("XBOT_LIKE_RUBRIC_PATH", "like_rubric_path", ""),
    "allowed_authors": ("XBOT_LIKE_ALLOWED_AUTHORS", "like_allowed_authors", ""),
    "allowed_topics": ("XBOT_LIKE_ALLOWED_TOPICS", "like_allowed_topics", ""),
    "optout_authors": ("XBOT_LIKE_OPTOUT_AUTHORS", "like_optout_authors", ""),
    "optout_tweet_ids": ("XBOT_LIKE_OPTOUT_TWEET_IDS", "like_optout_tweet_ids", ""),
    "confidence_threshold": ("XBOT_LIKE_CONFIDENCE_THRESHOLD", "like_confidence_threshold", None),
    "risk_threshold": ("XBOT_LIKE_RISK_THRESHOLD", "like_risk_threshold", None),
    "max_per_run": ("XBOT_LIKE_MAX_PER_RUN", "like_max_per_run", 1),
    "max_daily": ("XBOT_LIKE_MAX_DAILY", "like_max_daily", 10),
    "max_per_user_day": ("XBOT_LIKE_MAX_PER_USER_DAY", "like_max_per_user_day", 1),
    "cooldown_seconds": ("XBOT_LIKE_COOLDOWN_SECONDS", "like_cooldown_seconds", 3600),
    "undo_window_seconds": ("XBOT_LIKE_UNDO_WINDOW_SECONDS", "like_undo_window_seconds", 86400),
    "audit_max": ("XBOT_LIKE_AUDIT_MAX", "like_audit_max", 1000),
    "on_mention": ("XBOT_LIKE_ON_MENTION", "like_on_mention", False),
}

MEDIA_CACHE_KEYS = {
    "max_age_seconds": (
        "XBOT_MEDIA_CACHE_MAX_AGE_SECONDS",
        "media_cache_max_age_seconds",
        0,
    ),
    "max_bytes": ("XBOT_MEDIA_CACHE_MAX_BYTES", "media_cache_max_bytes", 0),
    "max_items": ("XBOT_MEDIA_CACHE_MAX_ITEMS", "media_cache_max_items", 0),
}

MEDIA_CACHE_MAX_AGE_SECONDS = 365 * 24 * 60 * 60
MEDIA_CACHE_MAX_BYTES = 10 * 1024 * 1024 * 1024
MEDIA_CACHE_MAX_ITEMS = 100000

CONFIG_KEYS = tuple(
    sorted(
        {
            entry[1]
            for entry in (
                *APPROVAL_KEYS.values(),
                *REACTION_KEYS.values(),
                *TOOL_APPROVAL_KEYS.values(),
                *OPERATOR_REPLY_KEYS.values(),
                *OWNER_KEYS.values(),
                *MEDIA_CACHE_KEYS.values(),
                *POLL_KEYS.values(),
                *INGRESS_KEYS.values(),
                *RATE_LIMIT_KEYS.values(),
                *OUTBOUND_KEYS.values(),
                *NOTIFY_KEYS.values(),
                REPLY_OUTCOME_NOTICE,
            )
        }
    )
)



# Stream configuration is shared by adapter.py, xbot_stream.py, and xbot_tools.py.
# All parsers are finite+bounded: malformed/NaN/inf/non-positive values fall back
# to the documented default, and finite values are clamped into a safe range.
STREAM_RECONCILE_INTERVAL_DEFAULT = 300
STREAM_RECONCILE_INTERVAL_MIN = 30
STREAM_RECONCILE_INTERVAL_MAX = 86400
STREAM_IDLE_TIMEOUT_DEFAULT = 25.0
STREAM_IDLE_TIMEOUT_MIN = 0.05
STREAM_IDLE_TIMEOUT_MAX = 3600.0
STREAM_READ_TIMEOUT_DEFAULT = 90.0
STREAM_READ_TIMEOUT_MIN = 0.05
STREAM_READ_TIMEOUT_MAX = 3600.0
STREAM_BACKOFF_MAX = 60.0
STREAM_AUTH_COOLDOWN_SECONDS = 300.0


def _stream_float_env(name, default, minimum, maximum) -> float:
    raw = os.environ.get(name)
    if raw is None or str(raw).strip() == "":
        return float(default)
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return float(default)
    if not math.isfinite(value) or value <= 0:
        return float(default)
    return max(float(minimum), min(value, float(maximum)))


def stream_idle_timeout() -> float:
    return _stream_float_env(
        "XBOT_STREAM_IDLE_TIMEOUT",
        STREAM_IDLE_TIMEOUT_DEFAULT,
        STREAM_IDLE_TIMEOUT_MIN,
        STREAM_IDLE_TIMEOUT_MAX,
    )


def stream_read_timeout() -> float:
    return _stream_float_env(
        "XBOT_STREAM_READ_TIMEOUT",
        STREAM_READ_TIMEOUT_DEFAULT,
        STREAM_READ_TIMEOUT_MIN,
        STREAM_READ_TIMEOUT_MAX,
    )


def stream_socket_timeout() -> float:
    return min(stream_read_timeout(), stream_idle_timeout())


def stream_reconcile_interval() -> int:
    raw = os.environ.get("XBOT_STREAM_RECONCILE_INTERVAL")
    if raw is None or str(raw).strip() == "":
        return STREAM_RECONCILE_INTERVAL_DEFAULT
    try:
        value = float(raw)
    except (TypeError, ValueError):
        return STREAM_RECONCILE_INTERVAL_DEFAULT
    if not math.isfinite(value) or value <= 0:
        return STREAM_RECONCILE_INTERVAL_DEFAULT
    return max(
        STREAM_RECONCILE_INTERVAL_MIN,
        min(int(value), STREAM_RECONCILE_INTERVAL_MAX),
    )

def default_profile_home() -> str:
    """Resolve the active Hermes profile home without requiring Hermes to be importable."""
    try:
        from hermes_constants import get_hermes_home  # type: ignore

        home = get_hermes_home()
        if home:
            return str(home)
    except Exception:
        pass
    env_home = os.environ.get("HERMES_HOME", "").strip()
    if env_home:
        return os.path.expanduser(env_home)
    return os.path.join(os.path.expanduser("~"), ".hermes")


def resolve_state_dir(profile_home=None) -> str:
    configured = os.environ.get("XBOT_STATE_DIR", "").strip()
    if configured:
        return os.path.expanduser(configured)
    home = profile_home or default_profile_home()
    return os.path.join(os.path.expanduser(str(home)), "xbot")


def profile_dotenv_value(key, profile_home=None):
    """Return an explicitly set value from <profile>/.env, or None if absent.

    Used by owner identity resolution so profile .env sits between process env
    and Hermes plugin settings without changing unrelated setting behavior.
    """
    home = os.path.expanduser(str(profile_home or default_profile_home()))
    path = os.path.join(home, ".env")
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                name, value = line.split("=", 1)
                if name.strip() != key:
                    continue
                value = value.strip()
                if len(value) >= 2 and value[0] == value[-1] and value[0] in ("'", '"'):
                    value = value[1:-1]
                return value
    except (OSError, UnicodeError):
        return None
    return None


def capture_profile_home(ctx=None) -> str:
    """Capture the profile home at registration time (multiplex-safe)."""
    return default_profile_home()


def capture_ctx_settings(ctx) -> dict:
    """Read this plugin's declared config.yaml settings through the Hermes ctx API."""
    out = {}
    get_config = getattr(ctx, "get_config", None)
    if not callable(get_config):
        return out
    for key in CONFIG_KEYS:
        try:
            value = get_config(key, None)
        except Exception:
            value = None
        if value is not None:
            out[key] = value
    return out


def _extract_xbot_settings(cfg) -> dict:
    try:
        entry = ((cfg.get("plugins") or {}).get("entries") or {}).get("xbot") or {}
        settings = entry.get("settings")
        if not isinstance(settings, dict):
            settings = entry.get("config")
        if isinstance(settings, dict):
            return {k: v for k, v in settings.items() if k in CONFIG_KEYS}
    except Exception:
        pass
    return {}


def _yaml_quote_starts_token(text: str, index: int) -> bool:
    """Quotes are delimiters only at scalar or flow-token start, not in words like Sam's."""
    if index == 0:
        return True
    return text[index - 1].isspace() or text[index - 1] in ":,[{"


def _strip_yaml_comment(line: str) -> str:
    """Strip a YAML inline comment while preserving quoted # characters."""
    out = []
    quote = None
    escaped = False
    index = 0
    length = len(line)
    while index < length:
        ch = line[index]
        if quote == '"':
            out.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = None
        elif quote == "'":
            out.append(ch)
            if ch == "'":
                if index + 1 < length and line[index + 1] == "'":
                    out.append(line[index + 1])
                    index += 1
                else:
                    quote = None
        elif ch in ("'", '"') and _yaml_quote_starts_token(line, index):
            quote = ch
            out.append(ch)
        elif ch == "#" and (index == 0 or line[index - 1].isspace()):
            break
        else:
            out.append(ch)
        index += 1
    return "".join(out).rstrip()


def _split_yaml_flow(text: str, separator: str = ",") -> list[str]:
    parts = []
    buf = []
    depth = 0
    quote = None
    escaped = False
    index = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if quote == '"':
            buf.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = None
        elif quote == "'":
            buf.append(ch)
            if ch == "'":
                if index + 1 < length and text[index + 1] == "'":
                    buf.append(text[index + 1])
                    index += 1
                else:
                    quote = None
        elif ch in ("'", '"') and _yaml_quote_starts_token(text, index):
            quote = ch
            buf.append(ch)
        elif ch in "[{":
            depth += 1
            buf.append(ch)
        elif ch in "]}":
            depth -= 1
            buf.append(ch)
        elif ch == separator and depth == 0:
            part = "".join(buf).strip()
            if part:
                parts.append(part)
            buf = []
        else:
            buf.append(ch)
        index += 1
    part = "".join(buf).strip()
    if part:
        parts.append(part)
    return parts


def _split_yaml_key_value(text: str):
    depth = 0
    quote = None
    escaped = False
    index = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if quote == '"':
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = None
        elif quote == "'":
            if ch == "'":
                if index + 1 < length and text[index + 1] == "'":
                    index += 1
                else:
                    quote = None
        elif ch in ("'", '"') and _yaml_quote_starts_token(text, index):
            quote = ch
        elif ch in "[{":
            depth += 1
        elif ch in "]}":
            depth -= 1
        elif ch == ":" and depth == 0:
            next_ch = text[index + 1] if index + 1 < length else ""
            if not next_ch or next_ch.isspace():
                return text[:index], text[index + 1 :]
        index += 1
    return None


def _yaml_flow_depth(text: str) -> int:
    depth = 0
    quote = None
    escaped = False
    index = 0
    length = len(text)
    while index < length:
        ch = text[index]
        if quote == '"':
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = None
        elif quote == "'":
            if ch == "'":
                if index + 1 < length and text[index + 1] == "'":
                    index += 1
                else:
                    quote = None
        elif ch in ("'", '"') and _yaml_quote_starts_token(text, index):
            quote = ch
        elif ch in "[{":
            depth += 1
        elif ch in "]}":
            depth -= 1
        index += 1
    return depth


def _starts_yaml_flow(text: str) -> bool:
    stripped = text.strip()
    if not stripped:
        return False
    if stripped[0] in "[{":
        return True
    rest = stripped
    if stripped == "-" or stripped.startswith("- "):
        rest = stripped[1:].strip()
        if not rest:
            return False
        if rest[0] in "[{":
            return True
    kv = _split_yaml_key_value(rest)
    if kv is None:
        return False
    value = kv[1].strip()
    return bool(value) and value[0] in "[{"


def _unquote_yaml_scalar(text: str) -> str:
    text = text.strip()
    if len(text) >= 2 and text[0] == text[-1] == '"':
        inner = text[1:-1]
        try:
            import json

            value = json.loads(text)
            if isinstance(value, str):
                return value
        except Exception:
            pass
        return inner.replace('\\"', '"').replace("\\n", "\n")
    if len(text) >= 2 and text[0] == text[-1] == "'":
        return text[1:-1].replace("''", "'")
    return text


def _parse_simple_scalar(raw: str):
    text = _strip_yaml_comment(str(raw)).strip()
    if not text or text.lower() in ("null", "~"):
        return None
    if text.startswith("[") and text.endswith("]"):
        inner = text[1:-1].strip()
        if not inner:
            return []
        return [
            _parse_simple_scalar(part) for part in _split_yaml_flow(inner) if part
        ]
    if text.startswith("{") and text.endswith("}"):
        inner = text[1:-1].strip()
        if not inner:
            return {}
        out = {}
        for part in _split_yaml_flow(inner):
            if not part:
                continue
            kv = _split_yaml_key_value(part)
            if kv is None:
                continue
            key, value = kv
            out[str(_unquote_yaml_scalar(key))] = _parse_simple_scalar(value)
        return out
    if text[0] in ("'", '"'):
        return _unquote_yaml_scalar(text)
    lowered = text.lower()
    if lowered in ("true", "yes", "on"):
        return True
    if lowered in ("false", "no", "off"):
        return False
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        pass
    return text


def _parse_yaml_block(items: list[tuple[int, str]], index: int, indent: int):
    if index >= len(items):
        return None, index
    if items[index][0] == indent and (
        items[index][1] == "-" or items[index][1].startswith("- ")
    ):
        out = []
        while index < len(items):
            current_indent, text = items[index]
            if current_indent < indent:
                break
            if current_indent > indent:
                index += 1
                continue
            if not (text == "-" or text.startswith("- ")):
                break
            rest = text[1:].strip()
            index += 1
            if not rest:
                if index < len(items) and items[index][0] > indent:
                    value, index = _parse_yaml_block(items, index, items[index][0])
                    out.append(value)
                else:
                    out.append(None)
                continue
            kv = _split_yaml_key_value(rest) if not rest.startswith(("{", "[")) else None
            if kv is not None:
                key, value = kv
                mapping = {
                    str(_unquote_yaml_scalar(key)): _parse_simple_scalar(value)
                    if value.strip()
                    else None
                }
                if index < len(items) and items[index][0] > indent:
                    nested, index = _parse_yaml_block(items, index, items[index][0])
                    if isinstance(nested, dict):
                        mapping.update(nested)
                out.append(mapping)
            else:
                out.append(_parse_simple_scalar(rest))
        return out, index
    out = {}
    while index < len(items):
        current_indent, text = items[index]
        if current_indent < indent:
            break
        if current_indent > indent:
            index += 1
            continue
        if text == "-" or text.startswith("- "):
            break
        kv = _split_yaml_key_value(text)
        if kv is None:
            index += 1
            continue
        key_raw, rest_raw = kv
        key = str(_unquote_yaml_scalar(key_raw))
        if not key:
            index += 1
            continue
        rest = rest_raw.strip()
        index += 1
        if rest:
            out[key] = _parse_simple_scalar(rest)
            continue
        if index < len(items):
            next_indent, next_text = items[index]
            if next_indent > indent:
                value, index = _parse_yaml_block(items, index, next_indent)
                out[key] = value
                continue
            if next_indent == indent and (
                next_text == "-" or next_text.startswith("- ")
            ):
                value, index = _parse_yaml_block(items, index, next_indent)
                out[key] = value
                continue
        out[key] = None
    return out, index


def _fallback_profile_config_settings(profile_home) -> dict:
    """Minimal target-profile config.yaml reader when Hermes is not importable.

    Handles YAML comments plus block/flow mappings and lists so the
    plugins.entries.xbot.settings (or config) mapping is extracted without ever
    consulting the process active profile/HERMES_HOME.
    """
    path = os.path.join(os.path.expanduser(str(profile_home)), "config.yaml")
    try:
        with open(path, "r", encoding="utf-8") as handle:
            lines = handle.readlines()
    except Exception:
        return {}
    items: list[tuple[int, str]] = []
    pending = None
    pending_indent = 0
    for raw_line in lines:
        if not raw_line.strip():
            continue
        leading = raw_line[: len(raw_line) - len(raw_line.lstrip(" "))]
        if "\t" in leading:
            continue
        line = _strip_yaml_comment(raw_line)
        stripped = line.strip()
        if not stripped:
            continue
        if pending is not None:
            pending = pending + " " + stripped
            if _yaml_flow_depth(pending) <= 0:
                items.append((pending_indent, pending))
                pending = None
            continue
        indent = len(line) - len(line.lstrip(" "))
        if _starts_yaml_flow(stripped) and _yaml_flow_depth(stripped) > 0:
            pending = stripped
            pending_indent = indent
            continue
        items.append((indent, stripped))
    if pending is not None:
        items.append((pending_indent, pending))
    if not items:
        return {}
    try:
        parsed, _ = _parse_yaml_block(items, 0, items[0][0])
    except Exception:
        return {}
    if not isinstance(parsed, dict):
        return {}
    plugins = parsed.get("plugins")
    entries = plugins.get("entries") if isinstance(plugins, dict) else None
    xbot_entry = entries.get("xbot") if isinstance(entries, dict) else None
    if not isinstance(xbot_entry, dict):
        return {}
    settings = xbot_entry.get("settings")
    if not isinstance(settings, dict):
        settings = xbot_entry.get("config")
    if not isinstance(settings, dict):
        return {}
    return {"plugins": {"entries": {"xbot": {"settings": settings}}}}


def load_profile_config_settings(profile_home=None) -> dict:
    """Best-effort read of plugins.entries.xbot.settings for standalone CLI use.

    When profile_home is given, read only that profile's config.yaml (never the
    active HERMES_HOME profile). Hermes may not be importable from a bare system
    python; missing config is safe (defaults apply). Never raises.
    """
    if profile_home:
        path = os.path.join(os.path.expanduser(str(profile_home)), "config.yaml")
        try:
            from pathlib import Path

            from hermes_cli.config import read_user_config_raw  # type: ignore

            cfg = read_user_config_raw(Path(path)) or {}
            if isinstance(cfg, dict):
                return _extract_xbot_settings(cfg)
        except Exception:
            pass
        return _extract_xbot_settings(_fallback_profile_config_settings(profile_home))
    try:
        from hermes_cli.config import load_config_readonly  # type: ignore

        cfg = load_config_readonly() or {}
    except Exception:
        return {}
    return _extract_xbot_settings(cfg)


def _env_or_setting(entry, settings):
    env_name, config_key, default = entry
    if env_name in os.environ:
        return os.environ.get(env_name)
    if isinstance(settings, dict) and config_key in settings:
        value = settings.get(config_key)
        if value is not None:
            return value
    return default


def reply_outcome_notice_mode(settings) -> str:
    return "on" if _env_or_setting(REPLY_OUTCOME_NOTICE, settings) == "on" else "off"


def approval_delivery_targets(cfg) -> list[tuple[str, str]]:
    return [
        (platform, cfg[chat_key])
        for platform, chat_key, user_key in (
            ("telegram", "telegram_chat_id", "telegram_user_id"),
            ("matrix", "matrix_room_id", "matrix_user_id"),
        )
        if cfg[chat_key] and cfg[user_key]
    ]


def _as_bool(value, default=False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    text = str(value).strip().lower()
    if text in ("1", "true", "yes", "on"):
        return True
    if text in ("0", "false", "no", "off", ""):
        return False
    return default


def _as_int(value, default, minimum=None, maximum=None) -> int:
    try:
        parsed = int(str(value).strip())
    except (TypeError, ValueError):
        parsed = default
    if minimum is not None:
        parsed = max(minimum, parsed)
    if maximum is not None:
        parsed = min(maximum, parsed)
    return parsed


def _as_float(value, default, minimum=None, maximum=None):
    if value is None or value == "":
        return default
    try:
        parsed = float(str(value).strip())
    except (TypeError, ValueError):
        return default
    if minimum is not None:
        parsed = max(minimum, parsed)
    if maximum is not None:
        parsed = min(maximum, parsed)
    return parsed


def _as_list(value) -> list[str]:
    if isinstance(value, (list, tuple)):
        raw = [str(item) for item in value if item is not None]
    elif value is None:
        raw = []
    else:
        raw = str(value).split(",")
    return [item.strip() for item in raw if str(item).strip()]


class PluginConfig:
    """Resolved configuration for one profile; env is read at call time."""

    def __init__(self, settings=None, profile_home=None):
        self.settings = dict(settings or {})
        self.profile_home = profile_home or default_profile_home()
        self.state_dir = resolve_state_dir(self.profile_home)

    def _raw(self, entry):
        return _env_or_setting(entry, self.settings)

    def approval_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in APPROVAL_KEYS.items()}
        notify = {key: self._raw(entry) for key, entry in NOTIFY_KEYS.items()}
        mode_raw = str(raw.get("mode") or "off").strip().lower()
        mode = "on" if mode_raw in ("on", "1", "true", "yes", "enabled") else "off"
        notify_mode = str(raw.get("notify_mode") or "hybrid").strip().lower()
        if notify_mode not in ("hybrid", "cards", "digest"):
            notify_mode = "hybrid"
        return {
            "mode": mode,
            "ttl_seconds": _as_int(raw["ttl_seconds"], 3600, minimum=1),
            "max_pending": _as_int(raw["max_pending"], 20, minimum=0),
            "dispatch_ttl_seconds": _as_int(raw["dispatch_ttl_seconds"], 300, minimum=1),
            "audit_max": _as_int(raw["audit_max"], 1000, minimum=1),
            "delivery_timeout_seconds": _as_float(raw["delivery_timeout_seconds"], 15.0, minimum=0.1),
            "delivery_max_attempts": _as_int(raw["delivery_max_attempts"], 3, minimum=1, maximum=10),
            "delivery_retry_seconds": _as_int(raw["delivery_retry_seconds"], 30, minimum=1, maximum=3600),
            "poll_seconds": _as_float(raw["poll_seconds"], 5.0, minimum=0.1),
            "matrix_room_id": str(raw["matrix_room_id"] or "").strip(),
            "matrix_user_id": str(raw["matrix_user_id"] or "").strip(),
            "telegram_chat_id": str(raw["telegram_chat_id"] or "").strip(),
            "telegram_user_id": str(raw["telegram_user_id"] or "").strip(),
            "cli_uid": str(raw["cli_uid"] or "").strip(),
            "notify_mode": notify_mode,
            "card_kinds": [
                item.lower() for item in _as_list(raw["card_kinds"])
            ],
            "card_priorities": [
                item.lower() for item in _as_list(raw["card_priorities"])
            ],
            "commands": str(raw["commands"] or "on").strip().lower()
            not in ("off", "0", "false", "no", "disabled"),
            "card_rate_max": _as_int(
                notify["card_rate_max"], 60, minimum=1, maximum=100000
            ),
            "rate_window_seconds": _as_int(
                notify["rate_window_seconds"], 60, minimum=1, maximum=86400
            ),
            "digest_interval_seconds": _as_int(
                notify["digest_interval_seconds"], 0, minimum=0, maximum=86400
            ),
            "digest_max_items": _as_int(
                notify["digest_max_items"], 20, minimum=1, maximum=200
            ),
            "digest_max_chars": _as_int(
                notify["digest_max_chars"], 3500, minimum=500, maximum=4096
            ),
        }

    def tool_approval_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in TOOL_APPROVAL_KEYS.items()}
        mode_raw = str(raw.get("mode") or "off").strip().lower()
        mode = "on" if mode_raw in ("on", "1", "true", "yes", "enabled") else "off"
        guard_policy_raw = str(raw.get("guard_policy") or "").strip().lower()
        if not guard_policy_raw:
            guard_policy = "warn"
        elif guard_policy_raw in ("warn", "strict"):
            guard_policy = guard_policy_raw
        else:
            # Unknown/invalid policy values fail closed to strict rather than
            # silently downgrading to warn (which permits calls without a guard).
            guard_policy = "strict"
        return {
            "mode": mode,
            "guard_policy": guard_policy,
            "ttl_seconds": _as_int(raw["ttl_seconds"], 300, minimum=1, maximum=3600),
            "max_args_chars": _as_int(raw["max_args_chars"], 1000, minimum=200, maximum=2000),
            "max_context_chars": _as_int(
                raw["max_context_chars"], 1000, minimum=200, maximum=2000
            ),
            "max_result_chars": _as_int(
                raw["max_result_chars"], 8000, minimum=1000, maximum=20000
            ),
        }

    def operator_replies_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in OPERATOR_REPLY_KEYS.items()}
        return {
            "allow": _as_bool(raw["allow"], False),
            "cooldown_seconds": _as_int(
                raw["cooldown_seconds"], 0, minimum=0, maximum=86400
            ),
        }

    def media_cache_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in MEDIA_CACHE_KEYS.items()}
        max_age_seconds = _as_int(
            raw["max_age_seconds"],
            0,
            minimum=0,
            maximum=MEDIA_CACHE_MAX_AGE_SECONDS,
        )
        max_bytes = _as_int(
            raw["max_bytes"], 0, minimum=0, maximum=MEDIA_CACHE_MAX_BYTES
        )
        max_items = _as_int(
            raw["max_items"], 0, minimum=0, maximum=MEDIA_CACHE_MAX_ITEMS
        )
        return {
            "max_age_seconds": max_age_seconds,
            "max_bytes": max_bytes,
            "max_items": max_items,
            "enabled": bool(max_age_seconds or max_bytes or max_items),
        }

    def poll_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in POLL_KEYS.items()}
        return {
            "max_pages": _as_int(raw["max_pages"], 5, minimum=1, maximum=10),
            "page_size": _as_int(raw["page_size"], 100, minimum=5, maximum=100),
        }

    def ingress_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in INGRESS_KEYS.items()}
        retry_base = _as_int(raw["retry_base_seconds"], 5, minimum=1, maximum=300)
        retry_max = _as_int(
            raw["retry_max_seconds"], 300, minimum=retry_base, maximum=3600
        )
        return {
            "max_payload_bytes": _as_int(
                raw["max_payload_bytes"],
                262144,
                minimum=1024,
                maximum=1048576,
            ),
            "max_attempts": _as_int(raw["max_attempts"], 5, minimum=1, maximum=100),
            "claim_lease_seconds": _as_int(
                raw["claim_lease_seconds"], 120, minimum=5, maximum=3600
            ),
            "retry_base_seconds": retry_base,
            "retry_max_seconds": max(retry_base, retry_max),
            "retention_seconds": _as_int(
                raw["retention_seconds"], 7 * 86400, minimum=60, maximum=90 * 86400
            ),
            "dead_letter_retention_seconds": _as_int(
                raw["dead_letter_retention_seconds"],
                30 * 86400,
                minimum=60,
                maximum=365 * 86400,
            ),
            "retention_max_rows": _as_int(
                raw["retention_max_rows"], 1000, minimum=1, maximum=100000
            ),
            "audit_max": _as_int(raw["audit_max"], 5000, minimum=1, maximum=100000),
            "stream_lease_seconds": _as_int(
                raw["stream_lease_seconds"], 300, minimum=1, maximum=3600
            ),
            "metrics_interval_seconds": _as_int(
                raw["metrics_interval_seconds"], 60, minimum=1, maximum=3600
            ),
            "max_pending": _as_int(
                raw["max_pending"], 10000, minimum=1, maximum=1000000
            ),
        }

    def outbound_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in OUTBOUND_KEYS.items()}
        base = _as_int(
            raw["reconcile_base_backoff_seconds"],
            60,
            minimum=1,
            maximum=3600,
        )
        maximum = _as_int(
            raw["reconcile_max_backoff_seconds"],
            3600,
            minimum=base,
            maximum=86400,
        )
        return {
            "reconcile_max_actions": _as_int(
                raw["reconcile_max_actions"], 5, minimum=1, maximum=50
            ),
            "reconcile_max_pages": _as_int(
                raw["reconcile_max_pages"], 5, minimum=1, maximum=20
            ),
            "reconcile_base_backoff_seconds": base,
            "reconcile_max_backoff_seconds": maximum,
        }

    def rate_limit_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in RATE_LIMIT_KEYS.items()}
        return {
            "safety_margin": _as_float(
                raw["safety_margin"], 1.0, minimum=0.1, maximum=1.0
            ),
            "writer_ttl_seconds": _as_int(
                raw["writer_ttl_seconds"], 60, minimum=40, maximum=300
            ),
            "max_backoff_seconds": _as_int(
                raw["max_backoff_seconds"], 86400, minimum=1, maximum=86400
            ),
            "audit_max": _as_int(
                raw["audit_max"], 1000, minimum=1, maximum=100000
            ),
            "get_retries": _as_int(raw["get_retries"], 0, minimum=0, maximum=2),
        }

    def reactions_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in REACTION_KEYS.items()}
        mode_raw = str(raw.get("mode") or "off").strip().lower()
        mode = mode_raw if mode_raw in ("off", "propose", "auto") else "off"
        return {
            "mode": mode,
            "allow_likes": _as_bool(raw["allow_likes"], False),
            "rubric_path": str(raw["rubric_path"] or "").strip(),
            "allowed_authors": [
                item.lower().lstrip("@") for item in _as_list(raw["allowed_authors"])
            ],
            "allowed_topics": [item.lower() for item in _as_list(raw["allowed_topics"])],
            "optout_authors": [
                item.lower().lstrip("@") for item in _as_list(raw["optout_authors"])
            ],
            "optout_tweet_ids": _as_list(raw["optout_tweet_ids"]),
            "confidence_threshold": _as_float(raw["confidence_threshold"], None, minimum=0.0, maximum=1.0),
            "risk_threshold": _as_float(raw["risk_threshold"], None, minimum=0.0, maximum=1.0),
            "max_per_run": _as_int(raw["max_per_run"], 1, minimum=0),
            "max_daily": _as_int(raw["max_daily"], 10, minimum=0),
            "max_per_user_day": _as_int(raw["max_per_user_day"], 1, minimum=0),
            "cooldown_seconds": _as_int(raw["cooldown_seconds"], 3600, minimum=0),
            "undo_window_seconds": _as_int(raw["undo_window_seconds"], 86400, minimum=0),
            "audit_max": _as_int(raw["audit_max"], 1000, minimum=1),
            "on_mention": _as_bool(raw["on_mention"], False),
        }

    def owner_identity_cfg(self) -> dict:
        # Precedence for owner identity only: process env > profile .env > settings.
        # An explicit blank value at a higher layer (process env or profile .env)
        # wins and fails closed.
        raw = {}
        for key, entry in OWNER_KEYS.items():
            env_name, config_key, default = entry
            if env_name in os.environ:
                raw[key] = os.environ.get(env_name)
                continue
            dotenv_value = profile_dotenv_value(env_name, self.profile_home)
            if dotenv_value is not None:
                raw[key] = dotenv_value
                continue
            if (
                isinstance(self.settings, dict)
                and config_key in self.settings
                and self.settings.get(config_key) is not None
            ):
                raw[key] = self.settings.get(config_key)
                continue
            raw[key] = default
        return xbot_identity.normalize_owner_config(
            {
                "owner_user_ids": _as_list(raw["owner_user_ids"]),
                "owner_handles": _as_list(raw["owner_handles"]),
            }
        )


def load_config(settings=None, profile_home=None) -> PluginConfig:
    return PluginConfig(settings=settings, profile_home=profile_home)
