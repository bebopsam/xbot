"""xbot_settings: environment + Hermes profile-scoped configuration for approvals and reactions.

Every new capability is opt-in: defaults are off/empty. Environment variables win over
optional Hermes plugin settings (``plugins.entries.xbot.settings``); missing or malformed
values fall back to the safe default. Existing reply safety gates still live in
``xbot_worker.load_config`` (dry-run + allowlist dual-source rules unchanged).
"""
from __future__ import annotations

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
            )
        }
    )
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


def _parse_simple_scalar(raw: str):
    text = raw.strip()
    if not text or text.lower() in ("null", "~"):
        return None
    if text[0] in ("'", '"') and len(text) >= 2:
        quote = text[0]
        end = text.find(quote, 1)
        if end != -1:
            return text[1:end]
    if " #" in text:
        text = text.split(" #", 1)[0].rstrip()
    lowered = text.lower()
    if lowered in ("true", "yes", "on"):
        return True
    if lowered in ("false", "no", "off"):
        return False
    if text == "{}":
        return {}
    try:
        return int(text)
    except ValueError:
        pass
    try:
        return float(text)
    except ValueError:
        pass
    return text


def _fallback_profile_config_settings(profile_home) -> dict:
    """Minimal target-profile config.yaml reader when Hermes is not importable.

    Only extracts the plugins.entries.xbot.settings (or config) mapping and never
    consults the process active profile/HERMES_HOME.
    """
    path = os.path.join(os.path.expanduser(str(profile_home)), "config.yaml")
    try:
        with open(path, "r", encoding="utf-8") as handle:
            lines = handle.readlines()
    except Exception:
        return {}
    targets = (
        ("plugins", "entries", "xbot", "settings"),
        ("plugins", "entries", "xbot", "config"),
    )
    stack: list[tuple[int, str]] = []
    out = None
    for raw_line in lines:
        if not raw_line.strip() or raw_line.lstrip().startswith("#"):
            continue
        leading = raw_line[: len(raw_line) - len(raw_line.lstrip(" "))]
        if "\t" in leading:
            continue
        indent = len(leading)
        line = raw_line.strip()
        if ":" not in line:
            continue
        key, _, rest = line.partition(":")
        key = key.strip().strip("'\"")
        if not key:
            continue
        rest = rest.strip()
        while stack and stack[-1][0] >= indent:
            stack.pop()
        parent = tuple(k for _, k in stack)
        full = parent + (key,)
        if full in targets:
            if out is None:
                out = {}
            if not rest or rest == "{}":
                stack.append((indent, key))
            continue
        matched = False
        for target in targets:
            if parent == target:
                if rest:
                    if out is None:
                        out = {}
                    out[key] = _parse_simple_scalar(rest)
                matched = True
                break
        if matched:
            if not rest:
                stack.append((indent, key))
            continue
        if not rest or rest == "{}":
            stack.append((indent, key))
    if not out:
        return {}
    return {"plugins": {"entries": {"xbot": {"settings": out}}}}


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
        raw = [str(item) for item in value]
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
        mode_raw = str(raw.get("mode") or "off").strip().lower()
        mode = "on" if mode_raw in ("on", "1", "true", "yes", "enabled") else "off"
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
        }

    def tool_approval_cfg(self) -> dict:
        raw = {key: self._raw(entry) for key, entry in TOOL_APPROVAL_KEYS.items()}
        mode_raw = str(raw.get("mode") or "off").strip().lower()
        mode = "on" if mode_raw in ("on", "1", "true", "yes", "enabled") else "off"
        return {
            "mode": mode,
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
