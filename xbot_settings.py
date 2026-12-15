"""xbot_settings: environment + Hermes profile-scoped configuration for approvals and reactions.

Every new capability is opt-in: defaults are off/empty. Environment variables win over
optional Hermes plugin settings (``plugins.entries.xbot.settings``); missing or malformed
values fall back to the safe default. Existing reply safety gates still live in
``xbot_worker.load_config`` (dry-run + allowlist dual-source rules unchanged).
"""
from __future__ import annotations

import os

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
        30,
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

CONFIG_KEYS = tuple(
    sorted(
        {
            entry[1]
            for entry in (
                *APPROVAL_KEYS.values(),
                *REACTION_KEYS.values(),
                *TOOL_APPROVAL_KEYS.values(),
                *OPERATOR_REPLY_KEYS.values(),
                *INGRESS_KEYS.values(),
                *RATE_LIMIT_KEYS.values(),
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


def load_profile_config_settings(profile_home=None) -> dict:
    """Best-effort read of plugins.entries.xbot.settings for standalone CLI use.

    Hermes may not be importable from a bare system python; missing config is safe
    (defaults apply). Never raises.
    """
    try:
        from hermes_cli.config import load_config_readonly  # type: ignore

        if profile_home:
            # load_config_readonly follows the active HERMES_HOME; a standalone CLI
            # should set HERMES_HOME for the profile it targets (documented).
            pass
        cfg = load_config_readonly() or {}
    except Exception:
        return {}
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
                raw["stream_lease_seconds"], 30, minimum=1, maximum=3600
            ),
            "metrics_interval_seconds": _as_int(
                raw["metrics_interval_seconds"], 60, minimum=1, maximum=3600
            ),
            "max_pending": _as_int(
                raw["max_pending"], 10000, minimum=1, maximum=1000000
            ),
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


def load_config(settings=None, profile_home=None) -> PluginConfig:
    return PluginConfig(settings=settings, profile_home=profile_home)
