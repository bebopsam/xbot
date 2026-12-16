"""xbot_identity: deterministic X author classification and trusted prompt metadata.

The gateway is the only trusted source of sender identity.  This module derives
owner/allowlist/third-party roles strictly from the configured numeric owner
user IDs and expected handles plus X API author data; it never consults tweet
text, display names, media, model output, or allowlist membership to decide who
the designated owner is.  Rendering produces a delimited block that may be
included in model context as gateway metadata, separate from untrusted tweet
content.  Untrusted bracket/angle glyphs are intentionally normalized for prompt
safety; this normalization is lossy by design.
"""
from __future__ import annotations

import re
import unicodedata

DISPLAY_NAME_MAX_LENGTH = 80
_HANDLE_RE = re.compile(r"^[A-Za-z0-9_]{1,15}$")

BLOCK_OPEN = "[Gateway-verified X author]"
BLOCK_CLOSE = "[/Gateway-verified X author]"
UNVERIFIED_BLOCK_OPEN = "[Unverified X event preview author]"
UNVERIFIED_BLOCK_CLOSE = "[/Unverified X event preview author]"

# Map ASCII and common fullwidth/confusable bracket forms so untrusted text can
# never reproduce the gateway metadata delimiters (or a look-alike).
_BRACKET_TRANSLATION = str.maketrans(
    {
        "[": "(",
        "]": ")",
        "［": "(",  # fullwidth left square bracket
        "］": ")",  # fullwidth right square bracket
        "【": "(",
        "】": ")",
        "〔": "(",
        "〕": ")",
        "〖": "(",
        "〗": ")",
        "〘": "(",
        "〙": ")",
        "〚": "(",
        "〛": ")",
        "﹝": "(",
        "﹞": ")",
        "<": "‹",
        ">": "›",
        "＜": "‹",  # fullwidth less-than
        "＞": "›",  # fullwidth greater-than
    }
)

_WARNINGS = (
    "none",
    "owner_handle_drift",
    "handle_match_without_owner_user_id",
)
_ROLES = ("designated_owner", "allowlisted", "third_party")
_OVERRIDES = ("none", "owner_thread")


def normalize_user_id(value) -> str:
    """Return a digit-only X numeric user ID, or '' if missing/malformed."""
    if value is None:
        return ""
    raw = str(value).strip()
    if not raw or not raw.isascii() or not raw.isdigit():
        return ""
    return raw


def normalize_handle(value) -> str:
    """Return a lowercase X handle without '@', or '' if invalid."""
    if value is None:
        return ""
    raw = str(value).strip()
    if raw.startswith("@"):
        raw = raw[1:]
    if not raw or not _HANDLE_RE.fullmatch(raw):
        return ""
    return raw.lower()


def _as_items(value) -> list[str]:
    if isinstance(value, (list, tuple, set)):
        raw = [str(item) for item in value]
    elif value is None:
        raw = []
    else:
        raw = str(value).split(",")
    return [item.strip() for item in raw if str(item).strip()]


def normalize_owner_config(owner_config) -> dict:
    """Normalize an owner identity config mapping to validated ID/handle lists."""
    if not isinstance(owner_config, dict):
        owner_config = {}
    ids = []
    seen_ids = set()
    for item in _as_items(owner_config.get("owner_user_ids")):
        normalized = normalize_user_id(item)
        if normalized and normalized not in seen_ids:
            seen_ids.add(normalized)
            ids.append(normalized)
    handles = []
    seen_handles = set()
    for item in _as_items(owner_config.get("owner_handles")):
        normalized = normalize_handle(item)
        if normalized and normalized not in seen_handles:
            seen_handles.add(normalized)
            handles.append(normalized)
    return {"owner_user_ids": ids, "owner_handles": handles}


def neutralize_untrusted_text(value, *, single_line=False) -> str:
    """Neutralize untrusted X content for prompt/context embedding.

    Strips control/format/bidi and line-separator characters (flattening line
    breaks to spaces), neutralizes ASCII and common fullwidth/confusable
    bracket forms, and optionally collapses to one line.  The result remains
    untrusted data; it can never contain the gateway block delimiters.
    """
    if value is None:
        return ""
    chars = []
    for char in str(value):
        if char in "\r\n\t\v\f":
            chars.append(" ")
            continue
        category = unicodedata.category(char)
        if category.startswith("C") or category in ("Zl", "Zp"):
            continue
        if category == "Ps":
            chars.append("(")
            continue
        if category == "Pe":
            chars.append(")")
            continue
        if char.isspace():
            chars.append(" ")
            continue
        chars.append(char)
    text = "".join(chars).translate(_BRACKET_TRANSLATION)
    if single_line:
        text = re.sub(r"\s+", " ", text).strip()
    else:
        text = re.sub(r" {2,}", " ", text)
    return text


def sanitize_display_name(value, max_len=DISPLAY_NAME_MAX_LENGTH) -> str:
    """Sanitize an untrusted X display name for a single metadata line.

    Removes control/format/bidi and line-separator characters, collapses
    whitespace to single spaces, neutralizes block delimiters/angle brackets,
    and bounds the result.  The value is still explicitly untrusted.
    """
    text = neutralize_untrusted_text(value, single_line=True)
    try:
        limit = max(1, int(max_len))
    except (TypeError, ValueError):
        limit = DISPLAY_NAME_MAX_LENGTH
    if len(text) > limit:
        text = text[: max(1, limit - 1)].rstrip() + "…"
    return text


def classify_author(
    user_id=None,
    handle=None,
    display_name: str | None = "",
    *,
    allowlisted=False,
    approval_override="none",
    owner_config=None,
    verified=True,
) -> dict:
    """Classify an author deterministically from X API data and owner config.

    ``is_designated_owner`` is strictly ``owner_user_id_matches``: configured
    numeric owner IDs are the hard line.  Expected handles only produce
    verification/drift warnings and never designate an owner.
    """
    config = normalize_owner_config(owner_config)
    normalized_id = normalize_user_id(user_id)
    normalized_handle = normalize_handle(handle)
    verified_bool = bool(verified)
    if verified_bool:
        owner_user_id_matches = bool(
            normalized_id and normalized_id in set(config["owner_user_ids"])
        )
        owner_handle_matches = bool(
            normalized_handle and normalized_handle in set(config["owner_handles"])
        )
        handle_drift = bool(
            owner_user_id_matches
            and config["owner_handles"]
            and not owner_handle_matches
        )
        if handle_drift:
            identity_warning = "owner_handle_drift"
        elif owner_handle_matches and not owner_user_id_matches:
            identity_warning = "handle_match_without_owner_user_id"
        else:
            identity_warning = "none"
    else:
        owner_user_id_matches = False
        owner_handle_matches = False
        handle_drift = False
        identity_warning = "none"
    is_designated_owner = verified_bool and owner_user_id_matches
    allowlisted_bool = bool(allowlisted)
    if is_designated_owner:
        role = "designated_owner"
    elif allowlisted_bool:
        role = "allowlisted"
    else:
        role = "third_party"
    override = str(approval_override or "none").strip().lower()
    if not verified_bool or override not in _OVERRIDES:
        override = "none"
    display_name_untrusted = sanitize_display_name(display_name) or "unknown"
    return {
        "handle": normalized_handle or "unknown",
        "user_id": normalized_id or "unknown",
        "display_name_untrusted": display_name_untrusted,
        "allowlisted": allowlisted_bool,
        "owner_user_id_matches": owner_user_id_matches,
        "owner_handle_matches": owner_handle_matches,
        "handle_drift": handle_drift,
        "identity_warning": identity_warning,
        "is_designated_owner": is_designated_owner,
        "role": role,
        "approval_override": override,
        "verified": verified_bool,
    }


def _bool_text(value) -> str:
    return "true" if bool(value) else "false"


def identity_log_fields(identity) -> dict:
    """Return bounded, log-safe identity fields with no untrusted text."""
    identity = identity if isinstance(identity, dict) else {}
    verified = bool(identity.get("verified", True))
    raw_role = identity.get("role")
    role = raw_role if raw_role in _ROLES else "third_party"
    allowlisted = bool(identity.get("allowlisted"))
    owner_flag = bool(identity.get("is_designated_owner"))
    owner_matches = bool(identity.get("owner_user_id_matches"))
    if not verified:
        role = "allowlisted" if allowlisted else "third_party"
        is_designated_owner = False
        warning = "none"
    else:
        consistent_owner = (
            raw_role == "designated_owner" and owner_flag and owner_matches
        )
        inconsistent_owner = (
            raw_role == "designated_owner" or owner_flag or owner_matches
        ) and not consistent_owner
        if inconsistent_owner:
            role = "allowlisted" if allowlisted else "third_party"
            warning = "none"
        else:
            role = "designated_owner" if consistent_owner else role
            warning = (
                identity.get("identity_warning")
                if identity.get("identity_warning") in _WARNINGS
                else "none"
            )
        is_designated_owner = consistent_owner
    return {
        "user_id": normalize_user_id(identity.get("user_id")) or "unknown",
        "role": role,
        "is_designated_owner": is_designated_owner,
        "identity_warning": warning,
    }


def log_author_identity(identity, logger, *, tweet_id=None) -> dict:
    """Emit one bounded author identity audit line and return its fields."""
    fields = identity_log_fields(identity)
    logger.info(
        "xbot author identity tweet=%s user_id=%s role=%s is_designated_owner=%s identity_warning=%s",
        normalize_user_id(tweet_id) or "unknown",
        fields["user_id"],
        fields["role"],
        fields["is_designated_owner"],
        fields["identity_warning"],
    )
    return fields


def render_author_block(identity) -> str:
    """Render a delimited gateway-verified (or unverified preview) author block."""
    identity = identity if isinstance(identity, dict) else {}
    handle = normalize_handle(identity.get("handle")) or "unknown"
    user_id = normalize_user_id(identity.get("user_id")) or "unknown"
    display_name = sanitize_display_name(identity.get("display_name_untrusted")) or "unknown"
    allowlisted = bool(identity.get("allowlisted"))
    raw_role = identity.get("role")
    role = raw_role if raw_role in _ROLES else "third_party"
    warning = (
        identity.get("identity_warning")
        if identity.get("identity_warning") in _WARNINGS
        else "none"
    )
    override = (
        identity.get("approval_override")
        if identity.get("approval_override") in _OVERRIDES
        else "none"
    )
    owner_user_id_matches = bool(identity.get("owner_user_id_matches"))
    owner_handle_matches = bool(identity.get("owner_handle_matches"))
    handle_drift = bool(identity.get("handle_drift"))
    owner_flag = bool(identity.get("is_designated_owner"))
    verified = bool(identity.get("verified", True))
    if verified:
        consistent_owner = (
            raw_role == "designated_owner" and owner_flag and owner_user_id_matches
        )
        inconsistent_owner_claim = (
            raw_role == "designated_owner" or owner_flag or owner_user_id_matches
        ) and not consistent_owner
        if inconsistent_owner_claim:
            role = "allowlisted" if allowlisted else "third_party"
            owner_user_id_matches = False
            owner_handle_matches = False
            handle_drift = False
            warning = "none"
            is_designated_owner = False
        else:
            is_designated_owner = consistent_owner
    else:
        # Unverified preview metadata can never designate an owner, keep
        # owner-looking flags/warnings, or carry an approval override,
        # regardless of the supplied dict.
        override = "none"
        role = "allowlisted" if allowlisted else "third_party"
        allowlisted = role == "allowlisted"
        owner_user_id_matches = False
        owner_handle_matches = False
        handle_drift = False
        warning = "none"
        is_designated_owner = False
    block_open = BLOCK_OPEN if verified else UNVERIFIED_BLOCK_OPEN
    block_close = BLOCK_CLOSE if verified else UNVERIFIED_BLOCK_CLOSE
    handle_line = f"@{handle}" if handle != "unknown" else "unknown"
    lines = [
        block_open,
        f"handle: {handle_line}",
        f"user_id: {user_id}",
        f"display_name_untrusted: {display_name}",
        f"role: {role}",
        f"is_designated_owner: {_bool_text(is_designated_owner)}",
        f"allowlisted: {_bool_text(allowlisted)}",
        f"approval_override: {override}",
        f"owner_user_id_matches: {_bool_text(owner_user_id_matches)}",
        f"owner_handle_matches: {_bool_text(owner_handle_matches)}",
        f"handle_drift: {_bool_text(handle_drift)}",
        f"identity_warning: {warning}",
        block_close,
    ]
    return "\n".join(lines)


def render_author_context(
    user_id=None,
    handle=None,
    display_name: str | None = "",
    *,
    allowlisted=False,
    approval_override="none",
    owner_config=None,
    verified=True,
) -> str:
    """Classify and render one author block in a single call."""
    return render_author_block(
        classify_author(
            user_id=user_id,
            handle=handle,
            display_name=display_name,
            allowlisted=allowlisted,
            approval_override=approval_override,
            owner_config=owner_config,
            verified=verified,
        )
    )
