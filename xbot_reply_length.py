"""Reply-length, signature, and abstain enforcement for public X replies.

X caps a reply at 280 **weighted** characters, not Python code points. This module
approximates X's weighted counter deterministically (stdlib only):

* URLs charging 23 characters (X's t.co link budget): http/https/www tokens
  (including malformed URL-like tokens so they are never undercounted), and
  conservative bare domains X auto-linkifies (shared TLD list; see
  ``has_url``/``strip_urls``).
* CJK, Hangul, Japanese/Korean, fullwidth forms, and emoji clusters weigh 2.
* Combining marks weigh 0 and stay attached to their base character; ZWJ
  sequences, regional-indicator flags, keycaps, and skin-tone modifiers are kept
  together as one emoji cluster weighing 2.
* Everything else weighs 1.

This is an approximation of X's own weighted ranges (not a byte-for-byte copy of
twitter-text), intentionally conservative for trimming: it never splits a
combining sequence, ZWJ cluster, or URL span and never counts less than the
common cases.

Three layers use it:

* :func:`trim_to_budget` — cuts an overlong reply at the last complete sentence so
  the public reply never ends mid-word or with a dangling ellipsis.
* :func:`transform_llm_output` — the Hermes ``transform_llm_output`` hook callback.
  It only touches X turns (``platform == "x"``) and only replaces the text when it
  is actually over budget, so unrelated surfaces are untouched.
* :func:`compose_signed_reply` — reserves and appends the optional operator reply
  signature after body sanitization so URL/@handle stripping and trimming cannot
  alter or drop it.

Trimmed text is always a prefix of the original: the hook never invents content.
The optional exact sentinel ``NO_REPLY`` (see :func:`is_abstain`) is recognized by
callers before length trimming or posting.
"""
from __future__ import annotations

import logging
import os
import re
import unicodedata

log = logging.getLogger("plugins.platforms.xbot")

MAX_LEN = 280
COMFORT_LEN = 240
PLATFORM_KEY = "x"
ABSTAIN_SENTINEL = "NO_REPLY"
SIGNATURE_ENV = "XBOT_REPLY_SIGNATURE"
MAX_SIGNATURE_LEN = 60
MAX_SIGNATURE_RAW_LEN = 120
MAX_REPLY_RAW_CHARS = 1000
URL_WEIGHT = 23

# A sentence ends with . ! ? or an ellipsis, optionally followed by a closing quote.
_SENTENCE_END_RE = re.compile(r"[.!?…][\"'’”\)\]]*")
_WHITESPACE_RE = re.compile(r"[ \t]+")

# Scheme/www tokens include malformed URL-like forms (for example ``https://`` or
# ``www.`` with no host) so weighted counting stays conservative.
_URL_SCHEME_RE = re.compile(
    r"(?i)(?<![A-Za-z0-9])(?:https?:/+|www\.)[^\s<>\"']*"
)
# Bare domains auto-linkified by X: accept any 2-24 letter TLD (conservative for
# unlisted/new TLDs) while excluding common code/document/file suffixes so dotted
# identifiers such as Node.js/README.md/file.txt stay ordinary text. Optional
# path/query/fragment covers X linkification; spans are shared by weight/strip.
_NON_URL_FILE_TLDS = (
    "js|md|txt|json|py|rs|go|ts|tsx|jsx|css|html?|xml|ya?ml|toml|cfg|conf|ini|"
    "log|zip|tar|gz|tgz|png|jpe?g|gif|svg|pdf|docx?|xlsx?|pptx?|csv|sql|sh|bash|"
    "zsh|lock|env|bak|tmp|dat|db|sqlite|class|java|cpp|hpp|c|h|o|so|dll|exe|bin|wasm"
)
_BARE_DOMAIN_RE = re.compile(
    r"(?<![A-Za-z0-9@._-])"
    r"(?:[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?\.)+"
    rf"(?!(?:{_NON_URL_FILE_TLDS})(?![A-Za-z0-9-]))"
    r"[A-Za-z]{2,24}"
    r"(?![A-Za-z0-9-])"
    r"(?:[/?#][^\s<>\"']*)?",
    re.IGNORECASE,
)
_HANDLE_RE = re.compile(r"(?<![A-Za-z0-9_])@[A-Za-z0-9_]{1,15}")
_URL_TRAILING = ".,!?;:)]}'\""

_ZWJ = "\u200d"
_VARIATION_SELECTORS = frozenset({"\ufe0e", "\ufe0f"})
_BIDI_CONTROLS = frozenset(
    "\u061c\u200e\u200f\u202a\u202b\u202c\u202d\u202e"
    "\u2066\u2067\u2068\u2069"
)
_EMOJI_RANGES = (
    (0x1F000, 0x1FAFF),
    (0x1F1E6, 0x1F1FF),
    (0x2600, 0x27BF),
    (0x2B00, 0x2BFF),
    (0x2300, 0x23FF),
    (0x25FD, 0x25FE),
    (0x3030, 0x3030),
    (0x303D, 0x303D),
    (0x3297, 0x3297),
    (0x3299, 0x3299),
)

_SIGNATURE_SECRET_RE = re.compile(
    r"(?i)(?:bearer|basic|digest)\s+\S+"
    r"|(?:api[_-]?key|access[_-]?token|refresh[_-]?token|client[_-]?secret|"
    r"authorization|password|passwd|secret|token)\s*[:=]\s*\S+"
)
_SIGNATURE_KEYLIKE_RE = re.compile(
    r"(?<![A-Za-z0-9])"
    r"(?:(?:xai|sk|ghp|gho|ghs|github_pat|hf|glpat|npm|xox[baprs])[-_][A-Za-z0-9._-]{8,}"
    r"|AKIA[0-9A-Z]{16}"
    r"|AIza[0-9A-Za-z_-]{20,}"
    r"|eyJ[A-Za-z0-9._-]{8,}"
    r"|-----BEGIN)"
    r"(?![A-Za-z0-9])"
)
_SIGNATURE_LONG_TOKEN_RE = re.compile(r"[A-Za-z0-9_\-]{40,}")


def reply_length_rule(max_len: int = MAX_LEN, comfort_len: int = COMFORT_LEN) -> str:
    """The prompt rule that states the exact weighted character budget."""
    return (
        f"X reply length rule: you have a hard budget of exactly {max_len} characters total — "
        "count every letter, space, punctuation mark, emoji, and @handle "
        "(X weighted counting: links count as 23, CJK/Korean/Japanese and emoji count as 2, "
        "other characters as 1). "
        f"Aim for 200-{comfort_len} characters, count your exact final text before sending, "
        "and finish the final sentence cleanly with punctuation. The reply is threaded "
        "automatically, so an @handle is not needed. Never exceed the budget; overlong drafts "
        "are cut and lose their ending. If you have nothing useful to add, reply with exactly "
        f"{ABSTAIN_SENTINEL} and nothing else to withhold the reply."
    )


def _is_regional_indicator(char: str) -> bool:
    return 0x1F1E6 <= ord(char) <= 0x1F1FF


def _is_extender(char: str) -> bool:
    cp = ord(char)
    if char in _VARIATION_SELECTORS:
        return True
    if 0x1F3FB <= cp <= 0x1F3FF:  # skin-tone modifiers
        return True
    if 0xE0020 <= cp <= 0xE007F:  # tag characters used by subdivision flags
        return True
    try:
        category = unicodedata.category(char)
    except Exception:
        category = ""
    return category in ("Mn", "Me")


def _is_emoji_codepoint(cp: int) -> bool:
    for start, end in _EMOJI_RANGES:
        if start <= cp <= end:
            return True
    return False


def _is_wide_codepoint(char: str) -> bool:
    try:
        return unicodedata.east_asian_width(char) in ("W", "F")
    except Exception:
        return False


def _cluster_weight(cluster: str) -> int:
    base_chars = [
        char
        for char in cluster
        if char != _ZWJ and not _is_extender(char)
    ]
    if not base_chars:
        return 0 if any(_is_extender(char) for char in cluster) else 1
    if _ZWJ in cluster or "\u20e3" in cluster:
        return 2
    for char in base_chars:
        if _is_emoji_codepoint(ord(char)) or _is_wide_codepoint(char):
            return 2
    return 1


def _next_cluster_end(text: str, start: int) -> int:
    n = len(text)
    index = start + 1
    if _is_regional_indicator(text[start]) and index < n and _is_regional_indicator(text[index]):
        index += 1
    while index < n:
        char = text[index]
        if char == _ZWJ:
            index += 1
            if index < n:
                index += 1
            continue
        if _is_extender(char):
            index += 1
            continue
        break
    return index


def _url_spans(text: str) -> list[tuple[int, int]]:
    """Shared URL/bare-domain spans; trailing punctuation stays outside."""
    spans: list[tuple[int, int]] = []
    for match in _URL_SCHEME_RE.finditer(text):
        start, end = match.span()
        lowered = text[start:end].lower()
        if lowered.startswith("https://"):
            prefix_len = 8
        elif lowered.startswith("http://"):
            prefix_len = 7
        elif lowered.startswith("www."):
            prefix_len = 4
        else:
            prefix_len = min(end - start, 1)
        while end > start + prefix_len and text[end - 1] in _URL_TRAILING:
            end -= 1
        if end > start:
            spans.append((start, end))
    for match in _BARE_DOMAIN_RE.finditer(text):
        start, end = match.span()
        if any(start < other_end and end > other_start for other_start, other_end in spans):
            continue
        tail = text[start:end]
        path_match = re.search(r"[/?#]", tail)
        domain_end = start + (path_match.start() if path_match else len(tail))
        while end > domain_end and text[end - 1] in _URL_TRAILING:
            end -= 1
        if end > start:
            spans.append((start, end))
    spans.sort()
    return spans


def has_url(text) -> bool:
    """True when ``text`` contains a scheme/www token or conservative bare domain."""
    if not isinstance(text, str) or not text:
        return False
    return bool(_url_spans(text))


def strip_urls(text) -> str:
    """Remove scheme/www tokens and conservative bare domains from ``text``."""
    if not isinstance(text, str) or not text:
        return "" if text is None else str(text)
    spans = _url_spans(text)
    if not spans:
        return text
    out = []
    cursor = 0
    for start, end in spans:
        if start < cursor:
            continue
        out.append(text[cursor:start])
        cursor = end
    out.append(text[cursor:])
    return "".join(out)


def _unit_list(text: str):
    """Return ``(start, end, weight, is_url)`` units; URLs stay atomic."""
    units = []
    index = 0
    n = len(text)
    for url_start, url_end in _url_spans(text):
        if url_start < index:
            continue
        while index < url_start:
            end = _next_cluster_end(text, index)
            units.append((index, end, _cluster_weight(text[index:end]), False))
            index = end
        units.append((url_start, url_end, URL_WEIGHT, True))
        index = url_end
    while index < n:
        end = _next_cluster_end(text, index)
        units.append((index, end, _cluster_weight(text[index:end]), False))
        index = end
    return units


def _iter_weighted_units(text: str):
    """Yield ``(start, end, weight)`` for URL and grapheme-cluster units."""
    for start, end, weight, _is_url in _unit_list(text):
        yield start, end, weight


def weighted_length(text: str) -> int:
    """Return the approximate X weighted character length of ``text``."""
    if not isinstance(text, str) or not text:
        return 0
    return sum(weight for _start, _end, weight, _is_url in _unit_list(text))


def weighted_prefix(text: str, max_len: int) -> str:
    """Return the longest whole-unit prefix of ``text`` within ``max_len`` weight."""
    if not isinstance(text, str) or not text or max_len <= 0:
        return ""
    if weighted_length(text) <= max_len:
        return text
    end = 0
    used = 0
    for start, unit_end, weight, _is_url in _unit_list(text):
        if used + weight > max_len:
            break
        end = unit_end
        used += weight
    return text[:end]


def unit_boundaries(text: str) -> set[int]:
    boundaries = {0}
    if isinstance(text, str) and text:
        for _start, end, _weight, _is_url in _unit_list(text):
            boundaries.add(end)
    return boundaries


def strip_trailing_chars(text: str, chars: str) -> str:
    """Strip trailing single-character units without touching a URL/cluster."""
    if not text:
        return text
    units = _unit_list(text)
    end = len(text)
    while units:
        start, unit_end, weight, is_url = units[-1]
        if unit_end != end:
            break
        if is_url or weight != 1 or unit_end - start != 1 or text[start] not in chars:
            break
        end = start
        units.pop()
    return text[:end]


def sentence_end_before(text: str, limit: int | None = None) -> int:
    """Last sentence-ending index at a unit boundary outside any URL span."""
    if not isinstance(text, str) or not text:
        return -1
    limit = len(text) if limit is None else min(len(text), max(0, limit))
    boundaries = unit_boundaries(text)
    url_spans = _url_spans(text)

    def _inside_url(start: int, end: int) -> bool:
        return any(start < span_end and end > span_start for span_start, span_end in url_spans)

    best = -1
    for match in _SENTENCE_END_RE.finditer(text, 0, limit):
        if match.end() not in boundaries:
            continue
        if _inside_url(match.start(), match.end()):
            continue
        best = match.end()
    return best


def trim_to_budget(text: str, max_len: int = MAX_LEN) -> str:
    """Return ``text`` trimmed to weighted ``max_len`` at a complete sentence where possible.

    Preference order: the last complete sentence inside the budget, then the last
    word boundary, then a hard cut. A trimmed reply never ends with an ellipsis
    unless the original text did. Cutting never splits a combining sequence, ZWJ
    emoji cluster, or URL span.
    """
    if not text:
        return text
    if weighted_length(text) <= max_len:
        return text

    window = weighted_prefix(text, max_len)
    if not window:
        return ""
    sentence_end = sentence_end_before(text, len(window))
    min_sentence = min(max_len, max(20, max_len // 2))
    if sentence_end > 0 and weighted_length(text[:sentence_end]) >= min_sentence:
        return text[:sentence_end].rstrip()

    # No complete sentence in range: fall back to the last word boundary so the
    # public reply does not end mid-word.
    cut = window
    if " " in cut:
        cut = cut.rsplit(" ", 1)[0]
    cut = strip_trailing_chars(cut, " \t,;:-—–…")
    if not cut:
        cut = strip_trailing_chars(window, " \t")
    if cut and cut[-1] not in ".!?…":
        cut = strip_trailing_chars(cut, " \t")
        if weighted_length(cut) >= max_len:
            cut = strip_trailing_chars(weighted_prefix(cut, max(0, max_len - 1)), " \t")
        cut = cut + "."
    return cut


def is_abstain(text) -> bool:
    """True only for the exact full-output abstain sentinel (after stripping)."""
    return isinstance(text, str) and text.strip() == ABSTAIN_SENTINEL


def validate_reply_signature(raw) -> str:
    """Validate ``XBOT_REPLY_SIGNATURE`` fail-safe; return ``""`` when invalid/disabled.

    Trust boundary: the signature is operator-owned, single-line, <=60 weighted
    chars and <=120 raw chars, contains no URLs/bare domains or @handles (so it
    cannot bypass body mention/URL sanitization), no CR/LF/control/bidi chars,
    and no obvious secret-like token/key patterns.
    """
    if raw is None:
        return ""
    if not isinstance(raw, str):
        raw = str(raw)
    if len(raw) > MAX_SIGNATURE_RAW_LEN:
        return ""
    signature = raw.strip()
    if not signature:
        return ""
    if is_abstain(signature):
        return ""
    for char in signature:
        if char in ("\r", "\n"):
            return ""
        if char in _BIDI_CONTROLS:
            return ""
        try:
            category = unicodedata.category(char)
        except Exception:
            category = ""
        if category in ("Cc", "Cs", "Zl", "Zp"):
            return ""
        if category == "Cf" and char != _ZWJ:
            return ""
    if weighted_length(signature) > MAX_SIGNATURE_LEN:
        return ""
    if has_url(signature) or _HANDLE_RE.search(signature):
        return ""
    if (
        _SIGNATURE_SECRET_RE.search(signature)
        or _SIGNATURE_KEYLIKE_RE.search(signature)
        or _SIGNATURE_LONG_TOKEN_RE.search(signature)
    ):
        return ""
    return signature


def reply_signature(env=None) -> str:
    """Read and validate ``XBOT_REPLY_SIGNATURE`` at call time (process env)."""
    source = os.environ if env is None else env
    return validate_reply_signature(source.get(SIGNATURE_ENV, ""))


def resolve_signature(cfg=None) -> str:
    """Use a validated cfg signature when present, else read the env at call time."""
    if isinstance(cfg, dict) and "reply_signature" in cfg:
        return validate_reply_signature(cfg.get("reply_signature"))
    return reply_signature()


def split_signature_suffix(text: str, signature: str) -> tuple[str, bool]:
    """Split an already-appended signature suffix so it is never duplicated/edited."""
    if not text or not signature:
        return text, False
    stripped = text.rstrip()
    if stripped.endswith(signature):
        return stripped[: -len(signature)].rstrip(), True
    return text, False


def compose_signed_reply(
    body: str,
    signature: str = "",
    max_len: int = MAX_LEN,
    trim_fn=None,
) -> str:
    """Trim ``body`` to leave room for ``signature`` and append it exactly once."""
    body = str(body or "").rstrip()
    signature = validate_reply_signature(signature)
    trim = trim_fn or trim_to_budget
    if not signature:
        return trim(body, max_len) if weighted_length(body) > max_len else body
    core, _had_signature = split_signature_suffix(body, signature)
    if not core:
        return trim(signature, max_len)
    separator = " "
    budget = max_len - weighted_length(signature) - weighted_length(separator)
    if budget < 0:
        return trim(signature, max_len)
    if weighted_length(core) > budget:
        core = trim(core, budget)
    core = core.rstrip()
    if not core:
        return trim(signature, max_len)
    return f"{core}{separator}{signature}"


def transform_llm_output(
    response_text: str,
    session_id: str = "",
    model: str = "",
    platform: str = "",
    **kwargs,
) -> str | None:
    """Hermes ``transform_llm_output`` hook: enforce the X reply budget.

    Returns the trimmed text when the reply is over budget on an X turn, otherwise
    ``None`` (leave the text unchanged). Never raises: a failing hook must not
    withhold the reply.
    """
    try:
        if (platform or "").strip().lower() != PLATFORM_KEY:
            return None
        if not isinstance(response_text, str) or not response_text:
            return None
        if is_abstain(response_text):
            return None
        if weighted_length(response_text) <= MAX_LEN:
            return None
        trimmed = trim_to_budget(response_text, MAX_LEN)
        if not trimmed or trimmed == response_text:
            return None
        log.info(
            "xbot reply budget: trimmed %d weighted chars to %d at a sentence boundary",
            weighted_length(response_text),
            weighted_length(trimmed),
        )
        return trimmed
    except Exception as exc:  # noqa: BLE001 - never withhold a reply on a hook error
        log.warning("xbot reply budget hook failed: %s", exc)
        return None
