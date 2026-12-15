"""Reply-length enforcement for public X replies.

X caps a reply at 280 characters. The prompt budget (``xbot_worker.REPLY_LENGTH_RULE``)
asks the model to stay inside it; this module is the deterministic backstop for the
turn that ignored the budget.

Two layers:

* :func:`trim_to_budget` — cuts an overlong reply at the last complete sentence so
  the public reply never ends mid-word or with a dangling ellipsis.
* :func:`transform_llm_output` — the Hermes ``transform_llm_output`` hook callback.
  It only touches X turns (``platform == "x"``) and only replaces the text when it
  is actually over budget, so unrelated surfaces are untouched.

Trimmed text is always a prefix of the original: the hook never invents content.
"""
from __future__ import annotations

import logging
import re

log = logging.getLogger("plugins.platforms.xbot")

MAX_LEN = 280
COMFORT_LEN = 240
PLATFORM_KEY = "x"

# A sentence ends with . ! ? or an ellipsis, optionally followed by a closing quote.
_SENTENCE_END_RE = re.compile(r"[.!?…][\"'’”\)\]]*")
_WHITESPACE_RE = re.compile(r"[ \t]+")
_TRAILING_PUNCT_RE = re.compile(r"[\s,;:\-—–…]+$")


def reply_length_rule(max_len: int = MAX_LEN, comfort_len: int = COMFORT_LEN) -> str:
    """The prompt rule that states the exact character budget."""
    return (
        f"X reply length rule: you have a hard budget of exactly {max_len} characters total — "
        "count every letter, space, punctuation mark, emoji, and @handle. "
        f"Aim for 200-{comfort_len} characters, count your exact final text before sending, "
        "and finish the final sentence cleanly with punctuation. The reply is threaded "
        "automatically, so an @handle is not needed. Never exceed the budget; overlong drafts "
        "are cut and lose their ending."
    )


def _last_sentence_end(text: str, limit: int) -> int:
    """Index just past the last complete sentence that ends at or before ``limit``."""
    best = -1
    for match in _SENTENCE_END_RE.finditer(text, 0, limit):
        best = match.end()
    return best


def trim_to_budget(text: str, max_len: int = MAX_LEN) -> str:
    """Return ``text`` trimmed to ``max_len`` at a complete sentence where possible.

    Preference order: the last complete sentence inside the budget, then the last
    word boundary, then a hard cut. A trimmed reply never ends with an ellipsis
    unless the original text did.
    """
    if not text:
        return text
    if len(text) <= max_len:
        return text

    window = text[:max_len]
    sentence_end = _last_sentence_end(window, max_len)
    min_sentence = min(max_len, max(20, max_len // 2))
    if sentence_end >= min_sentence:
        return text[:sentence_end].rstrip()

    # No complete sentence in range: fall back to the last word boundary so the
    # public reply does not end mid-word.
    cut = window
    if " " in cut:
        cut = cut.rsplit(" ", 1)[0]
    cut = _TRAILING_PUNCT_RE.sub("", cut)
    if not cut:
        cut = window.rstrip()
    if cut and cut[-1] not in ".!?…":
        cut = cut.rstrip()
        if len(cut) >= max_len:
            cut = cut[: max_len - 1].rstrip()
        cut = cut.rstrip() + "."
    return cut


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
        if len(response_text) <= MAX_LEN:
            return None
        trimmed = trim_to_budget(response_text, MAX_LEN)
        if not trimmed or trimmed == response_text:
            return None
        log.info(
            "xbot reply budget: trimmed %d chars to %d at a sentence boundary",
            len(response_text),
            len(trimmed),
        )
        return trimmed
    except Exception as exc:  # noqa: BLE001 - never withhold a reply on a hook error
        log.warning("xbot reply budget hook failed: %s", exc)
        return None
