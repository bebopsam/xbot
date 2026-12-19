"""Parse explicit xbot reply-outcome tags from model output.

Model replies may carry ``[[x_success]]`` or ``[[x_failure]]`` markers so the
worker can gate public dispatch on a structured outcome. This module is a pure
standard-library parser: it classifies the outcome and returns the remaining
text with every recognized tag removed. Unknown tags are left untouched and
have no effect on the outcome.
"""

from __future__ import annotations

from dataclasses import dataclass
import re

# Tags are case-insensitive and tolerate whitespace inside the double brackets
# (for example ``[[ x_failure ]]``). Whitespace between tags and text is kept
# verbatim so only the marker itself is removed. Classification branches on
# which alternative matched, not on the matched spelling: re.IGNORECASE lets
# literals match Unicode simple-case equivalents (for example dotless i), so
# lowercasing the matched token could otherwise turn a failure marker into a
# success.
_TAG_RE = re.compile(
    r"\[\s*\[\s*x_(?:(?P<success>success)|(?P<failure>failure))\s*\]\s*\]",
    re.IGNORECASE,
)

_OUTCOME_SUCCESS = "success"
_OUTCOME_FAILURE = "failure"
_OUTCOME_UNCLASSIFIED = "unclassified"


@dataclass(frozen=True)
class ReplyOutcome:
    outcome: str
    text: str


def read_reply_outcome(text: str) -> ReplyOutcome:
    """Return the reply outcome and tag-stripped text for ``text``.

    The outcome is ``failure`` if any failure tag appears (sticky regardless
    of order), otherwise ``success`` if any success tag appears, otherwise
    ``unclassified``. Every recognized tag is removed from the returned text,
    which is then trimmed at its leading and trailing edges.
    """
    if not isinstance(text, str):
        raise TypeError("read_reply_outcome() expects a str")

    saw_success = False
    saw_failure = False
    pieces = []
    last = 0
    for match in _TAG_RE.finditer(text):
        if match.group("failure") is not None:
            saw_failure = True
        else:
            saw_success = True
        pieces.append(text[last:match.start()])
        last = match.end()
    pieces.append(text[last:])
    remaining = "".join(pieces).strip()

    if saw_failure:
        outcome = _OUTCOME_FAILURE
    elif saw_success:
        outcome = _OUTCOME_SUCCESS
    else:
        outcome = _OUTCOME_UNCLASSIFIED
    return ReplyOutcome(outcome=outcome, text=remaining)
