"""xbot_admission: consumer-side admission seam for the durable ingress queue.

Issue #29 defines the consumer hook that runs immediately after an ingress
claim and before hydration, media download, model work, approvals, or any
public dispatch. Issue #27 supplies the real policy evaluator (quiet hours,
flood control, operator policy). This module provides a conservative default
seam plus the existing cheap deterministic gates so callers fail closed when
the evaluator is absent.

``evaluate`` returns a plain dict with:
  - ``allowed`` (bool)
  - ``action``: ``proceed`` or ``skip``
  - ``reason_code``: bounded machine-readable reason
"""

from __future__ import annotations

ACTIONABLE_TYPES = ("post.mention.create", "post.reply.create")


def _event_fields(event):
    if not isinstance(event, dict):
        return "", "", ""
    nested = event.get("data")
    data = nested if isinstance(nested, dict) else event
    if isinstance(data.get("payload"), dict):
        event_type = str(data.get("event_type") or "")
        payload = data["payload"]
        tweet_id = str(payload.get("id") or "")
        author_id = str(payload.get("author_id") or "")
        return event_type, tweet_id, author_id
    # Already-normalized event shape.
    return (
        str(event.get("event_type") or ""),
        str(event.get("tweet_id") or ""),
        str(event.get("author_id") or ""),
    )


def _allowed(reason_code="allowed"):
    return {"allowed": True, "action": "proceed", "reason_code": reason_code}


def _deny(reason_code):
    return {"allowed": False, "action": "skip", "reason_code": reason_code}


def evaluate(*, event=None, cfg=None, profile_home=None, now=None, **kwargs):
    """Default fail-closed admission seam (replaced/extended by issue #27).

    Cheap deterministic checks only: malformed/non-actionable event envelopes,
    an empty allowlist (hard stop), and dry-run (terminal skip). Never performs
    I/O, model calls, media downloads, or approvals.
    """
    del profile_home, now, kwargs
    event_type, tweet_id, _author_id = _event_fields(event)
    if event_type and event_type not in ACTIONABLE_TYPES:
        return _deny("unsupported_event_type")
    if not event_type or not tweet_id:
        return _deny("malformed_event")
    if not tweet_id.isdigit() or len(tweet_id) > 20:
        return _deny("malformed_tweet_id")
    if isinstance(cfg, dict):
        allowlist = cfg.get("allowlist")
        if allowlist is not None and not allowlist:
            return _deny("allowlist_empty")
        if cfg.get("dry_run"):
            return _deny("dry_run")
    return _allowed()
