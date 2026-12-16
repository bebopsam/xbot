"""xbot_runtime: bounded in-process runtime status snapshot for xbot_doctor.

The snapshot is updated by the adapter running in this process and read
read-only by xbot_doctor. A separate CLI process has no attached adapter, so
the snapshot reports ``attached=False``; no secrets, payloads, handles, or raw
error bodies are ever stored.
"""
from __future__ import annotations

import re
import threading
import time

_REASON_RE = re.compile(r"^[a-z0-9_]{0,64}$")
_MODES = ("poll", "stream", "auto")
_STREAM_STATES = (
    "idle",
    "starting",
    "connecting",
    "connected",
    "closed",
    "error",
    "backoff",
    "disabled",
)
_DEFAULT = {
    "attached": False,
    "mode": None,
    "stream_state": "idle",
    "stream_backoff": 0,
    "fallback_reason": "",
    "cooldown_active": False,
}
_SNAPSHOT = dict(_DEFAULT)
_COOLDOWN_UNTIL = 0.0
_LOCK = threading.Lock()


def _mode(value):
    text = str(value or "").strip().lower()
    return text if text in _MODES else None


def _stream_state(value):
    text = str(value or "").strip().lower()
    return text if text in _STREAM_STATES else "error"


def _reason(value):
    text = str(value or "").strip().lower()
    if not text:
        return ""
    return text if _REASON_RE.match(text) else "invalid_reason"


def update_runtime(
    *,
    attached=True,
    mode=None,
    stream_state="idle",
    stream_backoff=0,
    fallback_reason="",
    cooldown_active=None,
    cooldown_until=0.0,
):
    global _COOLDOWN_UNTIL
    try:
        backoff = int(stream_backoff or 0)
    except (TypeError, ValueError):
        backoff = 0
    backoff = max(0, min(backoff, 3600))
    try:
        until = float(cooldown_until or 0.0)
    except (TypeError, ValueError):
        until = 0.0
    snapshot = {
        "attached": bool(attached),
        "mode": _mode(mode),
        "stream_state": _stream_state(stream_state),
        "stream_backoff": backoff,
        "fallback_reason": _reason(fallback_reason),
        "cooldown_active": (
            bool(cooldown_active)
            if cooldown_active is not None
            else bool(until and time.monotonic() < until)
        ),
    }
    with _LOCK:
        _SNAPSHOT.clear()
        _SNAPSHOT.update(snapshot)
        _COOLDOWN_UNTIL = until if cooldown_active is None else 0.0


def snapshot() -> dict:
    with _LOCK:
        data = dict(_SNAPSHOT)
        if _COOLDOWN_UNTIL:
            data["cooldown_active"] = bool(time.monotonic() < _COOLDOWN_UNTIL)
        return data


def reset_runtime() -> None:
    global _COOLDOWN_UNTIL
    with _LOCK:
        _SNAPSHOT.clear()
        _SNAPSHOT.update(_DEFAULT)
        _COOLDOWN_UNTIL = 0.0
