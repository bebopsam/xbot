"""xbot_state: small JSON state store for dedupe, since_id and daily counters.

State lives outside the plugin directory (default ~/.hermes/xbot/state.json) so
it survives plugin upgrades and is easy to inspect or reset.
"""
from __future__ import annotations

import json
import os
import tempfile
import threading
import time

MAX_REPLIED_IDS = 5000
_LOCK = threading.RLock()


def lock():
    """Cross-thread lock protecting load/mutate/save transactions."""
    return _LOCK


def state_dir() -> str:
    configured = os.environ.get("XBOT_STATE_DIR", "").strip()
    if configured:
        return os.path.expanduser(configured)
    try:
        import xbot_settings

        return xbot_settings.resolve_state_dir()
    except Exception:
        return os.path.join(os.path.expanduser("~"), ".hermes", "xbot")


def state_path() -> str:
    return os.path.join(state_dir(), "state.json")


def _blank() -> dict:
    return {
        "since_id": None,
        "replied_ids": [],
        "seen_event_uuids": [],
        "claims": {},
        "per_user_day": {},
        "day": None,
        "counts": {},
        "originals": {"last_post_at": 0, "day": None, "day_count": 0, "recent": []},
    }


def load() -> dict:
    with _LOCK:
        data = None
        try:
            with open(state_path(), "r", encoding="utf-8") as fh:
                data = json.load(fh)
        except (FileNotFoundError, ValueError, OSError):
            data = None
        if not isinstance(data, dict):
            data = _blank()
        for key, val in _blank().items():
            data.setdefault(key, val)

        today = time.strftime("%Y-%m-%d", time.gmtime())
        if data.get("day") != today:
            data["day"] = today
            data["per_user_day"] = {}
            data["counts"] = {}
        return data


def save(data: dict) -> None:
    with _LOCK:
        os.makedirs(state_dir(), exist_ok=True)
        replied = data.get("replied_ids") or []
        data["replied_ids"] = replied[-MAX_REPLIED_IDS:]
        claims = data.get("claims")
        if isinstance(claims, dict) and len(claims) > MAX_REPLIED_IDS:
            keep = list(claims.items())[-MAX_REPLIED_IDS:]
            data["claims"] = dict(keep)
        fd, tmp = tempfile.mkstemp(dir=state_dir(), suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=2, sort_keys=True)
            os.replace(tmp, state_path())
        finally:
            if os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass


def update(mutate):
    """Atomically load, mutate, and save state under the cross-thread lock.

    ``mutate(data)`` returns the caller's result. If it raises, no save occurs.
    """
    with _LOCK:
        data = load()
        result = mutate(data)
        save(data)
        return result
