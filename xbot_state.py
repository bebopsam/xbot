"""xbot_state: small JSON state store for dedupe, since_id and daily counters.

State lives outside the plugin directory (default ~/.hermes/xbot/state.json) so
it survives plugin upgrades and is easy to inspect or reset.
"""
from __future__ import annotations

import contextlib
import fcntl
import json
import os
import tempfile
import threading
import time

MAX_REPLIED_IDS = 5000
_LOCK = threading.RLock()
_FILE_LOCK_DEPTH = threading.local()


def lock():
    """Cross-thread lock protecting load/mutate/save transactions."""
    return _LOCK


def state_dir(profile_home=None) -> str:
    configured = os.environ.get("XBOT_STATE_DIR", "").strip()
    if configured:
        return os.path.expanduser(configured)
    try:
        import xbot_settings

        return xbot_settings.resolve_state_dir(profile_home)
    except Exception:
        return os.path.join(os.path.expanduser("~"), ".hermes", "xbot")


def state_path(profile_home=None) -> str:
    return os.path.join(state_dir(profile_home), "state.json")


@contextlib.contextmanager
def exclusive(profile_home=None):
    """Serialize load/mutate/save across threads and processes for one state dir."""
    directory = state_dir(profile_home)
    os.makedirs(directory, exist_ok=True)
    lock_path = os.path.join(directory, ".state.lock")
    with _LOCK:
        depths = getattr(_FILE_LOCK_DEPTH, "depths", None)
        if depths is None:
            depths = {}
            _FILE_LOCK_DEPTH.depths = depths
        depth = int(depths.get(lock_path, 0))
        fd = None
        if depth == 0:
            fd = os.open(lock_path, os.O_CREAT | os.O_RDWR, 0o600)
            fcntl.flock(fd, fcntl.LOCK_EX)
        depths[lock_path] = depth + 1
        try:
            yield directory
        finally:
            remaining = int(depths.get(lock_path, 1)) - 1
            if remaining <= 0:
                depths.pop(lock_path, None)
                if fd is not None:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_UN)
                    finally:
                        os.close(fd)
            else:
                depths[lock_path] = remaining


def is_replied(state, tweet_id) -> bool:
    """True when tweet_id has a recorded reply, including operator direct replies."""
    tid = str(tweet_id or "")
    if not tid or not isinstance(state, dict):
        return False
    if tid in (state.get("replied_ids") or []):
        return True
    direct = state.get("direct_replies")
    return isinstance(direct, dict) and tid in direct


def is_claimed(state, tweet_id) -> bool:
    """True when tweet_id currently has an entry in the shared claims map."""
    tid = str(tweet_id or "")
    if not tid or not isinstance(state, dict):
        return False
    claims = state.get("claims")
    return isinstance(claims, dict) and tid in claims


def is_taken(state, tweet_id) -> bool:
    """True when tweet_id was replied or claimed through any reply path."""
    return is_replied(state, tweet_id) or is_claimed(state, tweet_id)


def record_abstain(state, tweet_id) -> None:
    """Mark a mention terminal after an abstention without consuming reply caps.

    The id is recorded in ``replied_ids`` (the shared terminal-dedupe list) so the
    same mention is not evaluated or charged again; daily/per-user counters are
    untouched because no public reply was posted.
    """
    tid = str(tweet_id or "")
    if not tid or not isinstance(state, dict):
        return
    replied = state.setdefault("replied_ids", [])
    if tid not in replied:
        replied.append(tid)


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
        "original_provenance": {},
    }


def load(profile_home=None) -> dict:
    with _LOCK:
        data = None
        try:
            with open(state_path(profile_home), "r", encoding="utf-8") as fh:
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


def save(data: dict, profile_home=None) -> None:
    with _LOCK:
        directory = state_dir(profile_home)
        os.makedirs(directory, exist_ok=True)
        replied = data.get("replied_ids") or []
        data["replied_ids"] = replied[-MAX_REPLIED_IDS:]
        claims = data.get("claims")
        if isinstance(claims, dict) and len(claims) > MAX_REPLIED_IDS:
            keep = list(claims.items())[-MAX_REPLIED_IDS:]
            data["claims"] = dict(keep)
        fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(data, fh, indent=2, sort_keys=True)
            os.replace(tmp, state_path(profile_home))
        finally:
            if os.path.exists(tmp):
                try:
                    os.remove(tmp)
                except OSError:
                    pass


def update(mutate, profile_home=None):
    """Atomically load, mutate, and save state across threads and processes.

    ``mutate(data)`` returns the caller's result. If it raises, no save occurs.
    """
    with exclusive(profile_home):
        data = load(profile_home=profile_home)
        result = mutate(data)
        save(data, profile_home=profile_home)
        return result
