"""xbot_state: legacy state path and file-lock helpers.

Runtime action state now lives in the profile-scoped shared store
(``xbot_store``) at ``<state_dir>/xbot.sqlite3``. This module retains only the
legacy state directory/path helpers used by migration and export/backup tooling,
plus the shared file lock used by the temporary moderation JSON state.
"""
from __future__ import annotations

import contextlib
import fcntl
import os
import stat
import threading

MAX_REPLIED_IDS = 5000
_LOCK = threading.RLock()
_FILE_LOCK_DEPTH = threading.local()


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
    """Legacy JSON state path (read only for migration/export tooling)."""
    return os.path.join(state_dir(profile_home), "state.json")


def ensure_state_dir(profile_home=None) -> str:
    """Create the profile-scoped state dir mode 0700 and tighten existing modes."""
    directory = state_dir(profile_home)
    os.makedirs(directory, mode=0o700, exist_ok=True)
    try:
        if stat.S_IMODE(os.stat(directory).st_mode) != 0o700:
            os.chmod(directory, 0o700)
    except OSError:
        pass
    return directory


def legacy_paths(profile_home=None) -> dict:
    directory = state_dir(profile_home)
    return {
        "state.json": os.path.join(directory, "state.json"),
        "approvals.sqlite3": os.path.join(directory, "approvals.sqlite3"),
        "reactions.sqlite3": os.path.join(directory, "reactions.sqlite3"),
    }


@contextlib.contextmanager
def exclusive(profile_home=None):
    """Serialize profile-scoped legacy/moderation JSON file access."""
    directory = ensure_state_dir(profile_home)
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
