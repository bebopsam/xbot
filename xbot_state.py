"""xbot_state: legacy state path helpers.

Runtime state now lives in the profile-scoped shared store (``xbot_store``)
at ``<state_dir>/xbot.sqlite3``. This module retains only the legacy state
directory/path helpers used by migration and export/backup tooling.
"""
from __future__ import annotations

import os

import xbot_settings

MAX_REPLIED_IDS = 5000


def state_dir(profile_home=None) -> str:
    configured = os.environ.get("XBOT_STATE_DIR", "").strip()
    if configured:
        return os.path.expanduser(configured)
    try:
        return xbot_settings.resolve_state_dir(profile_home)
    except Exception:
        return os.path.join(os.path.expanduser("~"), ".hermes", "xbot")


def state_path(profile_home=None) -> str:
    """Legacy JSON state path (read only for migration/export tooling)."""
    return os.path.join(state_dir(profile_home), "state.json")


def legacy_paths(profile_home=None) -> dict:
    directory = state_dir(profile_home)
    return {
        "state.json": os.path.join(directory, "state.json"),
        "approvals.sqlite3": os.path.join(directory, "approvals.sqlite3"),
        "reactions.sqlite3": os.path.join(directory, "reactions.sqlite3"),
    }
