"""xbot_optout: automatic opt-out keyword detection and permanent author suppression.

Configuration is process-environment only: ``XBOT_OPTOUT_KEYWORDS`` is parsed at
call time from ``os.environ`` (or an explicitly injected mapping). It is never
read from ``.env``, Hermes settings, state files, or the ledger. The durable
opt-out ledger lives at ``<state_dir>/optout.sqlite3`` (mode 600) and holds
bounded permanent author suppressions, tweet/conversation events, and audit
rows. All failures fail closed.

This module is a local operator helper only; it is never registered as a tool.
"""
from __future__ import annotations

import argparse
import contextlib
import json
import os
import re
import shutil
import sqlite3
import stat
import sys
import tempfile
import threading
import time
import unicodedata

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_approval
import xbot_settings

ENV_NAME = "XBOT_OPTOUT_KEYWORDS"
XBOT_OPTOUT_KEYWORDS = ENV_NAME
MAX_PHRASES = 100
MAX_PHRASE_CHARS = 128
MAX_ENV_CHARS = 32768
MAX_AUTHOR_RECORDS = 10000
MAX_EVENT_RECORDS = 10000
MAX_AUDIT_ROWS = 1000
SCHEMA_VERSION = 1

_REASON_CONFIG = "opt-out configuration error"
_REASON_LEDGER = "opt-out ledger unavailable"
_REASON_AUTHOR = "author has opted out"
_REASON_TWEET = "tweet has opted out"
_REASON_CONVERSATION = "conversation has opted out"
_REASON_KEYWORD = "opt-out keyword matched"

_WHITESPACE_RE = re.compile(r"\s+")
_WORD_CHAR_RE = re.compile(r"\w")
_CONTROL_CATEGORIES = frozenset({"Cc", "Cf", "Cs", "Zl", "Zp"})


class OptOutLedgerError(Exception):
    """Safe, fixed-code ledger failure; never carries raw paths/SQL/input."""

    def __init__(self, message: str = "opt-out ledger unavailable", code: str = "ledger_error"):
        super().__init__(message)
        self.code = str(code or "ledger_error")


class _SnapshotConnection(sqlite3.Connection):
    """Connection over a private snapshot; removes the snapshot on close."""

    _snapshot_dir = None

    def close(self):
        try:
            return super().close()
        finally:
            path = self._snapshot_dir
            self._snapshot_dir = None
            if path:
                shutil.rmtree(path, ignore_errors=True)


def normalize_text(value) -> str:
    """NFKC, casefold, collapse whitespace runs, and strip."""
    text = "" if value is None else str(value)
    text = unicodedata.normalize("NFKC", text).casefold()
    return _WHITESPACE_RE.sub(" ", text).strip()


def normalize_phrase(value) -> str:
    """Normalize one configured keyword phrase and drop leading hashes."""
    text = normalize_text(value)
    while text.startswith("#"):
        text = text.lstrip("#").strip()
    return text


def _has_forbidden_control(text: str) -> bool:
    for ch in text:
        if ch in "\t\n\r":
            continue
        if unicodedata.category(ch) in _CONTROL_CATEGORIES:
            return True
    return False


def parse_keywords(environ=None) -> dict:
    """Parse ``XBOT_OPTOUT_KEYWORDS`` from process env (or an injected mapping).

    Returns ``{"enabled": bool, "phrases": list[str], "error": str}``. Error
    codes are fixed and contain no raw input.
    """
    source = os.environ if environ is None else environ
    try:
        raw = source.get(ENV_NAME)
    except Exception:
        return {"enabled": False, "phrases": [], "error": "invalid_keywords"}
    if raw is None:
        return {"enabled": False, "phrases": [], "error": ""}
    if not isinstance(raw, str):
        return {"enabled": False, "phrases": [], "error": "invalid_keywords"}
    if len(raw) > MAX_ENV_CHARS:
        return {"enabled": False, "phrases": [], "error": "env_too_large"}
    entries = []
    for part in raw.split(","):
        # Validate the raw entry before strip(): strip() removes Unicode
        # whitespace/control characters (e.g. U+2028, U+000B) that must fail
        # closed instead of silently disappearing at phrase edges.
        if _has_forbidden_control(part):
            return {"enabled": False, "phrases": [], "error": "malformed_keyword"}
        trimmed = part.strip()
        if trimmed:
            entries.append(trimmed)
    if not entries:
        return {"enabled": False, "phrases": [], "error": ""}
    phrases: list[str] = []
    seen: set[str] = set()
    for entry in entries:
        if len(entry) > MAX_PHRASE_CHARS:
            return {"enabled": False, "phrases": [], "error": "malformed_keyword"}
        normalized = normalize_phrase(entry)
        if not normalized:
            return {"enabled": False, "phrases": [], "error": "malformed_keyword"}
        if len(normalized) > MAX_PHRASE_CHARS:
            return {"enabled": False, "phrases": [], "error": "malformed_keyword"}
        if normalized not in seen:
            seen.add(normalized)
            phrases.append(normalized)
            if len(phrases) > MAX_PHRASES:
                return {"enabled": False, "phrases": [], "error": "too_many_phrases"}
    return {"enabled": True, "phrases": phrases, "error": ""}


def config_error(environ=None) -> dict:
    """Return the standard gate result; blocked only when config is malformed."""
    parsed = parse_keywords(environ)
    if parsed["error"]:
        return _result(True, False, "config_error", _REASON_CONFIG, "", parsed["error"])
    return _result(False, False, "", "", "", "")


def _result(blocked, suppressed, code, reason, keyword="", error="") -> dict:
    return {
        "blocked": bool(blocked),
        "suppressed": bool(suppressed),
        "code": code,
        "reason": reason,
        "keyword": keyword,
        "error": error,
    }


def _safe_clip(value, limit: int) -> str:
    try:
        return xbot_approval.clip_untrusted(value, limit)
    except Exception:
        text = "" if value is None else str(value)
        return text[:limit]


def _safe_keyword(value) -> str:
    text = _safe_clip(value, MAX_PHRASE_CHARS)
    return text


def _safe_error_text(value, limit: int = 300) -> str:
    try:
        return xbot_approval.safe_error(value, limit)
    except Exception:
        return ("" if value is None else str(value))[:limit]


def _clean_id(value, limit: int = 128) -> str:
    text = "" if value is None else str(value)
    text = text.strip()
    # IDs are short opaque tokens; strip controls, bound length, redact secrets.
    return _safe_clip(text, limit)


AUTHOR_FIELD_CHARS = 128


def _clean_author_username(value) -> str:
    return _safe_clip(normalize_text(value).lstrip("@"), AUTHOR_FIELD_CHARS)


def _clean_author_key(author_key="", author_username="", author_id="") -> str:
    key = _safe_clip(str(author_key or "").strip(), AUTHOR_FIELD_CHARS)
    if key:
        return key
    uname = _clean_author_username(author_username)
    if uname:
        return uname
    aid = _clean_id(author_id, AUTHOR_FIELD_CHARS)
    if aid:
        return _safe_clip("id:" + aid, AUTHOR_FIELD_CHARS)
    return ""


def _is_word_continuation(ch: str) -> bool:
    if not ch:
        return False
    if _WORD_CHAR_RE.match(ch):
        return True
    try:
        return unicodedata.category(ch).startswith("M")
    except Exception:
        return False


def match_keyword(text, phrases) -> str:
    """Return the first normalized phrase matching normalized text, else ''."""
    normalized = normalize_text(text)
    if not normalized:
        return ""
    for phrase in phrases:
        if not phrase:
            continue
        start = 0
        while True:
            index = normalized.find(phrase, start)
            if index < 0:
                break
            before = normalized[index - 1] if index > 0 else ""
            end = index + len(phrase)
            after = normalized[end] if end < len(normalized) else ""
            # Combining marks continue a word even though Python's \w does not
            # include Unicode mark categories; stop\u0308 must not match stop.
            if not _is_word_continuation(before) and not _is_word_continuation(after):
                return phrase
            start = index + 1
    return ""


class OptOutLedger:
    """SQLite-backed opt-out suppression ledger. Cheap to construct; open per op."""

    def __init__(
        self,
        state_dir=None,
        profile_home=None,
        settings=None,
        db_path=None,
        now=None,
    ):
        self.config = xbot_settings.PluginConfig(
            settings=settings, profile_home=profile_home
        )
        self.state_dir = str(state_dir) if state_dir else self.config.state_dir
        self.db_path = str(db_path) if db_path else os.path.join(
            self.state_dir, "optout.sqlite3"
        )
        self.now_fn = now
        self._schema_lock = threading.Lock()

    def now(self) -> int:
        if callable(self.now_fn):
            return int(self.now_fn())
        return int(time.time())

    def _check_state_dir(self, *, need_write: bool) -> bool:
        try:
            st = os.stat(self.state_dir)
        except FileNotFoundError:
            return False
        except OSError as exc:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        if not stat.S_ISDIR(st.st_mode):
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        mode = st.st_mode
        if (mode & 0o111) == 0 or (mode & 0o444) == 0:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        if need_write and (mode & 0o222) == 0:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        return True

    def _stat_db(self):
        try:
            st = os.stat(self.db_path)
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        if not stat.S_ISREG(st.st_mode) or st.st_size == 0:
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            )
        if (st.st_mode & 0o444) == 0:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        return st

    def db_exists(self) -> bool:
        if not self._check_state_dir(need_write=False):
            return False
        return self._stat_db() is not None

    def _copy_snapshot_file(self, src: str, dst: str, *, required: bool) -> bool:
        try:
            st = os.stat(src)
        except FileNotFoundError:
            if required:
                raise OptOutLedgerError(
                    "opt-out ledger unavailable", "ledger_inaccessible"
                )
            return False
        except OSError as exc:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        if not stat.S_ISREG(st.st_mode):
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            )
        if (st.st_mode & 0o444) == 0:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        try:
            shutil.copyfile(src, dst)
            os.chmod(dst, 0o600)
        except FileNotFoundError:
            if required:
                raise OptOutLedgerError(
                    "opt-out ledger unavailable", "ledger_inaccessible"
                )
            with contextlib.suppress(OSError):
                os.unlink(dst)
            return False
        except OSError as exc:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        return True

    def _snapshot_signature(self) -> dict:
        signature = {}
        for suffix in ("", "-wal", "-journal"):
            path = self.db_path + suffix
            try:
                st = os.stat(path)
            except FileNotFoundError:
                signature[suffix] = None
                continue
            except OSError as exc:
                raise OptOutLedgerError(
                    "opt-out ledger unavailable", "ledger_inaccessible"
                ) from exc
            signature[suffix] = (
                st.st_dev,
                st.st_ino,
                st.st_size,
                st.st_mtime_ns,
                st.st_ctime_ns,
            )
        return signature

    def _connect_snapshot(self) -> sqlite3.Connection:
        """Open a private snapshot of the ledger and its sidecars read-only in effect.

        The source database, WAL/journal files, and shared-memory file are never
        opened by SQLite, so read-only queries cannot create, checkpoint, recover,
        or delete anything under the real state directory. SQLite recovery and
        WAL replay happen only on the disposable copy in a private temp dir.
        Copies are retried when source metadata changes during capture so a
        concurrent commit/checkpoint cannot yield a mixed snapshot.
        """
        last_error = None
        for attempt in range(5):
            try:
                snapshot_dir = tempfile.mkdtemp(prefix="xbot-optout-ro-")
            except OSError as exc:
                raise OptOutLedgerError(
                    "opt-out ledger unavailable", "ledger_inaccessible"
                ) from exc
            try:
                before = self._snapshot_signature()
                snapshot_db = os.path.join(snapshot_dir, "optout.sqlite3")
                # Copy all sidecars only when the source metadata is unchanged
                # before/after capture; otherwise retry with a fresh directory.
                wal_copied = self._copy_snapshot_file(
                    self.db_path + "-wal",
                    snapshot_db + "-wal",
                    required=False,
                )
                self._copy_snapshot_file(self.db_path, snapshot_db, required=True)
                if not wal_copied:
                    self._copy_snapshot_file(
                        self.db_path + "-journal",
                        snapshot_db + "-journal",
                        required=False,
                    )
                after = self._snapshot_signature()
                if before != after:
                    last_error = OptOutLedgerError(
                        "opt-out ledger unavailable", "ledger_inaccessible"
                    )
                    if attempt < 4:
                        time.sleep(0.01)
                    continue
                try:
                    conn = sqlite3.connect(
                        snapshot_db,
                        timeout=5.0,
                        isolation_level=None,
                        factory=_SnapshotConnection,
                    )
                except sqlite3.Error as exc:
                    raise OptOutLedgerError(
                        "opt-out ledger unavailable", "ledger_inaccessible"
                    ) from exc
                conn._snapshot_dir = snapshot_dir
                snapshot_dir = None
                try:
                    conn.row_factory = sqlite3.Row
                    conn.execute("PRAGMA busy_timeout=5000")
                    conn.execute("PRAGMA foreign_keys=ON")
                    return conn
                except sqlite3.Error as exc:
                    with contextlib.suppress(Exception):
                        conn.close()
                    raise OptOutLedgerError(
                        "opt-out ledger is corrupt", "corrupt_ledger"
                    ) from exc
            finally:
                if snapshot_dir is not None:
                    shutil.rmtree(snapshot_dir, ignore_errors=True)
        raise last_error or OptOutLedgerError(
            "opt-out ledger unavailable", "ledger_inaccessible"
        )

    def _connect(self, *, create: bool) -> sqlite3.Connection:
        if create:
            try:
                os.makedirs(self.state_dir, mode=0o700, exist_ok=True)
            except OSError as exc:
                raise OptOutLedgerError(
                    "opt-out ledger directory unavailable", "ledger_inaccessible"
                ) from exc
            self._check_state_dir(need_write=True)
            existing = self._stat_db()
        else:
            if not self._check_state_dir(need_write=False):
                raise OptOutLedgerError(
                    "opt-out ledger unavailable", "ledger_inaccessible"
                )
            existing = self._stat_db()
            if existing is None:
                raise OptOutLedgerError(
                    "opt-out ledger unavailable", "ledger_inaccessible"
                )
        new_file = existing is None
        try:
            conn = sqlite3.connect(self.db_path, timeout=5.0, isolation_level=None)
        except sqlite3.Error as exc:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA busy_timeout=5000")
            conn.execute("PRAGMA foreign_keys=ON")
            if create and new_file:
                try:
                    conn.execute("PRAGMA journal_mode=WAL")
                except sqlite3.OperationalError:
                    pass
                with contextlib.suppress(OSError):
                    os.chmod(self.db_path, 0o600)
            return conn
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.close()
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "corrupt_ledger"
            ) from exc

    def _inspect_schema(self, conn: sqlite3.Connection, *, allow_create: bool) -> str:
        try:
            version = int(conn.execute("PRAGMA user_version").fetchone()[0])
            tables = {
                str(row[0])
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            }
        except (sqlite3.Error, ValueError, TypeError) as exc:
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc
        if version == 0:
            if not tables:
                if allow_create:
                    return "create"
                raise OptOutLedgerError(
                    "opt-out ledger is corrupt", "corrupt_ledger"
                )
            raise OptOutLedgerError(
                "opt-out ledger schema is unsupported", "schema_unsupported"
            )
        if version != SCHEMA_VERSION:
            raise OptOutLedgerError(
                "opt-out ledger schema is unsupported", "schema_unsupported"
            )
        required = {"optout_authors", "optout_events", "optout_audit"}
        if not required.issubset(tables):
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            )
        return "ok"

    def _create_schema(self, conn: sqlite3.Connection) -> None:
        conn.execute("BEGIN IMMEDIATE")
        try:
            state = self._inspect_schema(conn, allow_create=True)
            if state == "create":
                conn.execute(
                    """
                    CREATE TABLE optout_authors (
                        author_key TEXT PRIMARY KEY,
                        author_id TEXT NOT NULL DEFAULT '',
                        author_username TEXT NOT NULL DEFAULT '',
                        first_tweet_id TEXT NOT NULL DEFAULT '',
                        first_conversation_id TEXT NOT NULL DEFAULT '',
                        source_keyword TEXT NOT NULL DEFAULT '',
                        source_tweet_id TEXT NOT NULL DEFAULT '',
                        created_at INTEGER NOT NULL
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX idx_optout_authors_author_id "
                    "ON optout_authors(author_id)"
                )
                conn.execute(
                    """
                    CREATE TABLE optout_events (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        tweet_id TEXT UNIQUE,
                        conversation_id TEXT NOT NULL DEFAULT '',
                        author_key TEXT NOT NULL DEFAULT '',
                        author_id TEXT NOT NULL DEFAULT '',
                        author_username TEXT NOT NULL DEFAULT '',
                        source_keyword TEXT NOT NULL DEFAULT '',
                        source_tweet_id TEXT NOT NULL DEFAULT '',
                        created_at INTEGER NOT NULL
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX idx_optout_events_conversation "
                    "ON optout_events(conversation_id)"
                )
                conn.execute(
                    "CREATE INDEX idx_optout_events_author "
                    "ON optout_events(author_key)"
                )
                conn.execute(
                    "CREATE INDEX idx_optout_events_author_id "
                    "ON optout_events(author_id)"
                )
                conn.execute(
                    """
                    CREATE TABLE optout_audit (
                        id INTEGER PRIMARY KEY AUTOINCREMENT,
                        ts INTEGER NOT NULL,
                        action TEXT NOT NULL,
                        author_key TEXT NOT NULL DEFAULT '',
                        author_id TEXT NOT NULL DEFAULT '',
                        author_username TEXT NOT NULL DEFAULT '',
                        tweet_id TEXT NOT NULL DEFAULT '',
                        conversation_id TEXT NOT NULL DEFAULT '',
                        source_keyword TEXT NOT NULL DEFAULT '',
                        detail TEXT NOT NULL DEFAULT ''
                    )
                    """
                )
                conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
            conn.execute("COMMIT")
        except OptOutLedgerError:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise OptOutLedgerError(
                "opt-out ledger schema write failed", "ledger_error"
            ) from exc

    def _open_ready(self, *, create: bool) -> sqlite3.Connection | None:
        """Open the ledger for use: read-only snapshot or writable/create path."""
        if not create and not self.db_exists():
            return None
        conn = self._connect(create=True) if create else self._connect_snapshot()
        try:
            state = self._inspect_schema(conn, allow_create=create)
            if state == "create":
                self._create_schema(conn)
            return conn
        except OptOutLedgerError:
            with contextlib.suppress(Exception):
                conn.close()
            raise
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.close()
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc

    def _open_existing_writable(self) -> sqlite3.Connection | None:
        """Open an existing ledger read-write for operator mutations."""
        if not self.db_exists():
            return None
        conn = self._connect(create=False)
        try:
            self._inspect_schema(conn, allow_create=False)
            return conn
        except OptOutLedgerError:
            with contextlib.suppress(Exception):
                conn.close()
            raise
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.close()
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc

    def _verify_writable(self, conn: sqlite3.Connection) -> None:
        st = self._stat_db()
        if st is None:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        if (st.st_mode & 0o222) == 0 or not os.access(self.db_path, os.W_OK):
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        self._check_state_dir(need_write=True)
        if not os.access(self.state_dir, os.W_OK | os.X_OK):
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        try:
            conn.execute("BEGIN IMMEDIATE")
        except sqlite3.Error as exc:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        try:
            conn.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        with contextlib.suppress(Exception):
            conn.execute("ROLLBACK")

    def prepare(self) -> None:
        """Ensure schema v1 exists and verify the ledger is actually writable."""
        with self._schema_lock:
            conn = self._open_ready(create=True)
            try:
                self._verify_writable(conn)
            finally:
                conn.close()

    def _preview_state_dir_writable(self) -> None:
        """Side-effect-free check that state_dir exists or can be created writable."""
        try:
            st = os.stat(self.state_dir)
        except FileNotFoundError:
            path = os.path.abspath(self.state_dir)
            while True:
                parent = os.path.dirname(path)
                if parent == path:
                    break
                try:
                    st = os.stat(parent)
                except FileNotFoundError:
                    path = parent
                    continue
                except OSError as exc:
                    raise OptOutLedgerError(
                        "opt-out ledger unavailable", "ledger_inaccessible"
                    ) from exc
                if (
                    not stat.S_ISDIR(st.st_mode)
                    or (st.st_mode & 0o111) == 0
                    or (st.st_mode & 0o444) == 0
                    or (st.st_mode & 0o222) == 0
                    or not os.access(parent, os.W_OK | os.X_OK)
                ):
                    raise OptOutLedgerError(
                        "opt-out ledger unavailable", "ledger_inaccessible"
                    )
                return
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        except OSError as exc:
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            ) from exc
        if (
            not stat.S_ISDIR(st.st_mode)
            or (st.st_mode & 0o111) == 0
            or (st.st_mode & 0o444) == 0
            or (st.st_mode & 0o222) == 0
            or not os.access(self.state_dir, os.W_OK | os.X_OK)
        ):
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )

    def preview_ready(self, *, require_creatable: bool) -> bool:
        """Validate ledger/schema/writability like prepare() without creating or writing.

        Returns False when there is no existing ledger (nothing to query).
        ``require_creatable`` mirrors record=True with keywords enabled, where a
        future keyword match would have to create the ledger; when keywords are
        disabled an absent ledger is allowed without creating a directory.
        """
        if not require_creatable:
            if not self._check_state_dir(need_write=False):
                return False
        existing = self._stat_db()
        if existing is None:
            if require_creatable:
                self._preview_state_dir_writable()
            return False
        self._preview_state_dir_writable()
        if (existing.st_mode & 0o222) == 0 or not os.access(self.db_path, os.W_OK):
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_inaccessible"
            )
        conn = self._open_ready(create=False)
        if conn is not None:
            conn.close()
        return True

    # ── read-only queries ─────────────────────────────────────────────────
    def is_author_suppressed(self, author_key="", author_id="") -> bool:
        aid = _clean_id(author_id, AUTHOR_FIELD_CHARS)
        key = _safe_clip(str(author_key or "").strip(), AUTHOR_FIELD_CHARS)
        if not key and not aid:
            return False
        conn = self._open_ready(create=False)
        if conn is None:
            return False
        try:
            if key and aid:
                row = conn.execute(
                    "SELECT 1 FROM optout_authors WHERE author_key=?"
                    " OR (author_id != '' AND author_id=?) LIMIT 1",
                    (key, aid),
                ).fetchone()
            elif key:
                row = conn.execute(
                    "SELECT 1 FROM optout_authors WHERE author_key=? LIMIT 1",
                    (key,),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT 1 FROM optout_authors WHERE author_id=? LIMIT 1",
                    (aid,),
                ).fetchone()
            return row is not None
        except sqlite3.Error as exc:
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()

    def is_tweet_suppressed(self, tweet_id) -> bool:
        tid = _clean_id(tweet_id, AUTHOR_FIELD_CHARS)
        if not tid:
            return False
        conn = self._open_ready(create=False)
        if conn is None:
            return False
        try:
            row = conn.execute(
                "SELECT 1 FROM optout_events WHERE tweet_id=? LIMIT 1", (tid,)
            ).fetchone()
            return row is not None
        except sqlite3.Error as exc:
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()

    def is_conversation_suppressed(self, conversation_id) -> bool:
        cid = _clean_id(conversation_id, AUTHOR_FIELD_CHARS)
        if not cid:
            return False
        conn = self._open_ready(create=False)
        if conn is None:
            return False
        try:
            row = conn.execute(
                "SELECT 1 FROM optout_events WHERE conversation_id=? LIMIT 1", (cid,)
            ).fetchone()
            return row is not None
        except sqlite3.Error as exc:
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()

    # ── writes ────────────────────────────────────────────────────────────
    def record_suppression(
        self,
        *,
        author_key="",
        author_id="",
        author_username="",
        tweet_id="",
        conversation_id="",
        source_keyword="",
        source_tweet_id="",
        now=None,
    ) -> dict:
        aid = _clean_id(author_id, AUTHOR_FIELD_CHARS)
        uname = _clean_author_username(author_username)
        key = _clean_author_key(author_key, uname, aid)
        tid = _clean_id(tweet_id, AUTHOR_FIELD_CHARS)
        cid = _clean_id(conversation_id, AUTHOR_FIELD_CHARS)
        keyword = _safe_keyword(source_keyword)
        src_tid = _clean_id(source_tweet_id or tid, AUTHOR_FIELD_CHARS)
        ts = int(now if now is not None else self.now())
        conn = self._open_ready(create=True)
        assert conn is not None
        author_added = False
        event_added = False
        event_id = None
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                if key:
                    existing = conn.execute(
                        "SELECT author_key FROM optout_authors WHERE author_key=?"
                        " OR (author_id != '' AND author_id=?) LIMIT 1",
                        (key, aid),
                    ).fetchone()
                    if existing is None:
                        count = int(
                            conn.execute(
                                "SELECT COUNT(*) FROM optout_authors"
                            ).fetchone()[0]
                        )
                        if count >= MAX_AUTHOR_RECORDS:
                            raise OptOutLedgerError(
                                "opt-out author cap reached", "author_cap_reached"
                            )
                        conn.execute(
                            "INSERT INTO optout_authors(author_key, author_id,"
                            " author_username, first_tweet_id, first_conversation_id,"
                            " source_keyword, source_tweet_id, created_at)"
                            " VALUES(?,?,?,?,?,?,?,?)",
                            (key, aid, uname, tid, cid, keyword, src_tid, ts),
                        )
                        author_added = True
                event_tweet = tid or None
                cur = conn.execute(
                    "INSERT OR IGNORE INTO optout_events(tweet_id, conversation_id,"
                    " author_key, author_id, author_username, source_keyword,"
                    " source_tweet_id, created_at) VALUES(?,?,?,?,?,?,?,?)",
                    (event_tweet, cid, key, aid, uname, keyword, src_tid, ts),
                )
                if cur.rowcount > 0:
                    event_added = True
                    event_id = cur.lastrowid
                elif event_tweet is not None:
                    row = conn.execute(
                        "SELECT id FROM optout_events WHERE tweet_id=?",
                        (event_tweet,),
                    ).fetchone()
                    if row is not None:
                        event_id = int(row["id"])
                conn.execute(
                    "DELETE FROM optout_events WHERE id NOT IN"
                    " (SELECT id FROM optout_events ORDER BY id DESC LIMIT ?)",
                    (MAX_EVENT_RECORDS,),
                )
                detail = _safe_error_text(
                    f"keyword={keyword} tweet={tid} conversation={cid}", 300
                )
                conn.execute(
                    "INSERT INTO optout_audit(ts, action, author_key, author_id,"
                    " author_username, tweet_id, conversation_id, source_keyword,"
                    " detail) VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        ts,
                        "optout_keyword",
                        key,
                        aid,
                        uname,
                        tid,
                        cid,
                        keyword,
                        detail,
                    ),
                )
                conn.execute(
                    "DELETE FROM optout_audit WHERE id NOT IN"
                    " (SELECT id FROM optout_audit ORDER BY id DESC LIMIT ?)",
                    (MAX_AUDIT_ROWS,),
                )
                conn.execute("COMMIT")
            except Exception:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                raise
        except OptOutLedgerError:
            raise
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_error"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()
        return {
            "author_added": author_added,
            "event_added": event_added,
            "event_id": event_id,
            "author_key": key,
        }

    def remove(self, selector, kind="author", now=None) -> dict:
        kind = str(kind or "").strip().lower()
        if kind not in ("author", "tweet", "conversation"):
            raise OptOutLedgerError("invalid opt-out selector kind", "invalid_kind")
        raw = str(selector or "").strip()
        if not raw:
            return {"removed": 0, "kind": kind}
        conn = self._open_existing_writable()
        if conn is None:
            return {"removed": 0, "kind": kind}
        ts = int(now if now is not None else self.now())
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                removed = 0
                if kind == "author":
                    lowered = raw.lower()
                    handle = lowered.lstrip("@")
                    candidates = {handle, f"id:{lowered}", f"id:{handle}"}
                    aid = raw
                    if lowered.startswith("id:"):
                        stripped = lowered[3:]
                        candidates.add(lowered)
                        candidates.add(stripped)
                        candidates.add(f"id:{stripped}")
                        aid = raw[3:]
                    placeholders = ",".join("?" for _ in candidates)
                    cur = conn.execute(
                        f"DELETE FROM optout_authors WHERE author_key IN ({placeholders})"
                        " OR (author_id != '' AND author_id=?)",
                        (*sorted(candidates), aid),
                    )
                    removed = int(cur.rowcount or 0)
                elif kind == "tweet":
                    cur = conn.execute(
                        "DELETE FROM optout_events WHERE tweet_id=?", (raw,)
                    )
                    removed = int(cur.rowcount or 0)
                else:
                    cur = conn.execute(
                        "DELETE FROM optout_events WHERE conversation_id=?", (raw,)
                    )
                    removed = int(cur.rowcount or 0)
                detail = _safe_error_text(f"kind={kind} selector={raw}", 300)
                conn.execute(
                    "INSERT INTO optout_audit(ts, action, author_key, author_id,"
                    " author_username, tweet_id, conversation_id, source_keyword,"
                    " detail) VALUES(?,?,?,?,?,?,?,?,?)",
                    (
                        ts,
                        "optout_remove",
                        _safe_clip(raw.lower().lstrip("@"), 128)
                        if kind == "author"
                        else "",
                        "",
                        "",
                        _clean_id(raw) if kind == "tweet" else "",
                        _clean_id(raw) if kind == "conversation" else "",
                        "",
                        detail,
                    ),
                )
                conn.execute(
                    "DELETE FROM optout_events WHERE id NOT IN"
                    " (SELECT id FROM optout_events ORDER BY id DESC LIMIT ?)",
                    (MAX_EVENT_RECORDS,),
                )
                conn.execute(
                    "DELETE FROM optout_audit WHERE id NOT IN"
                    " (SELECT id FROM optout_audit ORDER BY id DESC LIMIT ?)",
                    (MAX_AUDIT_ROWS,),
                )
                conn.execute("COMMIT")
            except Exception:
                with contextlib.suppress(Exception):
                    conn.execute("ROLLBACK")
                raise
        except OptOutLedgerError:
            raise
        except sqlite3.Error as exc:
            with contextlib.suppress(Exception):
                conn.execute("ROLLBACK")
            raise OptOutLedgerError(
                "opt-out ledger unavailable", "ledger_error"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()
        return {"removed": removed, "kind": kind}

    # ── operator inspection ───────────────────────────────────────────────
    def _sanitize_row(self, row: dict) -> dict:
        out = {}
        for key, value in row.items():
            if isinstance(value, str):
                limit = 300 if key == "detail" else 128
                out[key] = _safe_clip(value, limit)
            else:
                out[key] = value
        return out

    def list_suppressions(self, limit=1000) -> dict:
        try:
            lim = int(limit)
        except (TypeError, ValueError):
            lim = 1000
        lim = max(1, min(lim, 1000))
        conn = self._open_ready(create=False)
        if conn is None:
            return {"authors": [], "events": [], "audit": []}
        try:
            authors = [
                self._sanitize_row(dict(row))
                for row in conn.execute(
                    "SELECT author_key, author_id, author_username, first_tweet_id,"
                    " first_conversation_id, source_keyword, source_tweet_id, created_at"
                    " FROM optout_authors ORDER BY created_at DESC, author_key ASC LIMIT ?",
                    (lim,),
                ).fetchall()
            ]
            events = [
                self._sanitize_row(dict(row))
                for row in conn.execute(
                    "SELECT id, tweet_id, conversation_id, author_key, author_id,"
                    " author_username, source_keyword, source_tweet_id, created_at"
                    " FROM optout_events ORDER BY id DESC LIMIT ?",
                    (lim,),
                ).fetchall()
            ]
            audit = [
                self._sanitize_row(dict(row))
                for row in conn.execute(
                    "SELECT id, ts, action, author_key, author_id, author_username,"
                    " tweet_id, conversation_id, source_keyword, detail"
                    " FROM optout_audit ORDER BY id DESC LIMIT ?",
                    (lim,),
                ).fetchall()
            ]
            return {"authors": authors, "events": events, "audit": audit}
        except sqlite3.Error as exc:
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()

    def stats(self) -> dict:
        conn = self._open_ready(create=False)
        if conn is None:
            return {"authors": 0, "events": 0, "audit": 0}
        try:
            return {
                "authors": int(
                    conn.execute("SELECT COUNT(*) FROM optout_authors").fetchone()[0]
                ),
                "events": int(
                    conn.execute("SELECT COUNT(*) FROM optout_events").fetchone()[0]
                ),
                "audit": int(
                    conn.execute("SELECT COUNT(*) FROM optout_audit").fetchone()[0]
                ),
            }
        except sqlite3.Error as exc:
            raise OptOutLedgerError(
                "opt-out ledger is corrupt", "corrupt_ledger"
            ) from exc
        finally:
            with contextlib.suppress(Exception):
                conn.close()


def _ledger_error_result(exc: Exception) -> dict:
    code = "ledger_error"
    try:
        code = str(getattr(exc, "code", "") or "ledger_error")
    except Exception:
        code = "ledger_error"
    return _result(True, False, "ledger_error", _REASON_LEDGER, "", code)


def evaluate_suppression(
    *,
    text="",
    author_username="",
    author_id="",
    tweet_id="",
    conversation_id="",
    profile_home=None,
    ledger=None,
    environ=None,
    now=None,
    check_keywords=True,
    record=True,
) -> dict:
    """Evaluate opt-out gates for one direct interaction; fail closed on errors.

    ``record=False`` is a side-effect-free diagnostic preview: it never creates
    the ledger and never records a match, but still reports config/ledger errors
    and existing suppressions accurately.
    """
    parsed = parse_keywords(environ)
    if parsed["error"]:
        return _result(True, False, "config_error", _REASON_CONFIG, "", parsed["error"])

    ledger_obj = ledger
    if isinstance(ledger_obj, (str, os.PathLike)):
        path = os.fspath(ledger_obj)
        if path.endswith(".sqlite3"):
            ledger_obj = OptOutLedger(
                state_dir=os.path.dirname(path) or ".",
                db_path=path,
                now=now,
            )
        else:
            ledger_obj = OptOutLedger(state_dir=path, now=now)
    if ledger_obj is None:
        state_dir = xbot_settings.resolve_state_dir(profile_home)
        ledger_obj = OptOutLedger(
            state_dir=state_dir, profile_home=profile_home, now=now
        )
    elif isinstance(ledger_obj, OptOutLedger):
        ledger_obj = OptOutLedger(
            state_dir=ledger_obj.state_dir,
            db_path=ledger_obj.db_path,
            now=now if now is not None else ledger_obj.now_fn,
        )

    if isinstance(ledger_obj, OptOutLedger):
        try:
            if record and parsed["enabled"]:
                ledger_obj.prepare()
            elif record:
                exists = ledger_obj.db_exists()
                if not exists:
                    return _result(False, False, "", "", "", "")
                ledger_obj.prepare()
            else:
                exists = ledger_obj.preview_ready(
                    require_creatable=bool(parsed["enabled"])
                )
                if not exists:
                    ledger_obj = None
        except Exception as exc:
            return _ledger_error_result(exc)

    username = _clean_author_username(author_username)
    aid = _clean_id(author_id, AUTHOR_FIELD_CHARS)
    akey = _clean_author_key("", username, aid)
    tid = _clean_id(tweet_id, AUTHOR_FIELD_CHARS)
    cid = _clean_id(conversation_id, AUTHOR_FIELD_CHARS)

    if ledger_obj is not None:
        try:
            if akey or aid:
                if ledger_obj.is_author_suppressed(akey, aid):
                    return _result(True, True, "author", _REASON_AUTHOR, "", "")
            if tid and ledger_obj.is_tweet_suppressed(tid):
                return _result(True, True, "tweet", _REASON_TWEET, "", "")
            if cid and ledger_obj.is_conversation_suppressed(cid):
                return _result(
                    True, True, "conversation", _REASON_CONVERSATION, "", ""
                )
        except Exception as exc:
            return _ledger_error_result(exc)

    if check_keywords and parsed["enabled"] and text:
        matched = match_keyword(text, parsed["phrases"])
        if matched:
            safe_kw = _safe_keyword(matched)
            if record:
                if ledger_obj is None:
                    return _ledger_error_result(
                        OptOutLedgerError("opt-out ledger unavailable", "ledger_error")
                    )
                try:
                    ledger_obj.record_suppression(
                        author_key=akey,
                        author_id=aid,
                        author_username=username,
                        tweet_id=tid,
                        conversation_id=cid,
                        source_keyword=safe_kw,
                        source_tweet_id=tid,
                        now=now,
                    )
                except Exception as exc:
                    return _ledger_error_result(exc)
            return _result(True, True, "keyword", _REASON_KEYWORD, safe_kw, "")

    return _result(False, False, "", "", "", "")


def doctor_summary(profile_home=None, environ=None) -> dict:
    """Safe doctor summary: counts and config error code only, never keywords."""
    parsed = parse_keywords(environ)
    summary = {
        "enabled": bool(parsed["enabled"] and not parsed["error"]),
        "phrase_count": len(parsed["phrases"]) if not parsed["error"] else 0,
        "config_error": parsed["error"],
        "ledger": {"authors": 0, "events": 0},
    }
    try:
        counts = OptOutLedger(profile_home=profile_home).stats()
        summary["ledger"] = {
            "authors": int(counts.get("authors", 0)),
            "events": int(counts.get("events", 0)),
        }
    except Exception:
        summary["ledger"] = {
            "authors": 0,
            "events": 0,
            "error": "ledger_unavailable",
        }
    return summary


# ── CLI ──────────────────────────────────────────────────────────────────────
def _format_list_text(data: dict) -> str:
    lines = [
        f"authors: {len(data.get('authors', []))}",
        f"events: {len(data.get('events', []))}",
        f"audit: {len(data.get('audit', []))}",
    ]
    for row in data.get("authors", []):
        lines.append(
            "author "
            + str(row.get("author_key") or "")
            + " id="
            + str(row.get("author_id") or "")
            + " keyword="
            + str(row.get("source_keyword") or "")
        )
    for row in data.get("events", []):
        lines.append(
            "event tweet="
            + str(row.get("tweet_id") or "")
            + " conversation="
            + str(row.get("conversation_id") or "")
            + " author="
            + str(row.get("author_key") or "")
        )
    for row in data.get("audit", []):
        lines.append(
            f"audit #{row.get('id')} {row.get('action')} {row.get('detail')}"
        )
    return "\n".join(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog="xbot_optout.py")
    parser.add_argument("--state-dir", default=None)
    parser.add_argument("--json", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)
    list_p = sub.add_parser("list")
    list_p.add_argument("--limit", type=int, default=1000)
    remove_p = sub.add_parser("remove")
    remove_p.add_argument("selector", nargs="?")
    remove_p.add_argument("--tweet", default=None)
    remove_p.add_argument("--conversation", default=None)
    args = parser.parse_args(argv)

    try:
        if args.command == "list":
            ledger = (
                OptOutLedger(state_dir=args.state_dir)
                if args.state_dir
                else OptOutLedger()
            )
            data = ledger.list_suppressions(limit=args.limit)
            if args.json:
                print(
                    json.dumps(
                        {"ok": True, "suppressions": data, **data},
                        indent=2,
                    )
                )
            else:
                print(_format_list_text(data))
            return 0
        tweet = str(args.tweet or "").strip()
        conversation = str(args.conversation or "").strip()
        selector = str(args.selector or "").strip()
        chosen = [
            name
            for name, value in (
                ("author", selector),
                ("tweet", tweet),
                ("conversation", conversation),
            )
            if value
        ]
        if len(chosen) != 1:
            message = "remove requires exactly one of <handle-or-author-id>, --tweet ID, or --conversation ID"
            print(
                json.dumps({"ok": False, "error": "invalid_selector"})
                if args.json
                else message
            )
            return 1
        kind = chosen[0]
        value = {"author": selector, "tweet": tweet, "conversation": conversation}[kind]
        ledger = (
            OptOutLedger(state_dir=args.state_dir)
            if args.state_dir
            else OptOutLedger()
        )
        result = ledger.remove(value, kind=kind)
        removed = int(result.get("removed", 0))
        if args.json:
            print(
                json.dumps(
                    {
                        "ok": removed > 0,
                        "kind": kind,
                        "removed": removed,
                    },
                    indent=2,
                )
            )
        else:
            print(f"removed {removed} {kind} suppressions")
        return 0 if removed > 0 else 1
    except Exception as exc:  # noqa: BLE001 - bounded redacted CLI error
        code = str(getattr(exc, "code", "") or "ledger_error")
        if args.json:
            print(json.dumps({"ok": False, "error": code}))
        else:
            print(f"error: {code}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
