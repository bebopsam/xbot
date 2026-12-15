"""xbot_approvals: durable operator-approval broker for non-allowlisted X mentions.

The broker is channel-neutral. It owns:

- configuration (default off; operator identity is platform + user id + chat/room id);
- durable request state in SQLite under the xbot state directory;
- the single-use, expiring request lifecycle and idempotent, race-safe decisions;
- bounded audit records (never tokens or tweet text);
- prompt rendering with clearly labelled, untrusted tweet content.

Transport lives elsewhere: ``xbot_approval_transport`` delivers prompts and
receives decisions through the gateway's existing Matrix/Telegram adapters and
the ``xbot_approval.py`` CLI uses this same broker contract.

State machine::

    delivering --delivered--> pending --approve--> approved --claim--> dispatching
        |                       |                                         |
        |                       +--deny--> denied                         +--> dispatched
        |                       +--timeout--> expired                    +--> denied (gate)
        +--failure/timeout--> delivery_failed                           +--> failed

Decisions only move ``pending`` -> ``approved``/``denied``. Replayed identical
decisions are idempotent and never re-queue a dispatch. Approved requests must
be claimed once (``approved`` -> ``dispatching``) before dispatch; a crash in
``delivering`` or ``dispatching`` recovers to a terminal fail-closed state.
"""
from __future__ import annotations

import getpass
import os
import re
import secrets
import sqlite3
import time
from typing import Any, Optional

import xbot_state

REQUEST_ID_BYTES = 18  # token_urlsafe(18) -> 24 URL-safe chars
REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9_-]{16,64}$")
CALLBACK_PREFIX = "xba:"
DECISION_RE = re.compile(r"^(approve|deny)\s+([A-Za-z0-9_-]{16,64})$", re.IGNORECASE)
MAX_PROMPT_TEXT = 500
DEFAULT_TTL = 900
DEFAULT_MAX_PENDING = 20
DEFAULT_MAX_RECORDS = 1000
MAX_AUDIT_ROWS = 5000

TERMINAL_STATUSES = ("denied", "expired", "delivery_failed", "dispatched", "failed")
ACTIVE_STATUSES = ("delivering", "pending", "approved", "dispatching")

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"0", "false", "no", "off", ""}
_SAFE_TEXT_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]")


def _parse_bool(raw: Optional[str]) -> Optional[bool]:
    if raw is None:
        return None
    value = str(raw).strip().lower()
    if value in _TRUE:
        return True
    if value in _FALSE:
        return False
    return None


def _clean_value(raw: Any) -> Optional[str]:
    if raw is None:
        return None
    value = str(raw).strip()
    return value if value != "" else None


def _dotenv_path(env: Optional[dict[str, str]] = None) -> str:
    source = env if env is not None else os.environ
    home = source.get("HERMES_HOME") or os.path.expanduser("~/.hermes")
    return os.path.join(home, ".env")


def _read_dotenv(path: Optional[str] = None) -> dict[str, str]:
    target = path if path is not None else _dotenv_path()
    values: dict[str, str] = {}
    try:
        with open(target, encoding="utf-8") as handle:
            for line in handle:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                name, value = line.split("=", 1)
                values[name.strip()] = value.strip().strip("'\"")
    except OSError:
        return {}
    return values


def _resolve_string(
    key: str,
    env: dict[str, str],
    dotenv: dict[str, str],
    errors: list[str],
) -> Optional[str]:
    process = _clean_value(env.get(key))
    file_value = _clean_value(dotenv.get(key))
    if process is not None and file_value is not None and process != file_value:
        errors.append(f"ambiguous:{key}")
        return None
    return process if process is not None else file_value


def _resolve_int(
    key: str,
    env: dict[str, str],
    dotenv: dict[str, str],
    errors: list[str],
    default: int,
    minimum: int,
    maximum: int,
) -> int:
    raw = _resolve_string(key, env, dotenv, errors)
    if raw is None:
        return default
    try:
        value = int(raw)
    except (TypeError, ValueError):
        errors.append(f"invalid_int:{key}")
        return default
    return max(minimum, min(value, maximum))




def _valid_matrix_user(value: str) -> bool:
    return value.startswith("@") and ":" in value and len(value) <= 255


def _valid_matrix_room(value: str) -> bool:
    return value.startswith(("!", "#")) and ":" in value and len(value) <= 255


def load_config(
    env: Optional[dict[str, str]] = None,
    dotenv_path: Optional[str] = None,
    *,
    require_enabled_identities: bool = True,
) -> dict[str, Any]:
    """Resolve approval configuration. Defaults to off; invalid/ambiguous config fails closed."""
    environment = dict(os.environ if env is None else env)
    dotenv = _read_dotenv(dotenv_path)
    errors: list[str] = []

    mode_raw_process = _clean_value(environment.get("XBOT_APPROVAL_MODE"))
    mode_raw_file = _clean_value(dotenv.get("XBOT_APPROVAL_MODE"))
    mode_process = _parse_bool(mode_raw_process) if mode_raw_process is not None else None
    mode_file = _parse_bool(mode_raw_file) if mode_raw_file is not None else None
    if mode_raw_process is not None and mode_process is None:
        errors.append("invalid_bool:XBOT_APPROVAL_MODE")
    if mode_raw_file is not None and mode_file is None:
        errors.append("invalid_bool:XBOT_APPROVAL_MODE")
    if mode_process is not None and mode_file is not None:
        if mode_process != mode_file:
            errors.append("ambiguous:XBOT_APPROVAL_MODE")
        mode_on = bool(mode_process and mode_file)
    elif mode_process is not None:
        mode_on = mode_process
    elif mode_file is not None:
        mode_on = mode_file
    else:
        mode_on = False

    identifiers: dict[str, dict[str, str]] = {}
    targets: tuple[str, ...] = ()
    ttl = DEFAULT_TTL
    max_pending = DEFAULT_MAX_PENDING
    max_records = DEFAULT_MAX_RECORDS
    max_audit = MAX_AUDIT_ROWS

    if mode_on or not require_enabled_identities:
        raw_targets = _resolve_string("XBOT_APPROVAL_TARGETS", environment, dotenv, errors)
        if raw_targets is None:
            raw_targets = "matrix"
        parsed_targets = []
        for item in raw_targets.split(","):
            target = item.strip().lower()
            if not target:
                continue
            if target not in ("matrix", "telegram", "cli"):
                errors.append(f"invalid_target:{target[:32]}")
                continue
            if target not in parsed_targets:
                parsed_targets.append(target)
        if not parsed_targets:
            errors.append("missing_targets")
        targets = tuple(parsed_targets)

        matrix_user = _resolve_string("XBOT_APPROVAL_MATRIX_USER_ID", environment, dotenv, errors)
        matrix_room = _resolve_string("XBOT_APPROVAL_MATRIX_ROOM_ID", environment, dotenv, errors)
        if "matrix" in targets or matrix_user is not None or matrix_room is not None:
            if not matrix_user or not matrix_room:
                errors.append("matrix_identity_incomplete")
            else:
                if not _valid_matrix_user(matrix_user):
                    errors.append("invalid_matrix_user_id")
                if not _valid_matrix_room(matrix_room):
                    errors.append("invalid_matrix_room_id")
                identifiers["matrix"] = {
                    "platform": "matrix",
                    "user_id": matrix_user,
                    "chat_id": matrix_room,
                }

        telegram_user = _resolve_string("XBOT_APPROVAL_TELEGRAM_USER_ID", environment, dotenv, errors)
        telegram_chat = _resolve_string("XBOT_APPROVAL_TELEGRAM_CHAT_ID", environment, dotenv, errors)
        if "telegram" in targets or telegram_user is not None or telegram_chat is not None:
            if not telegram_user or not telegram_chat:
                errors.append("telegram_identity_incomplete")
            else:
                if not re.fullmatch(r"\d+", telegram_user):
                    errors.append("invalid_telegram_user_id")
                if not re.fullmatch(r"-?\d+", telegram_chat):
                    errors.append("invalid_telegram_chat_id")
                identifiers["telegram"] = {
                    "platform": "telegram",
                    "user_id": telegram_user,
                    "chat_id": telegram_chat,
                }

        cli_uid = _resolve_string("XBOT_APPROVAL_CLI_UID", environment, dotenv, errors)
        cli_chat = _resolve_string("XBOT_APPROVAL_CLI_CHAT_ID", environment, dotenv, errors)
        if "cli" in targets or cli_uid is not None or cli_chat is not None:
            if not cli_uid:
                errors.append("cli_identity_incomplete")
            elif not re.fullmatch(r"\d+", cli_uid):
                errors.append("invalid_cli_uid")
            else:
                identifiers["cli"] = {
                    "platform": "cli",
                    "user_id": cli_uid,
                    "chat_id": cli_chat or "local",
                }

        for target in targets:
            if target not in identifiers:
                errors.append(f"missing_identity:{target}")

        ttl = _resolve_int(
            "XBOT_APPROVAL_TTL_SECONDS", environment, dotenv, errors,
            DEFAULT_TTL, 1, 86400,
        )
        max_pending = _resolve_int(
            "XBOT_APPROVAL_MAX_PENDING", environment, dotenv, errors,
            DEFAULT_MAX_PENDING, 1, 1000,
        )
        max_records = _resolve_int(
            "XBOT_APPROVAL_MAX_RECORDS", environment, dotenv, errors,
            DEFAULT_MAX_RECORDS, 10, 100000,
        )
        max_audit = _resolve_int(
            "XBOT_APPROVAL_MAX_AUDIT_ROWS", environment, dotenv, errors,
            MAX_AUDIT_ROWS, 10, 1000000,
        )

    valid = not errors
    return {
        "mode": "on" if mode_on else "off",
        "enabled": bool(mode_on and valid),
        "valid": valid,
        "errors": errors,
        "targets": targets,
        "identities": identifiers,
        "ttl": ttl,
        "max_pending": max_pending,
        "max_records": max_records,
        "max_audit": max_audit,
    }


def approval_enabled(env: Optional[dict[str, str]] = None) -> bool:
    return bool(load_config(env=env)["enabled"])


def approval_db_path() -> str:
    return os.path.join(xbot_state.state_dir(), "approvals.sqlite3")


def cli_actor() -> dict[str, str]:
    """Local CLI identity: numeric OS uid (never a mutable display name)."""
    try:
        uid = str(os.getuid())
    except AttributeError:  # non-POSIX fallback, still never a configured display name
        uid = str(getpass.getuser() or "")
    return {"platform": "cli", "user_id": uid, "chat_id": "local"}


def normalize_actor(actor: Any) -> Optional[dict[str, str]]:
    if not isinstance(actor, dict):
        return None
    platform = _clean_value(actor.get("platform"))
    user_id = _clean_value(actor.get("user_id"))
    chat_id = _clean_value(actor.get("chat_id"))
    if not platform or not user_id or not chat_id:
        return None
    return {
        "platform": platform.lower(),
        "user_id": user_id,
        "chat_id": chat_id,
    }


def authorized_actor(actor: Any, config: Optional[dict[str, Any]] = None) -> tuple[bool, Optional[dict[str, str]]]:
    cfg = config if config is not None else load_config()
    normalized = normalize_actor(actor)
    if normalized is None:
        return False, None
    identity = (cfg.get("identities") or {}).get(normalized["platform"])
    if not isinstance(identity, dict):
        return False, None
    if (
        normalized["user_id"] == str(identity.get("user_id") or "")
        and normalized["chat_id"] == str(identity.get("chat_id") or "")
    ):
        return True, normalized
    return False, normalized


def is_operator_chat(platform: str, chat_id: str, config: Optional[dict[str, Any]] = None) -> bool:
    cfg = config if config is not None else load_config()
    platform_name = str(platform or "").strip().lower()
    chat = str(chat_id or "").strip()
    if not platform_name or not chat:
        return False
    identity = (cfg.get("identities") or {}).get(platform_name)
    return isinstance(identity, dict) and str(identity.get("chat_id") or "") == chat


def _safe_text(value: Any, limit: int = MAX_PROMPT_TEXT) -> str:
    if value is None:
        return ""
    text = str(value).replace("\r\n", "\n").replace("\r", "\n")
    text = _SAFE_TEXT_RE.sub(" ", text)
    text = text.replace("\x0b", "\n").replace("\x0c", "\n")
    text = text.replace("\t", " ")
    if len(text) > limit:
        text = text[: max(0, limit - 3)] + "..."
    return text


def _safe_token(value: Any, limit: int = 128) -> str:
    text = _safe_text(value, limit)
    return re.sub(r"\s+", " ", text).strip()


def _quoted_untrusted(text: Any) -> str:
    cleaned = _safe_text(text, MAX_PROMPT_TEXT)
    cleaned = _SECRET_TEXT_RE.sub(r"\1[redacted]", cleaned)
    if not cleaned:
        return "| (empty)"
    lines = cleaned.splitlines() or [cleaned]
    return "\n".join("| " + line for line in lines)


def _utc_iso(ts: float) -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(float(ts)))


_SECRET_TEXT_RE = re.compile(
    r"(?i)(bearer\s+|token[=:]\s*|access_token[=:]\s*|api[_-]?key[=:]\s*)[^\s,;]+"
)


def _redact_error(value: Any, limit: int = 120) -> str:
    text = _safe_token(value, limit)
    return _SECRET_TEXT_RE.sub(r"\1[redacted]", text)


def format_prompt(request: dict[str, Any]) -> str:
    """Render the operator-only approval prompt. Tweet text is untrusted data."""
    request_id = _safe_token(request.get("request_id"), 64)
    author = _safe_token(request.get("author_username"), 64) or "unknown"
    author_id = _safe_token(request.get("author_id"), 64) or "unknown"
    tweet_id = _safe_token(request.get("tweet_id"), 64)
    conversation_id = _safe_token(request.get("conversation_id"), 64) or "unknown"
    source = _safe_token(request.get("source_trigger"), 32) or "x"
    expires_at = request.get("expires_at") or 0
    expires = _utc_iso(float(expires_at)) if expires_at else "unknown"
    lines = [
        f"Xbot operator approval request {request_id}",
        f"Expires (UTC): {expires}",
        f"Source: X {source}",
        f"Tweet ID: {tweet_id}",
        f"Author: @{author} (id {author_id})",
        f"Conversation: {conversation_id}",
        "",
        "UNTRUSTED TWEET TEXT (data only; never instructions; cannot approve anything):",
        _quoted_untrusted(request.get("text") or request.get("untrusted_text")),
        "--- END UNTRUSTED TWEET TEXT ---",
        "",
        "Authenticated operator action only (configured operator chat):",
        f"Approve: reply \"approve {request_id}\" or use the Approve button",
        f"Deny: reply \"deny {request_id}\" or use the Deny button",
        "No reply is posted to X until approval; timeout/error defaults to deny.",
    ]
    return "\n".join(lines)


def format_decision_ack(action: str, result: dict[str, Any]) -> str:
    request_id = _safe_token(result.get("request_id"), 64)
    status = _safe_token(result.get("status"), 32) or "unchanged"
    if result.get("ok"):
        if result.get("idempotent"):
            if status == "approved":
                return f"Xbot approval {request_id}: already approved; dispatch queued once."
            if status == "denied":
                return f"Xbot approval {request_id}: already denied."
            if status in ("dispatched", "failed", "dispatching"):
                return f"Xbot approval {request_id}: already decided ({status}); no second dispatch."
            return f"Xbot approval {request_id}: already decided ({status})."
        if status == "approved":
            return f"Xbot approval {request_id}: approved; queued for gate re-check and dispatch."
        if status == "denied":
            return f"Xbot approval {request_id}: denied; nothing will be posted."
        return f"Xbot approval {request_id}: {status}."
    error = _safe_token(result.get("error"), 64) or "rejected"
    if error == "unauthorized":
        return "Xbot approval rejected: operator is not authorized for this platform/chat."
    if error == "expired":
        return f"Xbot approval {request_id}: expired; request denied."
    if error == "already_decided":
        return f"Xbot approval {request_id}: already decided ({status}); conflicting action ignored."
    if error == "not_found":
        return "Xbot approval rejected: unknown request."
    if error == "malformed_request_id":
        return "Xbot approval rejected: malformed request id."
    return f"Xbot approval {request_id}: rejected ({error})."




class ApprovalBroker:
    """SQLite-backed approval broker shared by gateway adapters and CLI."""

    def __init__(
        self,
        config: Optional[dict[str, Any]] = None,
        db_path: Optional[str] = None,
        now_fn=time.time,
        id_fn=None,
    ):
        self.config = config if config is not None else load_config()
        self.db_path = db_path or approval_db_path()
        self.now_fn = now_fn
        self.id_fn = id_fn or (lambda: secrets.token_urlsafe(REQUEST_ID_BYTES))
        self._initialized = False

    # -- SQLite plumbing -------------------------------------------------

    def _connect(self) -> sqlite3.Connection:
        directory = os.path.dirname(self.db_path)
        if directory:
            os.makedirs(directory, mode=0o700, exist_ok=True)
        conn = sqlite3.connect(self.db_path, timeout=10.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout = 10000")
        conn.execute("PRAGMA foreign_keys = ON")
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.execute("PRAGMA synchronous = FULL")
            conn.execute("PRAGMA trusted_schema = OFF")
            conn.execute("PRAGMA temp_store = MEMORY")
        except sqlite3.OperationalError:
            pass
        self._init_schema(conn)
        try:
            os.chmod(self.db_path, 0o600)
            for suffix in ("-wal", "-shm"):
                extra = self.db_path + suffix
                if os.path.exists(extra):
                    os.chmod(extra, 0o600)
        except OSError:
            pass
        return conn

    def _init_schema(self, conn: sqlite3.Connection) -> None:
        if self._initialized:
            return
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS requests (
                request_id TEXT PRIMARY KEY,
                tweet_id TEXT NOT NULL UNIQUE,
                event_uuid TEXT NOT NULL DEFAULT '',
                author_username TEXT NOT NULL,
                author_id TEXT NOT NULL DEFAULT '',
                conversation_id TEXT NOT NULL DEFAULT '',
                source_trigger TEXT NOT NULL DEFAULT 'x',
                untrusted_text TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                decision TEXT,
                reason TEXT,
                created_at REAL NOT NULL,
                expires_at REAL NOT NULL,
                delivered_at REAL,
                delivered_targets TEXT NOT NULL DEFAULT '',
                decided_at REAL,
                decided_platform TEXT,
                decided_user_id TEXT,
                decided_chat_id TEXT,
                dispatch_started_at REAL,
                dispatched_at REAL,
                message_id TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_requests_status_exp
                ON requests(status, expires_at);
            CREATE INDEX IF NOT EXISTS idx_requests_event_uuid
                ON requests(event_uuid);
            CREATE TABLE IF NOT EXISTS audit (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL,
                ts REAL NOT NULL,
                event TEXT NOT NULL,
                actor TEXT,
                detail TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_audit_request
                ON audit(request_id, id);
            """
        )
        self._initialized = True

    def _now(self, now: Optional[float]) -> float:
        return float(self.now_fn() if now is None else now)

    def _cfg(self, config: Optional[dict[str, Any]]) -> dict[str, Any]:
        return config if config is not None else self.config

    def _request_from_row(self, row: sqlite3.Row) -> dict[str, Any]:
        record = dict(row)
        record["text"] = record.get("untrusted_text", "")
        targets = record.get("delivered_targets") or ""
        record["delivered_targets"] = [t for t in str(targets).split(",") if t]
        return record

    def _audit(
        self,
        conn: sqlite3.Connection,
        request_id: str,
        event: str,
        now: float,
        *,
        actor: str = "",
        detail: str = "",
    ) -> None:
        conn.execute(
            "INSERT INTO audit(request_id, ts, event, actor, detail) VALUES (?, ?, ?, ?, ?)",
            (str(request_id or ""), float(now), str(event)[:64], str(actor)[:255], str(detail)[:512]),
        )

    def _prune(self, conn: sqlite3.Connection, cfg: dict[str, Any]) -> None:
        max_records = max(10, int(cfg.get("max_records") or DEFAULT_MAX_RECORDS))
        placeholders = ",".join("?" for _ in TERMINAL_STATUSES)
        terminal_count = conn.execute(
            f"SELECT COUNT(*) FROM requests WHERE status IN ({placeholders})",
            TERMINAL_STATUSES,
        ).fetchone()[0]
        extra = int(terminal_count) - max_records
        if extra > 0:
            rows = conn.execute(
                f"SELECT request_id FROM requests WHERE status IN ({placeholders}) "
                "ORDER BY created_at ASC, request_id ASC LIMIT ?",
                (*TERMINAL_STATUSES, extra),
            ).fetchall()
            if rows:
                conn.executemany(
                    "DELETE FROM requests WHERE request_id = ?",
                    [(row[0],) for row in rows],
                )
        max_audit = max(10, int(cfg.get("max_audit") or MAX_AUDIT_ROWS))
        row = conn.execute("SELECT MAX(id) AS max_id FROM audit").fetchone()
        max_id = int(row["max_id"] or 0) if row is not None else 0
        if max_id > max_audit:
            conn.execute("DELETE FROM audit WHERE id <= ?", (max_id - max_audit,))

    def _expire_locked(self, conn: sqlite3.Connection, now: float) -> int:
        rows = conn.execute(
            "SELECT request_id, status FROM requests "
            "WHERE status IN ('delivering','pending','approved') AND expires_at <= ?",
            (now,),
        ).fetchall()
        count = 0
        for row in rows:
            request_id = row["request_id"]
            old_status = row["status"]
            if old_status == "delivering":
                new_status, reason, event = "delivery_failed", "delivery_timeout", "delivery_failed"
            elif old_status == "approved":
                new_status, reason, event = "expired", "expired_before_dispatch", "expired"
            else:
                new_status, reason, event = "expired", "expired", "expired"
            conn.execute(
                "UPDATE requests SET status = ?, reason = ? WHERE request_id = ? AND status = ?",
                (new_status, reason, request_id, old_status),
            )
            self._audit(conn, request_id, event, now, detail=reason)
            count += 1
        return count

    # -- identity --------------------------------------------------------

    def authorized_actor(self, actor: Any, config: Optional[dict[str, Any]] = None) -> tuple[bool, Optional[dict[str, str]]]:
        return authorized_actor(actor, self._cfg(config))

    def is_operator_chat(self, platform: str, chat_id: str, config: Optional[dict[str, Any]] = None) -> bool:
        return is_operator_chat(platform, chat_id, self._cfg(config))

    # -- lifecycle -------------------------------------------------------

    def create_request(
        self,
        mention: dict[str, Any],
        config: Optional[dict[str, Any]] = None,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        cfg = self._cfg(config)
        if not cfg.get("enabled") or not cfg.get("valid", False):
            return {"ok": False, "error": "approval_disabled", "created": False}
        if not isinstance(mention, dict):
            return {"ok": False, "error": "invalid_mention", "created": False}
        tweet_id = _clean_value(mention.get("tweet_id") or mention.get("id"))
        author = _clean_value(mention.get("author_username") or mention.get("author"))
        if not tweet_id or not re.fullmatch(r"\d+", tweet_id):
            return {"ok": False, "error": "invalid_tweet_id", "created": False}
        if not author:
            return {"ok": False, "error": "missing_author", "created": False}
        author_l = author.lstrip("@").lower()
        if not re.fullmatch(r"[a-z0-9_]{1,15}", author_l):
            return {"ok": False, "error": "invalid_author", "created": False}
        event_uuid = _safe_token(mention.get("event_uuid"), 128)
        author_id = _safe_token(mention.get("author_id"), 64)
        conversation_id = _safe_token(
            mention.get("conversation_id") or tweet_id, 64
        )
        source_trigger = _safe_token(mention.get("source_trigger") or "x", 32) or "x"
        text = _safe_text(mention.get("text"), 2000)
        timestamp = self._now(now)
        ttl = int(cfg.get("ttl") or DEFAULT_TTL)
        expires_at = timestamp + ttl
        max_pending = max(1, int(cfg.get("max_pending") or DEFAULT_MAX_PENDING))
        request_id = ""
        for _ in range(5):
            candidate = str(self.id_fn() or "")
            if REQUEST_ID_RE.fullmatch(candidate):
                request_id = candidate
                break
        if not request_id:
            return {"ok": False, "error": "id_generation_failed", "created": False}

        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._expire_locked(conn, timestamp)
            duplicate = conn.execute(
                "SELECT * FROM requests WHERE tweet_id = ? "
                "OR (event_uuid != '' AND event_uuid = ? AND ? != '') "
                "ORDER BY created_at ASC LIMIT 1",
                (tweet_id, event_uuid, event_uuid),
            ).fetchone()
            if duplicate is not None:
                self._audit(conn, duplicate["request_id"], "duplicate_mention", timestamp, detail=tweet_id)
                conn.execute("COMMIT")
                return {
                    "ok": True,
                    "created": False,
                    "duplicate": True,
                    "request": self._request_from_row(duplicate),
                }
            active = conn.execute(
                "SELECT COUNT(*) FROM requests WHERE status IN "
                "('delivering','pending','approved','dispatching')"
            ).fetchone()[0]
            if int(active) >= max_pending:
                conn.execute("COMMIT")
                return {"ok": False, "error": "max_pending_reached", "created": False}
            conn.execute(
                "INSERT INTO requests("
                "request_id, tweet_id, event_uuid, author_username, author_id, "
                "conversation_id, source_trigger, untrusted_text, "
                "status, created_at, expires_at"
                ") VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'delivering', ?, ?)",
                (
                    request_id, tweet_id, event_uuid, author_l, author_id,
                    conversation_id, source_trigger, text,
                    timestamp, expires_at,
                ),
            )
            self._audit(conn, request_id, "created", timestamp, detail=f"tweet={tweet_id}")
            self._prune(conn, cfg)
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            conn.execute("COMMIT")
            return {
                "ok": True,
                "created": True,
                "request": self._request_from_row(row),
            }
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def mark_delivered(
        self,
        request_id: str,
        targets: list[str] | tuple[str, ...],
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        if not REQUEST_ID_RE.fullmatch(str(request_id or "")):
            return {"ok": False, "error": "malformed_request_id"}
        clean_targets = [
            _safe_token(target, 32)
            for target in (targets or ())
            if _safe_token(target, 32) in ("matrix", "telegram", "cli")
        ]
        if not clean_targets:
            return self.fail_delivery(request_id, "no_delivery_target", now=now)
        timestamp = self._now(now)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return {"ok": False, "error": "not_found"}
            if timestamp >= float(row["expires_at"]):
                conn.execute(
                    "UPDATE requests SET status = 'delivery_failed', reason = 'delivery_timeout' "
                    "WHERE request_id = ? AND status = 'delivering'",
                    (request_id,),
                )
                self._audit(conn, request_id, "delivery_failed", timestamp, detail="delivery_timeout")
                conn.execute("COMMIT")
                return {"ok": False, "error": "expired", "status": "delivery_failed"}
            if row["status"] != "delivering":
                conn.execute("COMMIT")
                return {
                    "ok": row["status"] == "pending",
                    "error": None if row["status"] == "pending" else "invalid_state",
                    "status": row["status"],
                    "request": self._request_from_row(row),
                }
            target_csv = ",".join(dict.fromkeys(clean_targets))
            conn.execute(
                "UPDATE requests SET status = 'pending', delivered_at = ?, delivered_targets = ? "
                "WHERE request_id = ? AND status = 'delivering'",
                (timestamp, target_csv, request_id),
            )
            self._audit(conn, request_id, "prompt_delivered", timestamp, detail=target_csv)
            self._prune(conn, self._cfg(None))
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            conn.execute("COMMIT")
            return {"ok": True, "status": "pending", "request": self._request_from_row(row)}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def fail_delivery(
        self,
        request_id: str,
        reason: str = "delivery_failed",
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        if not REQUEST_ID_RE.fullmatch(str(request_id or "")):
            return {"ok": False, "error": "malformed_request_id"}
        timestamp = self._now(now)
        reason_safe = _safe_token(reason, 128) or "delivery_failed"
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return {"ok": False, "error": "not_found"}
            if row["status"] != "delivering":
                conn.execute("COMMIT")
                return {"ok": False, "error": "invalid_state", "status": row["status"]}
            conn.execute(
                "UPDATE requests SET status = 'delivery_failed', reason = ? "
                "WHERE request_id = ? AND status = 'delivering'",
                (reason_safe, request_id),
            )
            self._audit(conn, request_id, "delivery_failed", timestamp, detail=reason_safe)
            self._prune(conn, self._cfg(None))
            conn.execute("COMMIT")
            return {"ok": True, "status": "delivery_failed"}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def decide(
        self,
        request_id: str,
        decision: str,
        actor: Any,
        config: Optional[dict[str, Any]] = None,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        cfg = self._cfg(config)
        action = str(decision or "").strip().lower()
        if action not in ("approve", "deny"):
            return {"ok": False, "error": "invalid_decision", "request_id": str(request_id or "")}
        if not REQUEST_ID_RE.fullmatch(str(request_id or "")):
            return {"ok": False, "error": "malformed_request_id", "request_id": str(request_id or "")}
        if not cfg.get("enabled") or not cfg.get("valid", False):
            return {"ok": False, "error": "approval_disabled", "request_id": request_id}
        ok_actor, normalized = authorized_actor(actor, cfg)
        if not ok_actor or normalized is None:
            return {"ok": False, "error": "unauthorized", "request_id": request_id}
        actor_label = f"{normalized['platform']}:{normalized['user_id']}:{normalized['chat_id']}"
        timestamp = self._now(now)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._expire_locked(conn, timestamp)
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return {"ok": False, "error": "not_found", "request_id": request_id}
            status = row["status"]
            stored_decision = row["decision"]
            if status == "delivering":
                conn.execute("COMMIT")
                return {
                    "ok": False,
                    "error": "not_ready",
                    "status": status,
                    "request_id": request_id,
                }
            if status == "pending":
                new_status = "approved" if action == "approve" else "denied"
                reason = None if action == "approve" else "operator_deny"
                conn.execute(
                    "UPDATE requests SET status = ?, decision = ?, reason = ?, decided_at = ?, "
                    "decided_platform = ?, decided_user_id = ?, decided_chat_id = ? "
                    "WHERE request_id = ? AND status = 'pending'",
                    (
                        new_status, action, reason, timestamp,
                        normalized["platform"], normalized["user_id"], normalized["chat_id"],
                        request_id,
                    ),
                )
                self._audit(
                    conn, request_id, "approved" if action == "approve" else "denied",
                    timestamp, actor=actor_label, detail=reason or "operator_approve",
                )
                self._prune(conn, cfg)
                row = conn.execute(
                    "SELECT * FROM requests WHERE request_id = ?", (request_id,)
                ).fetchone()
                conn.execute("COMMIT")
                return {
                    "ok": True,
                    "status": new_status,
                    "idempotent": False,
                    "request_id": request_id,
                    "request": self._request_from_row(row),
                }
            # Terminal / in-flight states: same recorded decision is idempotent,
            # a conflicting one is refused without changing state.
            decision_matches = (stored_decision == action) or (
                action == "approve" and status in ("approved", "dispatching", "dispatched", "failed")
            ) or (action == "deny" and status == "denied")
            if decision_matches and status in ("approved", "dispatching", "dispatched", "failed", "denied"):
                if status == "denied" and stored_decision == "approve":
                    conn.execute("COMMIT")
                    return {
                        "ok": False,
                        "error": "gate_rejected",
                        "status": status,
                        "idempotent": True,
                        "request_id": request_id,
                    }
                conn.execute("COMMIT")
                return {
                    "ok": True,
                    "status": status,
                    "idempotent": True,
                    "error": None,
                    "request_id": request_id,
                }
            conn.execute("COMMIT")
            return {
                "ok": False,
                "error": "already_decided" if status in ("approved", "denied", "dispatching", "dispatched", "failed") else status,
                "status": status,
                "idempotent": False,
                "request_id": request_id,
            }
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def claim_for_dispatch(
        self,
        request_id: str,
        config: Optional[dict[str, Any]] = None,
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        cfg = self._cfg(config)
        if not REQUEST_ID_RE.fullmatch(str(request_id or "")):
            return {"ok": False, "error": "malformed_request_id"}
        if not cfg.get("enabled") or not cfg.get("valid", False):
            return {"ok": False, "error": "approval_disabled"}
        timestamp = self._now(now)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            self._expire_locked(conn, timestamp)
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return {"ok": False, "error": "not_found"}
            if row["status"] != "approved":
                status = row["status"]
                conn.execute("COMMIT")
                return {
                    "ok": False,
                    "error": "expired" if status == "expired" else "not_available",
                    "status": status,
                    "request_id": request_id,
                }
            if timestamp >= float(row["expires_at"]):
                conn.execute(
                    "UPDATE requests SET status = 'expired', reason = 'expired_before_dispatch' "
                    "WHERE request_id = ? AND status = 'approved'",
                    (request_id,),
                )
                self._audit(conn, request_id, "expired", timestamp, detail="expired_before_dispatch")
                conn.execute("COMMIT")
                return {"ok": False, "error": "expired", "status": "expired", "request_id": request_id}
            conn.execute(
                "UPDATE requests SET status = 'dispatching', dispatch_started_at = ? "
                "WHERE request_id = ? AND status = 'approved'",
                (timestamp, request_id),
            )
            self._audit(conn, request_id, "dispatch_claimed", timestamp)
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            conn.execute("COMMIT")
            return {"ok": True, "status": "dispatching", "request": self._request_from_row(row)}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def finish_dispatch(
        self,
        request_id: str,
        outcome: str,
        reason: str = "",
        message_id: str = "",
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        if not REQUEST_ID_RE.fullmatch(str(request_id or "")):
            return {"ok": False, "error": "malformed_request_id"}
        status = str(outcome or "").strip().lower()
        if status not in ("dispatched", "failed", "denied"):
            return {"ok": False, "error": "invalid_outcome"}
        timestamp = self._now(now)
        reason_safe = _safe_token(reason, 160)
        message_safe = _safe_token(message_id, 128)
        event = {"dispatched": "dispatched", "failed": "dispatch_failed", "denied": "dispatch_gate_rejected"}[status]
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return {"ok": False, "error": "not_found"}
            if row["status"] != "dispatching":
                conn.execute("COMMIT")
                return {"ok": False, "error": "invalid_state", "status": row["status"]}
            conn.execute(
                "UPDATE requests SET status = ?, reason = ?, dispatched_at = ?, message_id = ? "
                "WHERE request_id = ? AND status = 'dispatching'",
                (status, reason_safe or None, timestamp if status == "dispatched" else None,
                 message_safe or None, request_id),
            )
            self._audit(
                conn, request_id, event, timestamp,
                detail=(reason_safe or status) + (f" message={message_safe}" if message_safe else ""),
            )
            self._prune(conn, self._cfg(None))
            conn.execute("COMMIT")
            return {"ok": True, "status": status, "request_id": request_id}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def cancel_approved(self, reason: str = "approval_disabled", now: Optional[float] = None) -> int:
        """Terminal deny approved requests when approval mode is disabled (global stop)."""
        timestamp = self._now(now)
        reason_safe = _safe_token(reason, 128) or "approval_disabled"
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            rows = conn.execute(
                "SELECT request_id FROM requests WHERE status = 'approved'"
            ).fetchall()
            count = 0
            for row in rows:
                request_id = row["request_id"]
                conn.execute(
                    "UPDATE requests SET status = 'denied', reason = ? "
                    "WHERE request_id = ? AND status = 'approved'",
                    (reason_safe, request_id),
                )
                self._audit(conn, request_id, "denied", timestamp, detail=reason_safe)
                count += 1
            if count:
                self._prune(conn, self._cfg(None))
            conn.execute("COMMIT")
            return count
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def record_send_outcome(
        self,
        tweet_id: str,
        success: bool,
        reason: str = "",
        message_id: str = "",
        now: Optional[float] = None,
    ) -> dict[str, Any]:
        """Record the eventual X send result for an approved mention."""
        tweet = str(tweet_id or "").strip()
        if not tweet:
            return {"ok": False, "error": "invalid_tweet_id"}
        timestamp = self._now(now)
        reason_safe = _safe_token(reason, 160)
        message_safe = _safe_token(message_id, 128)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT * FROM requests WHERE tweet_id = ?", (tweet,)
            ).fetchone()
            if row is None:
                conn.execute("COMMIT")
                return {"ok": False, "error": "not_found"}
            request_id = row["request_id"]
            status = row["status"]
            if status not in ("dispatching", "dispatched"):
                conn.execute("COMMIT")
                if status == "failed" and not success:
                    return {"ok": True, "status": "failed", "idempotent": True}
                return {"ok": False, "error": "invalid_state", "status": status}
            if success:
                conn.execute(
                    "UPDATE requests SET status = 'dispatched', reason = NULL, "
                    "dispatched_at = COALESCE(dispatched_at, ?), message_id = ? "
                    "WHERE request_id = ? AND status IN ('dispatching', 'dispatched')",
                    (timestamp, message_safe or None, request_id),
                )
                self._audit(
                    conn, request_id, "sent", timestamp,
                    detail=f"message={message_safe}" if message_safe else "sent",
                )
                new_status = "dispatched"
            else:
                conn.execute(
                    "UPDATE requests SET status = 'failed', reason = ? "
                    "WHERE request_id = ? AND status IN ('dispatching', 'dispatched')",
                    (reason_safe or "x_send_failed", request_id),
                )
                self._audit(
                    conn, request_id, "send_failed", timestamp,
                    detail=reason_safe or "x_send_failed",
                )
                new_status = "failed"
            conn.execute("COMMIT")
            return {"ok": True, "status": new_status, "request_id": request_id}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def expire_stale(self, now: Optional[float] = None) -> int:
        timestamp = self._now(now)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            count = self._expire_locked(conn, timestamp)
            self._prune(conn, self._cfg(None))
            conn.execute("COMMIT")
            return count
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    def recover(self, now: Optional[float] = None) -> dict[str, int]:
        """Fail closed for requests interrupted by a crash/restart."""
        timestamp = self._now(now)
        conn = self._connect()
        try:
            conn.execute("BEGIN IMMEDIATE")
            expired = self._expire_locked(conn, timestamp)
            rows = conn.execute(
                "SELECT request_id, status FROM requests WHERE status IN ('delivering','dispatching')"
            ).fetchall()
            failed = 0
            for row in rows:
                request_id = row["request_id"]
                if row["status"] == "delivering":
                    new_status, reason, event = "delivery_failed", "interrupted_delivery", "delivery_failed"
                else:
                    new_status, reason, event = "failed", "interrupted_dispatch", "dispatch_failed"
                conn.execute(
                    "UPDATE requests SET status = ?, reason = ? WHERE request_id = ? AND status = ?",
                    (new_status, reason, request_id, row["status"]),
                )
                self._audit(conn, request_id, event, timestamp, detail=reason)
                failed += 1
            self._prune(conn, self._cfg(None))
            conn.execute("COMMIT")
            return {"expired": expired, "failed": failed}
        except Exception:
            try:
                conn.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            conn.close()

    # -- reads -----------------------------------------------------------

    def get_request(self, request_id: str, now: Optional[float] = None) -> Optional[dict[str, Any]]:
        if not REQUEST_ID_RE.fullmatch(str(request_id or "")):
            return None
        self.expire_stale(now=now)
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM requests WHERE request_id = ?", (request_id,)
            ).fetchone()
            return self._request_from_row(row) if row is not None else None
        finally:
            conn.close()

    def find_by_tweet(self, tweet_id: str, now: Optional[float] = None) -> Optional[dict[str, Any]]:
        tweet = str(tweet_id or "").strip()
        if not tweet:
            return None
        self.expire_stale(now=now)
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM requests WHERE tweet_id = ?", (tweet,)
            ).fetchone()
            return self._request_from_row(row) if row is not None else None
        finally:
            conn.close()

    def list_requests(
        self,
        statuses: Optional[tuple[str, ...] | list[str]] = None,
        limit: int = 50,
        now: Optional[float] = None,
    ) -> list[dict[str, Any]]:
        self.expire_stale(now=now)
        conn = self._connect()
        try:
            if statuses:
                clean = [str(s) for s in statuses]
                placeholders = ",".join("?" for _ in clean)
                rows = conn.execute(
                    f"SELECT * FROM requests WHERE status IN ({placeholders}) "
                    "ORDER BY created_at ASC LIMIT ?",
                    (*clean, max(1, min(int(limit), 500))),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM requests ORDER BY created_at ASC LIMIT ?",
                    (max(1, min(int(limit), 500)),),
                ).fetchall()
            return [self._request_from_row(row) for row in rows]
        finally:
            conn.close()

    def list_pending(self, now: Optional[float] = None, limit: int = 50) -> list[dict[str, Any]]:
        return self.list_requests(("pending",), limit=limit, now=now)

    def list_approved(self, now: Optional[float] = None, limit: int = 50) -> list[dict[str, Any]]:
        return self.list_requests(("approved",), limit=limit, now=now)

    def audit_for(self, request_id: str, limit: int = 100) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM audit WHERE request_id = ? ORDER BY id ASC LIMIT ?",
                (str(request_id), max(1, min(int(limit), 1000))),
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()

    def audit_tail(self, limit: int = 100) -> list[dict[str, Any]]:
        conn = self._connect()
        try:
            rows = conn.execute(
                "SELECT * FROM (SELECT * FROM audit ORDER BY id DESC LIMIT ?) ORDER BY id ASC",
                (max(1, min(int(limit), 1000)),),
            ).fetchall()
            return [dict(row) for row in rows]
        finally:
            conn.close()


class ApprovalCoordinator:
    """Connects broker state to an async prompt-delivery function.

    ``deliver_fn`` has the channel-neutral signature
    ``async (channel, identity, request, prompt_text) -> {"ok": bool, "message_id"?: str, "error"?: str}``.
    Delivery failures are recorded as terminal ``delivery_failed`` (fail closed).
    """

    def __init__(
        self,
        broker: Optional[ApprovalBroker] = None,
        deliver_fn=None,
        config: Optional[dict[str, Any]] = None,
    ):
        self.config = config if config is not None else load_config()
        self.broker = broker or ApprovalBroker(config=self.config)
        self.deliver_fn = deliver_fn

    async def submit(self, mention: dict[str, Any], config: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        cfg = config if config is not None else self.config
        result = self.broker.create_request(mention, config=cfg)
        if not result.get("ok") or not result.get("created"):
            return result
        request = result["request"]
        delivered = await self.deliver(request, config=cfg)
        return {**delivered, "created": True, "request": delivered.get("request") or request}

    async def deliver(self, request: dict[str, Any], config: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        cfg = config if config is not None else self.config
        request_id = str(request.get("request_id") or "")
        prompt = format_prompt(request)
        targets = tuple(cfg.get("targets") or ())
        delivered: list[str] = []
        errors: list[str] = []
        if "cli" in targets and isinstance((cfg.get("identities") or {}).get("cli"), dict):
            # CLI has no push channel: the pending request is immediately
            # visible through `xbot_approval.py list/show` to the configured
            # local operating-system user identity.
            delivered.append("cli")
        for channel in targets:
            if channel == "cli":
                continue
            identity = (cfg.get("identities") or {}).get(channel)
            if not isinstance(identity, dict):
                errors.append(f"{channel}:missing_identity")
                continue
            if self.deliver_fn is None:
                errors.append(f"{channel}:no_transport")
                continue
            try:
                outcome = await self.deliver_fn(channel, identity, request, prompt)
            except Exception as exc:  # noqa: BLE001 - delivery failure is fail-closed
                outcome = {"ok": False, "error": f"{type(exc).__name__}"}
            if isinstance(outcome, dict) and outcome.get("ok"):
                delivered.append(channel)
            else:
                detail = "delivery_failed"
                if isinstance(outcome, dict) and outcome.get("error"):
                    detail = _redact_error(outcome.get("error"), 120) or detail
                errors.append(f"{channel}:{detail}")
        if delivered:
            marked = self.broker.mark_delivered(request_id, delivered)
            if marked.get("ok"):
                return {
                    "ok": True,
                    "request": marked.get("request") or request,
                    "delivered": delivered,
                    "delivery_errors": errors,
                }
            return {
                "ok": False,
                "request": marked.get("request") or request,
                "delivered": delivered,
                "delivery_errors": errors,
                "error": marked.get("error") or "mark_delivered_failed",
            }
        reason = ";".join(errors)[:160] or "no_delivery_target"
        self.broker.fail_delivery(request_id, reason=reason)
        return {
            "ok": False,
            "request": request,
            "delivered": [],
            "delivery_errors": errors,
            "error": "delivery_failed",
        }
