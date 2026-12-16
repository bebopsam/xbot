"""xbot_moderation: optional fail-closed moderation / SafetyGuard gate.

Default off (``XBOT_MODERATION_MODE=off``) preserves existing behavior with no
network calls and no state writes. Opt-in modes:

- ``local``: literal normalized blocklist phrases from
  ``XBOT_MODERATION_BLOCKLIST`` (comma-separated, <=100 phrases, <=128 chars
  each, <=32768 raw env chars) plus a bounded hash-only duplicate history.
- ``remote``: explicit operator-configured ``XBOT_MODERATION_URL`` (HTTPS only,
  no userinfo, no explicit port, public DNS-resolved addresses only, no
  redirects, no environment proxies, pinned validated IP with SNI/Host and peer
  check, total monotonic deadline, bounded response, strict
  ``{"flagged": bool}`` schema). Enabling remote mode discloses inbound mention
  text and outbound draft text to that third party; it must be an explicit
  operator consent decision. Dry-run previews skip remote inbound/outbound
  checks so neither mention text nor drafts are transmitted (local mode still
  applies; malformed remote config still fails closed).

Moderation settings are read from the **process environment only** at call
time (not parsed from ``~/.hermes/.env`` by this module); restart the gateway
after changing them.

Canonical blocked reason codes: ``blocklist``, ``duplicate``, ``remote_flagged``,
``remote_error``, ``config_error``. Moderation is advisory-to-the-operator but
fail-closed as a gate: it can only block, never widen allowlist/approval/gates.
No raw tweet/draft text, response bodies, headers, or secrets are logged.
"""
from __future__ import annotations

import contextlib
import hashlib
import http.client
import io
import ipaddress
import json
import logging
import math
import os
import select
import socket
import ssl
import sys
import tempfile
import threading
import time
import unicodedata
from urllib.parse import urlparse
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    ProxyHandler,
    Request,
    build_opener,
)

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_state

log = logging.getLogger("plugins.platforms.xbot.moderation")


def _user_agent() -> str:
    try:
        import xbot_xapi

        return str(xbot_xapi.USER_AGENT)
    except Exception:  # noqa: BLE001 - header only; never fail the gate
        return "hermes-xbot"


MODE_OFF = "off"
MODE_LOCAL = "local"
MODE_REMOTE = "remote"
VALID_MODES = frozenset({MODE_OFF, MODE_LOCAL, MODE_REMOTE})

ALLOWED = "allowed"
REASON_BLOCKLIST = "blocklist"
REASON_DUPLICATE = "duplicate"
REASON_REMOTE_FLAGGED = "remote_flagged"
REASON_REMOTE_ERROR = "remote_error"
REASON_CONFIG_ERROR = "config_error"
BLOCKED_REASONS = frozenset(
    {
        REASON_BLOCKLIST,
        REASON_DUPLICATE,
        REASON_REMOTE_FLAGGED,
        REASON_REMOTE_ERROR,
        REASON_CONFIG_ERROR,
    }
)

MAX_BLOCKLIST_PHRASES = 100
MAX_PHRASE_CHARS = 128
MAX_BLOCKLIST_ENV_CHARS = 32768
MAX_DUPLICATE_HASHES = 100
DEFAULT_TIMEOUT_SECONDS = 5.0
MIN_TIMEOUT_SECONDS = 1.0
MAX_TIMEOUT_SECONDS = 15.0
MAX_REMOTE_TEXT_CHARS = 4096
MAX_RESPONSE_BYTES = 8192
MAX_URL_CHARS = 2048
MAX_HASH_STORE_BYTES = 16384
HASH_STORE_VERSION = 1
MAX_CYCLE_CACHE = 256

# Default-ignorable / combining marks that can be inserted into a word or
# phrase without changing its visual reading (category Mn/Me are stripped
# dynamically as well; these explicit ranges cover unassigned/default-ignorable
# code points and variation selectors even across Python Unicode versions).
_DEFAULT_IGNORABLE_RANGES = (
    (0x00AD, 0x00AD),
    (0x034F, 0x034F),
    (0x061C, 0x061C),
    (0x115F, 0x1160),
    (0x17B4, 0x17B5),
    (0x180B, 0x180F),
    (0x200B, 0x200F),
    (0x202A, 0x202E),
    (0x2060, 0x206F),
    (0xFE00, 0xFE0F),
    (0xFEFF, 0xFEFF),
    (0xFFF0, 0xFFF8),
    (0x1BCA0, 0x1BCA3),
    (0x1D173, 0x1D17A),
    (0xE0000, 0xE0FFF),
)

_ASCII_WHITESPACE_CONTROLS = frozenset("\t\n\r")
_CYCLE_LOCAL = threading.local()


class _ConfigError(Exception):
    pass


class _RemoteError(Exception):
    pass


def _result(mode, reason):
    blocked = reason != ALLOWED
    return {
        "allowed": not blocked,
        "blocked": blocked,
        "reason": reason,
        "mode": mode,
    }


def _ok(mode):
    return _result(mode, ALLOWED)


def _blocked(mode, reason):
    if reason not in BLOCKED_REASONS:
        reason = REASON_CONFIG_ERROR
    log.warning("xbot moderation blocked: reason=%s mode=%s", reason, mode)
    return _result(mode, reason)


def _is_default_ignorable(char: str) -> bool:
    code = ord(char)
    for start, end in _DEFAULT_IGNORABLE_RANGES:
        if start <= code <= end:
            return True
    try:
        category = unicodedata.category(char)
    except Exception:
        category = ""
    return category in ("Cc", "Cf", "Cs", "Mn", "Me", "Zl", "Zp")


def _normalize_pass(value: str) -> str:
    value = unicodedata.normalize("NFKC", value)
    # Canonical decompose so precomposed accented characters expose their
    # Mn/Me marks for stripping (for example s + combining acute -> "s").
    value = unicodedata.normalize("NFD", value).casefold()
    out = []
    for char in value:
        category = unicodedata.category(char)
        if category in ("Cc", "Cf", "Cs"):
            # Deliberate ASCII policy: tab/LF/CR separate words; every other
            # control, format, or surrogate code point is stripped before
            # whitespace mapping so inserted controls cannot hide a phrase.
            if char in _ASCII_WHITESPACE_CONTROLS:
                out.append(" ")
            continue
        if char.isspace():
            out.append(" ")
            continue
        if _is_default_ignorable(char):
            continue
        out.append(char)
    return unicodedata.normalize("NFC", "".join(out))


def normalize_text(text) -> str:
    """Repeat NFKC+casefold then strip controls/combining/ignorables.

    Strips Mn/Me (combining marks, variation selectors, CGJ), Cc/Cf/Cs,
    bidi/zero-width/default-ignorable code points, then repeats normalization
    to catch marks exposed by casefold/decomposition before collapsing
    whitespace.
    """
    if text is None:
        return ""
    if not isinstance(text, str):
        text = str(text)
    value = text
    for _ in range(3):
        updated = _normalize_pass(value)
        if updated == value:
            break
        value = updated
    return " ".join(value.split())


def _parse_mode():
    raw = os.environ.get("XBOT_MODERATION_MODE")
    if raw is None or not str(raw).strip():
        return MODE_OFF
    mode = str(raw).strip().lower()
    if mode not in VALID_MODES:
        raise _ConfigError("invalid moderation mode")
    return mode


def _load_blocklist():
    raw = os.environ.get("XBOT_MODERATION_BLOCKLIST", "")
    if not isinstance(raw, str):
        raise _ConfigError("invalid blocklist")
    if len(raw) > MAX_BLOCKLIST_ENV_CHARS:
        raise _ConfigError("blocklist too large")
    parts = raw.split(",")
    entries = [part.strip() for part in parts if part.strip()]
    if len(entries) > MAX_BLOCKLIST_PHRASES:
        raise _ConfigError("too many blocklist phrases")
    phrases = []
    for entry in entries:
        if len(entry) > MAX_PHRASE_CHARS:
            raise _ConfigError("blocklist phrase too long")
        normalized = normalize_text(entry)
        if len(normalized) > MAX_PHRASE_CHARS:
            raise _ConfigError("normalized blocklist phrase too long")
        if normalized:
            phrases.append(normalized)
    if not phrases:
        raise _ConfigError("empty blocklist")
    return tuple(phrases)


def _parse_remote_url(raw):
    value = "" if raw is None else str(raw).strip()
    if not value or len(value) > MAX_URL_CHARS:
        raise _ConfigError("invalid moderation URL")
    for char in value:
        code = ord(char)
        if (
            char.isspace()
            or code < 0x21
            or code == 0x7F
            or 0x80 <= code <= 0x9F
            or char == "\\"
        ):
            raise _ConfigError("invalid moderation URL characters")
    try:
        parsed = urlparse(value)
        if parsed.scheme.lower() != "https":
            raise _ConfigError("moderation URL must be https")
        if (
            parsed.username is not None
            or parsed.password is not None
            or "@" in parsed.netloc
        ):
            raise _ConfigError("moderation URL userinfo not allowed")
        host = (parsed.hostname or "").strip().lower()
        netloc = parsed.netloc
        if netloc.endswith(":"):
            raise _ConfigError("moderation URL port invalid")
        try:
            port = parsed.port
        except ValueError as exc:
            raise _ConfigError("moderation URL port invalid") from exc
        if port is not None:
            raise _ConfigError("moderation URL explicit port not allowed")
    except ValueError as exc:
        raise _ConfigError("moderation URL invalid") from exc
    if host.endswith("."):
        host = host[:-1]
    if not host or not host.isascii():
        raise _ConfigError("moderation URL host invalid")
    if any(char in host for char in ("/", "?", "#", "@", "\\", "%")):
        raise _ConfigError("moderation URL host invalid")
    if ":" in host:
        try:
            ipaddress.ip_address(host)
        except ValueError as exc:
            raise _ConfigError("moderation URL host invalid") from exc
    return value, host, netloc


def _parse_timeout():
    raw = os.environ.get("XBOT_MODERATION_TIMEOUT_SECONDS")
    if raw is None or not str(raw).strip():
        return DEFAULT_TIMEOUT_SECONDS
    text = str(raw).strip()
    if text.lower() in (
        "nan",
        "+nan",
        "-nan",
        "inf",
        "+inf",
        "-inf",
        "infinity",
        "+infinity",
        "-infinity",
    ):
        raise _ConfigError("invalid moderation timeout")
    try:
        value = float(text)
    except (TypeError, ValueError) as exc:
        raise _ConfigError("invalid moderation timeout") from exc
    if not math.isfinite(value):
        raise _ConfigError("invalid moderation timeout")
    if value < MIN_TIMEOUT_SECONDS or value > MAX_TIMEOUT_SECONDS:
        raise _ConfigError("moderation timeout out of bounds")
    return value


def _load_remote_config():
    url, host, netloc = _parse_remote_url(os.environ.get("XBOT_MODERATION_URL"))
    return url, host, netloc, _parse_timeout()


def _validate_mode_config(mode):
    if mode == MODE_LOCAL:
        _load_blocklist()
    elif mode == MODE_REMOTE:
        _load_remote_config()


def _store_path(profile_home=None) -> str:
    return os.path.join(xbot_state.state_dir(profile_home), "moderation_state.json")


def _reject_duplicate_json_keys(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ValueError("duplicate json key")
        out[key] = value
    return out


def _load_hashes(profile_home=None):
    path = _store_path(profile_home)
    try:
        with open(path, "r", encoding="utf-8") as fh:
            raw = fh.read(MAX_HASH_STORE_BYTES + 1)
    except FileNotFoundError:
        return []
    except (OSError, UnicodeError) as exc:
        raise _ConfigError("moderation state unreadable") from exc
    if len(raw) > MAX_HASH_STORE_BYTES:
        raise _ConfigError("moderation state too large")
    try:
        data = json.loads(raw, object_pairs_hook=_reject_duplicate_json_keys)
    except Exception as exc:  # noqa: BLE001 - malformed state fails closed
        raise _ConfigError("moderation state corrupt") from exc
    if not isinstance(data, dict) or set(data.keys()) != {"version", "hashes"}:
        raise _ConfigError("moderation state corrupt")
    if type(data.get("version")) is not int or data.get("version") != HASH_STORE_VERSION:
        raise _ConfigError("moderation state corrupt")
    hashes = data.get("hashes")
    if not isinstance(hashes, list) or len(hashes) > MAX_DUPLICATE_HASHES:
        raise _ConfigError("moderation state corrupt")
    for item in hashes:
        if (
            not isinstance(item, str)
            or len(item) != 64
            or any(char not in "0123456789abcdef" for char in item)
        ):
            raise _ConfigError("moderation state corrupt")
    return list(hashes)


def _write_hashes(hashes, profile_home=None) -> None:
    directory = xbot_state.ensure_state_dir(profile_home)
    payload = {
        "version": HASH_STORE_VERSION,
        "hashes": list(hashes)[-MAX_DUPLICATE_HASHES:],
    }
    fd, tmp = tempfile.mkstemp(dir=directory, suffix=".tmp")
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, sort_keys=True)
        os.replace(tmp, _store_path(profile_home))
    finally:
        if os.path.exists(tmp):
            try:
                os.remove(tmp)
            except OSError:
                pass


def _is_duplicate(text, profile_home=None) -> bool:
    normalized = normalize_text(text)
    if not normalized:
        return False
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
    return digest in _load_hashes(profile_home)


def record_posted_outbound(text, *, profile_home=None) -> bool:
    """Record a SHA-256 hash of a confirmed successfully posted outbound text.

    Off mode never writes state. Full mode configuration is validated first;
    invalid/malformed config never writes. Corrupt/unwritable state fails closed
    (no overwrite) and returns False; callers may log only canonical reasons.
    """
    try:
        mode = _parse_mode()
    except _ConfigError:
        return False
    if mode == MODE_OFF:
        return False
    try:
        _validate_mode_config(mode)
    except _ConfigError:
        log.warning(
            "xbot moderation hash record failed: reason=%s mode=%s",
            REASON_CONFIG_ERROR,
            mode,
        )
        return False
    normalized = normalize_text(text)
    if not normalized:
        return False
    digest = hashlib.sha256(normalized.encode("utf-8")).hexdigest()
    try:
        with xbot_state.exclusive(profile_home):
            hashes = _load_hashes(profile_home)
            if digest in hashes:
                return True
            hashes.append(digest)
            _write_hashes(hashes[-MAX_DUPLICATE_HASHES:], profile_home)
        return True
    except Exception:  # noqa: BLE001 - state failure is logged canonically
        log.warning(
            "xbot moderation hash record failed: reason=%s mode=%s",
            REASON_CONFIG_ERROR,
            mode,
        )
        return False


def _canonical_ip(address):
    raw = str(address or "").strip()
    if "%" in raw:
        raw = raw.split("%", 1)[0]
    ip = ipaddress.ip_address(raw)
    mapped = getattr(ip, "ipv4_mapped", None)
    if mapped is not None:
        ip = mapped
    return ip


def _is_disallowed_address(address) -> bool:
    try:
        ip = _canonical_ip(address)
    except ValueError:
        return True
    if (
        ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_unspecified
        or ip.is_reserved
        or getattr(ip, "is_site_local", False)
        or not ip.is_global
    ):
        return True
    return False


def _resolve_remote_host(host):
    try:
        infos = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
    except Exception as exc:  # noqa: BLE001 - resolution failure fails closed
        raise _RemoteError("dns resolution failed") from exc
    addresses = []
    for info in infos or []:
        try:
            address = str(info[4][0])
        except Exception as exc:  # noqa: BLE001 - malformed resolver result
            raise _RemoteError("dns result malformed") from exc
        if _is_disallowed_address(address):
            raise _RemoteError("address not allowed")
        addresses.append(address)
    if not addresses:
        raise _RemoteError("dns returned no addresses")
    return addresses


def _resolve_remote_host_with_deadline(host, deadline):
    result = {}
    done = threading.Event()

    def _worker():
        try:
            result["value"] = _resolve_remote_host(host)
        except BaseException as exc:  # noqa: BLE001 - propagated to caller thread
            result["error"] = exc
        finally:
            done.set()

    thread = threading.Thread(target=_worker, name="xbot-moderation-dns", daemon=True)
    thread.start()
    remaining = deadline - time.monotonic()
    if remaining <= 0 or not done.wait(remaining):
        raise _RemoteError("dns deadline exceeded")
    if "error" in result:
        exc = result["error"]
        if isinstance(exc, _RemoteError):
            raise exc
        raise _RemoteError("dns resolution failed")
    value = result.get("value")
    if not value:
        raise _RemoteError("dns returned no addresses")
    return value


class _NoRedirectHandler(HTTPRedirectHandler):
    max_redirections = 0
    max_repeats = 0

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class _DeadlineSocketAdapter:
    """Wrap a socket so every send/recv respects one monotonic deadline."""

    def __init__(self, sock, deadline):
        self._sock = sock
        self._deadline = deadline

    def _arm(self):
        remaining = self._deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("moderation request deadline exceeded")
        self._sock.settimeout(remaining)

    def recv(self, size):
        self._arm()
        return self._sock.recv(size)

    def recv_into(self, buf, n=0):
        self._arm()
        if n:
            return self._sock.recv_into(buf, n)
        return self._sock.recv_into(buf)

    def send(self, data, flags=0):
        self._arm()
        return self._sock.send(data, flags)

    def sendall(self, data, flags=0):
        self._arm()
        return self._sock.sendall(data, flags)

    def makefile(self, mode="r", buffering=None, *args, **kwargs):
        raw = socket.SocketIO(self, "rb" if "b" in mode else "r")
        self._sock._io_refs += 1
        if buffering is None:
            buffering = -1
        if buffering < 0:
            buffering = io.DEFAULT_BUFFER_SIZE
        if buffering == 0:
            return raw
        return io.BufferedReader(raw, buffering)

    def close(self):
        return self._sock.close()

    def __getattr__(self, name):
        return getattr(self._sock, name)


def _wrap_socket_with_deadline(context, sock, server_hostname, deadline):
    """TLS-wrap ``sock`` while enforcing one total monotonic deadline.

    Real SSLContext handshakes run nonblocking with select() bounded by the
    remaining deadline so a peer trickling handshake bytes cannot extend the
    total timeout. Non-SSLContext test fakes keep the simple wrap signature.
    """
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise TimeoutError("moderation request deadline exceeded")
    sock.settimeout(remaining)
    if not isinstance(context, ssl.SSLContext):
        # Test fakes / custom contexts: hand them a socket whose recv/send arms
        # the remaining monotonic deadline on every call.
        return context.wrap_socket(
            _DeadlineSocketAdapter(sock, deadline),
            server_hostname=server_hostname,
        )
    wrapped = context.wrap_socket(
        sock, server_hostname=server_hostname, do_handshake_on_connect=False
    )
    try:
        wrapped.setblocking(False)
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("moderation request deadline exceeded")
            try:
                wrapped.do_handshake()
                break
            except ssl.SSLWantReadError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("moderation request deadline exceeded")
                readable, _, _ = select.select([wrapped], [], [], remaining)
                if not readable:
                    raise TimeoutError("moderation request deadline exceeded")
            except ssl.SSLWantWriteError:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError("moderation request deadline exceeded")
                _, writable, _ = select.select([], [wrapped], [], remaining)
                if not writable:
                    raise TimeoutError("moderation request deadline exceeded")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("moderation request deadline exceeded")
        wrapped.settimeout(remaining)
        return wrapped
    except BaseException:
        try:
            wrapped.close()
        except Exception:  # noqa: BLE001 - keep original failure
            pass
        raise


class _PinnedHTTPSConnection(http.client.HTTPSConnection):
    """HTTPS connection to a pre-validated IP with Host/SNI and peer check."""

    def __init__(
        self,
        host,
        *,
        pinned_ip,
        allowed_ips,
        server_hostname,
        deadline,
        **kwargs,
    ):
        super().__init__(host, **kwargs)
        self._xbot_pinned_ip = str(pinned_ip)
        self._xbot_allowed_ips = {
            _canonical_ip(item) for item in allowed_ips
        }
        self._xbot_server_hostname = server_hostname
        self._xbot_deadline = float(deadline)

    def connect(self):
        if self._tunnel_host:
            raise ssl.SSLError("proxy tunnel not allowed")
        remaining = self._xbot_deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("moderation request deadline exceeded")
        sock = socket.create_connection(
            (self._xbot_pinned_ip, self.port),
            timeout=remaining,
            source_address=self.source_address,
        )
        wrapped = None
        try:
            peer = sock.getpeername()
            peer_ip = peer[0] if isinstance(peer, tuple) and peer else ""
            canonical_peer = _canonical_ip(peer_ip)
            if (
                canonical_peer not in self._xbot_allowed_ips
                or _is_disallowed_address(str(canonical_peer))
            ):
                raise ssl.SSLError("pinned peer address mismatch")
            remaining = self._xbot_deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("moderation request deadline exceeded")
            wrapped = _wrap_socket_with_deadline(
                self._context, sock, self._xbot_server_hostname, self._xbot_deadline
            )
        except Exception:
            for item in (wrapped, sock):
                if item is None:
                    continue
                try:
                    item.close()
                except Exception:  # noqa: BLE001 - keep original failure
                    pass
            raise
        self.sock = _DeadlineSocketAdapter(wrapped, self._xbot_deadline)


class _PinnedHTTPSHandler(HTTPSHandler):
    def __init__(self, *, pinned_ip, allowed_ips, server_hostname, deadline):
        super().__init__()
        self._pinned_ip = str(pinned_ip)
        self._allowed_ips = tuple(allowed_ips)
        self._server_hostname = server_hostname
        self._deadline = float(deadline)

    def https_open(self, req):
        def _connection(host, **kwargs):
            return _PinnedHTTPSConnection(
                host,
                pinned_ip=self._pinned_ip,
                allowed_ips=self._allowed_ips,
                server_hostname=self._server_hostname,
                deadline=self._deadline,
                **kwargs,
            )

        return self.do_open(_connection, req, context=self._context)


def _build_opener(pinned_ip, allowed_ips, server_hostname, deadline):
    handler = _PinnedHTTPSHandler(
        pinned_ip=pinned_ip,
        allowed_ips=allowed_ips,
        server_hostname=server_hostname,
        deadline=deadline,
    )
    return build_opener(ProxyHandler({}), _NoRedirectHandler(), handler)


def _open_request(req, timeout):
    pinned_ip = getattr(req, "_xbot_pinned_ip", None)
    allowed_ips = getattr(req, "_xbot_allowed_ips", None)
    server_hostname = getattr(req, "_xbot_server_hostname", None)
    deadline = getattr(req, "_xbot_deadline", None)
    if not (
        pinned_ip
        and allowed_ips
        and server_hostname
        and isinstance(deadline, (int, float))
    ):
        raise _RemoteError("missing pinned target")
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise _RemoteError("request deadline exceeded")
    opener = _build_opener(
        pinned_ip, allowed_ips, server_hostname, deadline
    )
    return opener.open(req, timeout=remaining)


def _read_limited_response(response, deadline=None) -> bytes:
    chunks = []
    total = 0
    while True:
        if deadline is not None and time.monotonic() >= deadline:
            raise _RemoteError("response deadline exceeded")
        chunk = response.read(min(4096, MAX_RESPONSE_BYTES + 1 - total))
        if deadline is not None and time.monotonic() >= deadline:
            raise _RemoteError("response deadline exceeded")
        if not chunk:
            break
        if isinstance(chunk, str):
            chunk = chunk.encode("utf-8")
        chunks.append(chunk)
        total += len(chunk)
        if total > MAX_RESPONSE_BYTES:
            raise _RemoteError("response too large")
    return b"".join(chunks)


def _response_status(response):
    status = getattr(response, "status", None)
    if status is None:
        getcode = getattr(response, "getcode", None)
        if callable(getcode):
            try:
                status = getcode()
            except Exception:  # noqa: BLE001
                status = None
    if status is None:
        raise _RemoteError("missing response status")
    try:
        return int(str(status))
    except (TypeError, ValueError) as exc:
        raise _RemoteError("invalid response status") from exc


def _remote_check(text, url, host, netloc, timeout):
    deadline = time.monotonic() + timeout
    if text is None:
        payload_text = ""
    elif isinstance(text, str):
        payload_text = text
    else:
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    if len(payload_text) > MAX_REMOTE_TEXT_CHARS:
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    try:
        payload_text.encode("utf-8")
        body = json.dumps(
            {"text": payload_text}, ensure_ascii=False, separators=(",", ":")
        ).encode("utf-8")
    except (UnicodeEncodeError, ValueError, TypeError):
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    try:
        addresses = _resolve_remote_host_with_deadline(host, deadline)
    except _RemoteError:
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    if not addresses or any(_is_disallowed_address(item) for item in addresses):
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    if time.monotonic() >= deadline:
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    req = Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "User-Agent": _user_agent(),
            "Host": netloc,
        },
    )
    req._xbot_pinned_ip = addresses[0]
    req._xbot_allowed_ips = tuple(addresses)
    req._xbot_server_hostname = host
    req._xbot_deadline = deadline
    try:
        response = _open_request(req, timeout)
        try:
            status = _response_status(response)
            if status < 200 or status >= 300:
                raise _RemoteError("non-2xx response")
            geturl = getattr(response, "geturl", None)
            if not callable(geturl):
                raise _RemoteError("missing final URL")
            final_url = geturl()
            if not isinstance(final_url, str) or not final_url.strip():
                raise _RemoteError("missing final URL")
            if final_url != url:
                raise _RemoteError("redirect not allowed")
            raw = _read_limited_response(response, deadline)
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                try:
                    close()
                except Exception:  # noqa: BLE001 - keep the gate result
                    pass
    except Exception:  # noqa: BLE001 - timeout/network/redirect/HTTP errors fail closed
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    if time.monotonic() >= deadline:
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    try:
        parsed = json.loads(
            raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_json_keys
        )
    except Exception:  # noqa: BLE001 - malformed JSON fails closed
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    if (
        not isinstance(parsed, dict)
        or set(parsed.keys()) != {"flagged"}
        or type(parsed.get("flagged")) is not bool
    ):
        return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    if parsed["flagged"]:
        return _blocked(MODE_REMOTE, REASON_REMOTE_FLAGGED)
    return _ok(MODE_REMOTE)


def _evaluate(text, mode, *, direction, profile_home=None):
    if mode == MODE_LOCAL:
        try:
            phrases = _load_blocklist()
        except _ConfigError:
            return _blocked(MODE_LOCAL, REASON_CONFIG_ERROR)
        normalized = normalize_text(text)
        if any(phrase in normalized for phrase in phrases):
            return _blocked(MODE_LOCAL, REASON_BLOCKLIST)
        if direction == "outbound":
            try:
                if _is_duplicate(text, profile_home):
                    return _blocked(MODE_LOCAL, REASON_DUPLICATE)
            except _ConfigError:
                return _blocked(MODE_LOCAL, REASON_CONFIG_ERROR)
        return _ok(MODE_LOCAL)
    if mode == MODE_REMOTE:
        try:
            url, host, netloc, timeout = _load_remote_config()
        except _ConfigError:
            return _blocked(MODE_REMOTE, REASON_CONFIG_ERROR)
        if direction == "outbound":
            try:
                if _is_duplicate(text, profile_home):
                    return _blocked(MODE_REMOTE, REASON_DUPLICATE)
            except _ConfigError:
                return _blocked(MODE_REMOTE, REASON_CONFIG_ERROR)
        try:
            return _remote_check(text, url, host, netloc, timeout)
        except _RemoteError:
            return _blocked(MODE_REMOTE, REASON_REMOTE_ERROR)
    return _blocked(mode, REASON_CONFIG_ERROR)


@contextlib.contextmanager
def inbound_cycle_cache():
    """Cache inbound moderation results for one poll/stream/event cycle."""
    previous = getattr(_CYCLE_LOCAL, "cache", None)
    _CYCLE_LOCAL.cache = {}
    try:
        yield
    finally:
        _CYCLE_LOCAL.cache = previous


def moderate_inbound(text, *, profile_home=None, dry_run=False):
    """Moderate an inbound mention text before drafting or approval creation.

    In dry-run (preview) mode, remote moderation is skipped so previews never
    transmit inbound mention text to the third-party endpoint; remote config is
    still validated fail-closed. Local mode still applies (no network).
    """
    try:
        mode = _parse_mode()
    except _ConfigError:
        return _blocked("invalid", REASON_CONFIG_ERROR)
    if mode == MODE_OFF:
        return _ok(MODE_OFF)
    if dry_run and mode == MODE_REMOTE:
        try:
            _load_remote_config()
        except _ConfigError:
            return _blocked(MODE_REMOTE, REASON_CONFIG_ERROR)
        return _ok(MODE_REMOTE)
    cache = getattr(_CYCLE_LOCAL, "cache", None)
    key = None
    if isinstance(cache, dict):
        key = (
            mode,
            str(profile_home or ""),
            text if isinstance(text, str) else repr(text),
        )
        if key in cache:
            return dict(cache[key])
    result = _evaluate(text, mode, direction="inbound", profile_home=profile_home)
    if isinstance(cache, dict) and key is not None and len(cache) < MAX_CYCLE_CACHE:
        cache[key] = dict(result)
    return result


def moderate_inbound_for_config(text, cfg, *, profile_home=None):
    """Inbound moderation honoring the config's dry-run remote-skip contract."""
    dry_run = bool(cfg.get("dry_run")) if isinstance(cfg, dict) else False
    return moderate_inbound(text, profile_home=profile_home, dry_run=dry_run)


def moderate_outbound(text, *, profile_home=None):
    """Moderate an outbound draft (blocklist/remote plus duplicate history)."""
    try:
        mode = _parse_mode()
    except _ConfigError:
        return _blocked("invalid", REASON_CONFIG_ERROR)
    if mode == MODE_OFF:
        return _ok(MODE_OFF)
    return _evaluate(text, mode, direction="outbound", profile_home=profile_home)


def status() -> dict:
    """Safe diagnostics for xbot_doctor: no raw phrases, URL, or secrets."""
    try:
        mode = _parse_mode()
    except _ConfigError:
        return {"mode": "invalid", "configured": False, "error": REASON_CONFIG_ERROR}
    out = {"mode": mode, "configured": True}
    if mode == MODE_LOCAL:
        try:
            out["blocklist_phrases"] = len(_load_blocklist())
        except _ConfigError:
            out["configured"] = False
            out["error"] = REASON_CONFIG_ERROR
    elif mode == MODE_REMOTE:
        try:
            _url, _host, _netloc, timeout = _load_remote_config()
            out["timeout_seconds"] = timeout
            out["url_configured"] = True
        except _ConfigError:
            out["configured"] = False
            out["url_configured"] = False
            out["error"] = REASON_CONFIG_ERROR
    return out
