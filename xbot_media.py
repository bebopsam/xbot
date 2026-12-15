"""Safe, bounded media fetching for X CDN URLs.

Only official X media hosts over HTTPS on the default port are allowed.
Redirects are revalidated before following, responses are read with a hard
byte cap, and no automatic decompression is requested.
"""
from __future__ import annotations

from urllib.error import URLError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener

ALLOWED_MEDIA_HOSTS = frozenset({"pbs.twimg.com", "video.twimg.com"})
MAX_REDIRECTS = 3


def _contains_unsafe_chars(value: str) -> bool:
    for ch in value:
        code = ord(ch)
        if ch.isspace() or code < 0x21 or code == 0x7F or 0x80 <= code <= 0x9F:
            return True
    return False


def validate_media_url(url) -> str:
    raw = str(url or "")
    if _contains_unsafe_chars(raw):
        raise ValueError("media URL contains whitespace or control characters")
    parsed = urlparse(raw)
    if parsed.scheme.lower() != "https":
        raise ValueError("media URL scheme not allowed")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("media URL userinfo not allowed")
    host = (parsed.hostname or "").lower().rstrip(".")
    if host not in ALLOWED_MEDIA_HOSTS:
        raise ValueError("media host not allowed")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError("media port invalid") from exc
    if port not in (None, 443):
        raise ValueError("media port not allowed")
    return raw


class _SafeRedirectHandler(HTTPRedirectHandler):
    max_redirections = MAX_REDIRECTS
    max_repeats = MAX_REDIRECTS

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        try:
            validate_media_url(newurl)
        except ValueError as exc:
            raise URLError(f"redirect not allowed: {exc}") from exc
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def open_media_request(req: Request, *, timeout: float = 20):
    """Open an already-built media Request with validated redirects."""
    validate_media_url(req.full_url)
    opener = build_opener(_SafeRedirectHandler)
    response = opener.open(req, timeout=timeout)
    try:
        final_url = response.geturl() if hasattr(response, "geturl") else req.full_url
        validate_media_url(final_url)
    except Exception:
        try:
            response.close()
        except Exception:  # noqa: BLE001 - keep the validation error
            pass
        raise
    return response


def read_limited(response, max_bytes: int) -> bytes:
    """Read at most max_bytes; reject larger responses without unbounded reads."""
    limit = max(0, int(max_bytes))
    chunks = []
    remaining = limit + 1
    while remaining > 0:
        chunk = response.read(min(65536, remaining))
        if not chunk:
            break
        chunks.append(chunk)
        remaining -= len(chunk)
    data = b"".join(chunks)
    if len(data) > limit:
        raise RuntimeError("media too large")
    return data


def media_request(url, *, user_agent: str) -> Request:
    safe_url = validate_media_url(url)
    return Request(
        safe_url,
        headers={
            "User-Agent": user_agent,
            "Accept-Encoding": "identity",
        },
        method="GET",
    )
