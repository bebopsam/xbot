"""Safe, bounded media fetching and profile-scoped media cache management.

Only official X media hosts over HTTPS on the default port are allowed.
Redirects are revalidated before following, responses are read with a hard
byte cap, and no automatic decompression is requested.

Cache operations are directory-fd relative with O_NOFOLLOW/O_DIRECTORY on every
component; file writes use exclusive temporary files and atomic rename so leaf
symlinks are replaced rather than followed.
"""
from __future__ import annotations

import argparse
import contextlib
import errno
import fcntl
import json
import os
import re
import secrets
import stat
import sys
import time
from urllib.error import URLError
from urllib.parse import urlparse
from urllib.request import HTTPRedirectHandler, Request, build_opener

ALLOWED_MEDIA_HOSTS = frozenset({"pbs.twimg.com", "video.twimg.com"})
MAX_REDIRECTS = 3
DEFAULT_MEDIA_PRUNE_GRACE_SECONDS = 300
MEDIA_CACHE_LOCK_NAME = ".cache.lock"
MAX_ERROR_RECORDS = 20

_DIR_FLAGS = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
_FILE_READ_FLAGS = os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC
_FILE_WRITE_TEMP_FLAGS = (
    os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW | os.O_CLOEXEC
)
_QUOTED_PATH_RE = re.compile(r"(['\"])(/[^'\"]*)\1")
_ABS_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9._~:/\\-])/(?!/)(?:[^\s'\"`,;()\[\]{}<>]+)"
)
_WIN_PATH_RE = re.compile(r"[A-Za-z]:\\[^\s,;]+")
MAX_TEMP_FILE_BYTES = 25 * 1024 * 1024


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


class MediaCacheRoot(str):
    """Path-like cache root carrying the held media-root directory fd."""

    def __new__(cls, path: str, fd: int):
        obj = str.__new__(cls, path)
        obj.fd = fd
        return obj


def _nonneg_int(value, default=0) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return max(0, int(default))


def _clamp_limit(value, maximum: int) -> int:
    return min(_nonneg_int(value), maximum)


def _limit_bounds():
    import xbot_settings

    return (
        xbot_settings.MEDIA_CACHE_MAX_AGE_SECONDS,
        xbot_settings.MEDIA_CACHE_MAX_BYTES,
        xbot_settings.MEDIA_CACHE_MAX_ITEMS,
    )


def media_cache_root(profile_home=None) -> str:
    """Resolve the profile-scoped media cache root without creating anything."""
    if profile_home is None or str(profile_home).strip() == "":
        import xbot_settings

        profile_home = xbot_settings.default_profile_home()
    home = os.path.realpath(os.path.abspath(os.path.expanduser(str(profile_home))))
    return os.path.join(home, "xbot", "media")


def _validated_name(name: str) -> str:
    if (
        not isinstance(name, str)
        or not name
        or name in (".", "..")
        or "/" in name
        or "\\" in name
        or "\x00" in name
    ):
        raise ValueError("invalid media cache name")
    return name


def _open_dir_at(parent_fd: int, name: str, *, create: bool = False, mode: int = 0o700) -> int:
    _validated_name(name)
    if create:
        try:
            os.mkdir(name, mode, dir_fd=parent_fd)
        except FileExistsError:
            pass
        except OSError:
            raise
    fd = os.open(name, _DIR_FLAGS, dir_fd=parent_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISDIR(st.st_mode) or stat.S_ISLNK(st.st_mode):
            raise OSError(errno.ENOTDIR, "media cache entry is not a directory")
        return fd
    except Exception:
        os.close(fd)
        raise


def _open_cache_root_fd(profile_home=None, *, create: bool):
    """Open the cache root through directory-fd-relative, no-follow steps.

    Returns (media_fd | None, root_path, reason); reason is '', 'cache_root_missing',
    or 'cache_root_unsafe'.
    """
    if profile_home is None or str(profile_home).strip() == "":
        import xbot_settings

        profile_home = xbot_settings.default_profile_home()
    home = os.path.realpath(os.path.abspath(os.path.expanduser(str(profile_home))))
    root_path = os.path.join(home, "xbot", "media")
    try:
        home_fd = os.open(home, _DIR_FLAGS)
    except FileNotFoundError:
        return None, root_path, "cache_root_missing"
    except OSError:
        return None, root_path, "cache_root_unsafe"
    base_fd = None
    try:
        try:
            base_fd = _open_dir_at(home_fd, "xbot", create=create)
        except FileNotFoundError:
            return None, root_path, "cache_root_missing"
        except (OSError, ValueError):
            return None, root_path, "cache_root_unsafe"
    finally:
        os.close(home_fd)
    try:
        try:
            media_fd = _open_dir_at(base_fd, "media", create=create)
        except FileNotFoundError:
            return None, root_path, "cache_root_missing"
        except (OSError, ValueError):
            return None, root_path, "cache_root_unsafe"
    finally:
        os.close(base_fd)
    return media_fd, root_path, ""


def _validated_cache_root(profile_home=None, *, create: bool):
    """Compatibility helper: validate the root and return (root_path, reason)."""
    media_fd, root_path, reason = _open_cache_root_fd(profile_home, create=create)
    if media_fd is not None:
        os.close(media_fd)
    return root_path, reason


def _open_lock(root_fd: int) -> int:
    fd = os.open(
        MEDIA_CACHE_LOCK_NAME,
        os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC,
        0o600,
        dir_fd=root_fd,
    )
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
            raise OSError(errno.EINVAL, "media cache lock is not a regular file")
        return fd
    except Exception:
        os.close(fd)
        raise


@contextlib.contextmanager
def media_cache_fetch(profile_home=None):
    """Yield a validated MediaCacheRoot while holding the shared fetch lock."""
    media_fd, root_path, reason = _open_cache_root_fd(profile_home, create=True)
    if media_fd is None:
        raise RuntimeError(
            "media cache root unsafe" if reason == "cache_root_unsafe" else reason
        )
    try:
        lock_fd = _open_lock(media_fd)
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_SH)
            try:
                yield MediaCacheRoot(root_path, media_fd)
            finally:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            os.close(lock_fd)
    finally:
        os.close(media_fd)


def open_cache_subdir(parent_fd: int, name: str, *, create: bool = True) -> int:
    """Open/create a no-follow cache subdirectory relative to parent_fd.

    Concurrent creators race through FileExistsError and re-open with
    O_NOFOLLOW|O_DIRECTORY, so a symlink swapped in by a racer is refused.
    """
    return _open_dir_at(parent_fd, name, create=create)


def open_media_regular(dir_fd: int, name: str) -> int:
    """Open a regular cache file without following a leaf symlink."""
    _validated_name(name)
    fd = os.open(name, _FILE_READ_FLAGS, dir_fd=dir_fd)
    try:
        st = os.fstat(fd)
        if not stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
            raise OSError(errno.EINVAL, "media cache entry is not a regular file")
        return fd
    except Exception:
        os.close(fd)
        raise


def write_media_file(dir_fd: int, name: str, data: bytes) -> None:
    """Atomically write data to dir_fd/name without following leaf symlinks."""
    _validated_name(name)
    if not isinstance(data, (bytes, bytearray, memoryview)):
        raise TypeError("media data must be bytes")
    tmp_name = f".tmp-{os.getpid()}-{secrets.token_hex(8)}"
    tmp_fd = os.open(tmp_name, _FILE_WRITE_TEMP_FLAGS, 0o600, dir_fd=dir_fd)
    try:
        view = memoryview(data)
        written = 0
        while written < len(view):
            count = os.write(tmp_fd, view[written:])
            if count <= 0:
                raise OSError(errno.EIO, "short write")
            written += count
        st = os.fstat(tmp_fd)
        if not stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
            raise OSError(errno.EINVAL, "temporary media entry is not regular")
        os.replace(tmp_name, name, src_dir_fd=dir_fd, dst_dir_fd=dir_fd)
        tmp_name = None
    finally:
        os.close(tmp_fd)
        if tmp_name is not None:
            try:
                os.unlink(tmp_name, dir_fd=dir_fd)
            except OSError:
                pass


def copy_media_file(
    src_dir_fd: int,
    src_name: str,
    dst_dir_fd: int,
    dst_name: str,
    *,
    max_bytes: int = MAX_TEMP_FILE_BYTES,
) -> None:
    """Copy a regular file between cache dirfds via exclusive temp + atomic replace."""
    _validated_name(src_name)
    _validated_name(dst_name)
    src_fd = open_media_regular(src_dir_fd, src_name)
    tmp_name = f".tmp-{os.getpid()}-{secrets.token_hex(8)}"
    tmp_fd = None
    try:
        tmp_fd = os.open(tmp_name, _FILE_WRITE_TEMP_FLAGS, 0o600, dir_fd=dst_dir_fd)
        total = 0
        while True:
            chunk = os.read(src_fd, 65536)
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise OSError(errno.EFBIG, "media file too large")
            view = memoryview(chunk)
            written = 0
            while written < len(view):
                count = os.write(tmp_fd, view[written:])
                if count <= 0:
                    raise OSError(errno.EIO, "short write")
                written += count
        st = os.fstat(tmp_fd)
        if not stat.S_ISREG(st.st_mode) or stat.S_ISLNK(st.st_mode):
            raise OSError(errno.EINVAL, "temporary media entry is not regular")
        os.replace(tmp_name, dst_name, src_dir_fd=dst_dir_fd, dst_dir_fd=dst_dir_fd)
        tmp_name = None
    finally:
        if tmp_fd is not None:
            os.close(tmp_fd)
        os.close(src_fd)
        if tmp_name is not None:
            try:
                os.unlink(tmp_name, dir_fd=dst_dir_fd)
            except OSError:
                pass


def create_private_dir(parent_fd: int) -> tuple[str, int]:
    """Create a fresh mode-700 private directory under parent_fd; return (name, fd)."""
    for _ in range(32):
        name = f".private-{secrets.token_hex(8)}"
        try:
            os.mkdir(name, 0o700, dir_fd=parent_fd)
        except FileExistsError:
            continue
        fd = _open_dir_at(parent_fd, name, create=False)
        return name, fd
    raise OSError(errno.EEXIST, "could not create private cache directory")


def remove_tree_at(parent_fd: int, name: str) -> None:
    """Best-effort recursive removal relative to parent_fd without following symlinks."""
    _validated_name(name)
    fd = _open_dir_at(parent_fd, name, create=False)
    try:
        for entry in os.listdir(fd):
            try:
                st = os.stat(entry, dir_fd=fd, follow_symlinks=False)
            except FileNotFoundError:
                continue
            if stat.S_ISDIR(st.st_mode):
                remove_tree_at(fd, entry)
            else:
                try:
                    os.unlink(entry, dir_fd=fd)
                except FileNotFoundError:
                    pass
    finally:
        os.close(fd)
    try:
        os.rmdir(name, dir_fd=parent_fd)
    except FileNotFoundError:
        pass


def safe_error_summary(value) -> str:
    """Return a bounded redacted error summary with no paths or secrets."""
    if isinstance(value, BaseException):
        if isinstance(value, OSError) and value.errno is not None:
            code = errno.errorcode.get(value.errno) or str(value.errno)
            return f"{type(value).__name__}({code})"
        return type(value).__name__
    text = str(value or "")
    try:
        import xbot_approval

        text = xbot_approval.safe_error(text, limit=160)
    except Exception:
        text = text[:160]
    text = _QUOTED_PATH_RE.sub(lambda m: f"{m.group(1)}[path]{m.group(1)}", text)
    text = _ABS_PATH_RE.sub("[path]", text)
    text = _WIN_PATH_RE.sub("[path]", text)
    return text[:160]


def _safe_error_text(exc) -> str:
    return safe_error_summary(exc)


def _scan_node(parent_fd: int, name: str):
    """Scan one entry relative to parent_fd; return node or None if unsafe/missing."""
    try:
        st = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except OSError:
        return None
    if stat.S_ISLNK(st.st_mode):
        return None
    if stat.S_ISREG(st.st_mode):
        return {
            "name": name,
            "type": "file",
            "size": st.st_size,
            "mtime": st.st_mtime,
            "dev": st.st_dev,
            "ino": st.st_ino,
        }
    if stat.S_ISDIR(st.st_mode):
        try:
            fd = os.open(name, _DIR_FLAGS, dir_fd=parent_fd)
        except OSError:
            return None
        try:
            dst = os.fstat(fd)
            if (dst.st_dev, dst.st_ino) != (st.st_dev, st.st_ino):
                return None
            children = []
            total_bytes = 0
            file_count = 0
            newest = st.st_mtime
            try:
                entries = sorted(os.listdir(fd))
            except OSError:
                return None
            for entry in entries:
                child = _scan_node(fd, entry)
                if child is None:
                    return None
                children.append(child)
                if child["type"] == "file":
                    total_bytes += child["size"]
                    file_count += 1
                else:
                    total_bytes += child["bytes"]
                    file_count += child["files"]
                if child["mtime"] > newest:
                    newest = child["mtime"]
            return {
                "name": name,
                "type": "dir",
                "children": children,
                "bytes": total_bytes,
                "files": file_count,
                "mtime": newest,
                "dev": st.st_dev,
                "ino": st.st_ino,
            }
        finally:
            os.close(fd)
    return None


def _verify_node(parent_fd: int, node) -> None:
    """Verify a scanned node still matches the live entry without following symlinks."""
    name = node["name"]
    try:
        st = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    except FileNotFoundError:
        raise
    except OSError:
        raise OSError(errno.EIO, "media cache entry unreadable")
    if node["type"] == "file":
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EIO, "media cache entry changed type")
        if (st.st_dev, st.st_ino, st.st_size) != (
            node["dev"],
            node["ino"],
            node["size"],
        ):
            raise OSError(errno.EIO, "media cache entry changed")
        return
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise OSError(errno.EIO, "media cache directory changed type")
    if (st.st_dev, st.st_ino) != (node["dev"], node["ino"]):
        raise OSError(errno.EIO, "media cache directory changed")
    try:
        fd = os.open(name, _DIR_FLAGS, dir_fd=parent_fd)
    except OSError:
        raise OSError(errno.EIO, "media cache directory unreadable")
    try:
        dst = os.fstat(fd)
        if (dst.st_dev, dst.st_ino) != (node["dev"], node["ino"]):
            raise OSError(errno.EIO, "media cache directory changed")
        entries = sorted(os.listdir(fd))
        expected = sorted(child["name"] for child in node["children"])
        if entries != expected:
            raise OSError(errno.EIO, "media cache directory contents changed")
        for child in node["children"]:
            _verify_node(fd, child)
    finally:
        os.close(fd)


def _delete_node(parent_fd: int, node, tally: dict) -> None:
    """Delete a verified node relative to parent_fd; never follow symlinks.

    ``tally`` records files/bytes actually deleted before any exception so
    callers can keep accurate partial-removal accounting.
    """
    name = node["name"]
    st = os.stat(name, dir_fd=parent_fd, follow_symlinks=False)
    if node["type"] == "file":
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISREG(st.st_mode):
            raise OSError(errno.EIO, "media cache entry changed type")
        if (st.st_dev, st.st_ino, st.st_size) != (
            node["dev"],
            node["ino"],
            node["size"],
        ):
            raise OSError(errno.EIO, "media cache entry changed")
        os.unlink(name, dir_fd=parent_fd)
        tally["files"] += 1
        tally["bytes"] += node["size"]
        return
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        raise OSError(errno.EIO, "media cache directory changed type")
    if (st.st_dev, st.st_ino) != (node["dev"], node["ino"]):
        raise OSError(errno.EIO, "media cache directory changed")
    try:
        fd = os.open(name, _DIR_FLAGS, dir_fd=parent_fd)
    except OSError:
        raise OSError(errno.EIO, "media cache directory unreadable")
    try:
        dst = os.fstat(fd)
        if (dst.st_dev, dst.st_ino) != (node["dev"], node["ino"]):
            raise OSError(errno.EIO, "media cache directory changed")
        for child in node["children"]:
            _delete_node(fd, child, tally)
    finally:
        os.close(fd)
    os.rmdir(name, dir_fd=parent_fd)


def _unit_still_exists(media_fd: int, name: str) -> bool:
    try:
        os.stat(name, dir_fd=media_fd, follow_symlinks=False)
        return True
    except FileNotFoundError:
        return False
    except OSError:
        return True


def _remove_unit_fd(media_fd: int, node) -> tuple[str, int, int, bool, OSError | None]:
    """Remove one scanned top-level unit via dirfd.

    Returns (status, files_deleted, bytes_deleted, fully_removed, error).
    Files/bytes are the amounts actually deleted, even on a partial failure.
    """
    tally = {"files": 0, "bytes": 0}
    try:
        _verify_node(media_fd, node)
        _delete_node(media_fd, node, tally)
    except FileNotFoundError as exc:
        if tally["files"] == 0 and not _unit_still_exists(media_fd, node["name"]):
            return "gone", 0, 0, True, None
        return "partial", tally["files"], tally["bytes"], False, exc
    except OSError as exc:
        if tally["files"] == 0 and not _unit_still_exists(media_fd, node["name"]):
            return "gone", 0, 0, True, None
        return "partial", tally["files"], tally["bytes"], False, exc
    return "removed", tally["files"], tally["bytes"], True, None


def prune_media_cache(
    profile_home=None,
    *,
    max_age_seconds=0,
    max_total_bytes=0,
    max_items=0,
    now=None,
    grace_seconds=DEFAULT_MEDIA_PRUNE_GRACE_SECONDS,
) -> dict:
    """Bounded, profile-scoped media-cache pruning with dirfd-safe traversal."""
    age_max, bytes_max, items_max = _limit_bounds()
    max_age_seconds = _clamp_limit(max_age_seconds, age_max)
    max_total_bytes = _clamp_limit(max_total_bytes, bytes_max)
    max_items = _clamp_limit(max_items, items_max)
    grace_seconds = _nonneg_int(grace_seconds)
    root = media_cache_root(profile_home)
    limits = {
        "max_age_seconds": max_age_seconds,
        "max_bytes": max_total_bytes,
        "max_items": max_items,
        "grace_seconds": grace_seconds,
    }
    summary = {
        "ok": True,
        "noop": False,
        "refused": False,
        "reason": "",
        "root": root,
        "limits": limits,
        "scanned": 0,
        "removed": 0,
        "removed_files": 0,
        "removed_bytes": 0,
        "kept": 0,
        "kept_bytes": 0,
        "skipped_recent": 0,
        "skipped_unsafe": 0,
        "errors": [],
        "error_count": 0,
    }
    if max_age_seconds == 0 and max_total_bytes == 0 and max_items == 0:
        summary["noop"] = True
        summary["reason"] = "all_limits_zero"
        return summary
    media_fd, root_path, reason = _open_cache_root_fd(profile_home, create=False)
    summary["root"] = root_path
    if media_fd is None:
        if reason == "cache_root_missing":
            summary["noop"] = True
            summary["reason"] = "cache_root_missing"
            return summary
        summary["ok"] = False
        summary["refused"] = True
        summary["reason"] = "cache_root_unsafe"
        return summary
    try:
        try:
            lock_fd = _open_lock(media_fd)
        except OSError:
            summary["ok"] = False
            summary["refused"] = True
            summary["reason"] = "cache_root_unsafe"
            return summary
        try:
            fcntl.flock(lock_fd, fcntl.LOCK_EX)
            try:
                now_ts = float(time.time() if now is None else now)
                units = []
                skipped_unsafe = 0
                try:
                    names = sorted(os.listdir(media_fd))
                except OSError:
                    summary["ok"] = False
                    summary["refused"] = True
                    summary["reason"] = "cache_root_unsafe"
                    return summary
                for name in names:
                    if name == MEDIA_CACHE_LOCK_NAME:
                        continue
                    summary["scanned"] += 1
                    node = _scan_node(media_fd, name)
                    if node is None:
                        skipped_unsafe += 1
                        continue
                    node["removed"] = False
                    node["protected"] = (now_ts - node["mtime"]) < grace_seconds
                    units.append(node)
                summary["skipped_unsafe"] = skipped_unsafe
                protected = sum(1 for u in units if u["protected"])
                summary["skipped_recent"] = protected

                def add_error(exc):
                    summary["error_count"] += 1
                    if len(summary["errors"]) < MAX_ERROR_RECORDS:
                        summary["errors"].append(safe_error_summary(exc))

                failed = set()
                remaining_units = len(units)
                remaining_bytes = sum(
                    u["size"] if u["type"] == "file" else u["bytes"] for u in units
                )
                ordered = sorted(units, key=lambda u: (u["mtime"], u["name"]))

                def eligible(unit):
                    return (
                        not unit["removed"]
                        and not unit["protected"]
                        and unit["name"] not in failed
                    )

                def unit_size(unit):
                    return unit["size"] if unit["type"] == "file" else unit["bytes"]

                def remove(unit):
                    nonlocal remaining_units, remaining_bytes
                    try:
                        (
                            status,
                            files_removed,
                            bytes_removed,
                            fully_removed,
                            error,
                        ) = _remove_unit_fd(media_fd, unit)
                    except OSError as exc:
                        failed.add(unit["name"])
                        add_error(exc)
                        return False
                    summary["removed_files"] += files_removed
                    summary["removed_bytes"] += bytes_removed
                    remaining_bytes -= bytes_removed
                    if fully_removed:
                        unit["removed"] = True
                        summary["removed"] += 1
                        remaining_units -= 1
                        remaining_bytes -= max(0, unit_size(unit) - bytes_removed)
                        return True
                    unit["partial_bytes"] = unit.get("partial_bytes", 0) + bytes_removed
                    failed.add(unit["name"])
                    if error is not None:
                        add_error(error)
                    else:
                        add_error(OSError(errno.EIO, "media cache partial removal"))
                    return False

                if max_age_seconds > 0:
                    for unit in ordered:
                        if not eligible(unit):
                            continue
                        if (now_ts - unit["mtime"]) > max_age_seconds:
                            remove(unit)

                while True:
                    over_items = max_items > 0 and remaining_units > max_items
                    over_bytes = (
                        max_total_bytes > 0 and remaining_bytes > max_total_bytes
                    )
                    if not over_items and not over_bytes:
                        break
                    candidate = None
                    for unit in ordered:
                        if eligible(unit):
                            candidate = unit
                            break
                    if candidate is None:
                        break
                    remove(candidate)

                summary["kept"] = sum(1 for u in units if not u["removed"])
                summary["kept_bytes"] = sum(
                    max(0, unit_size(u) - u.get("partial_bytes", 0))
                    for u in units
                    if not u["removed"]
                )
                summary["skipped_recent"] = protected
                summary["ok"] = summary["error_count"] == 0
                return summary
            finally:
                try:
                    fcntl.flock(lock_fd, fcntl.LOCK_UN)
                except OSError:
                    pass
        finally:
            os.close(lock_fd)
    finally:
        os.close(media_fd)


def _human_summary(summary: dict) -> str:
    lines = [
        f"media cache: root={summary.get('root')}",
        f"ok={summary.get('ok')} noop={summary.get('noop')} "
        f"refused={summary.get('refused')} reason={summary.get('reason') or '-'}",
        f"scanned={summary.get('scanned')} removed={summary.get('removed')} "
        f"removed_files={summary.get('removed_files')} "
        f"removed_bytes={summary.get('removed_bytes')}",
        f"kept={summary.get('kept')} kept_bytes={summary.get('kept_bytes')} "
        f"skipped_recent={summary.get('skipped_recent')} "
        f"skipped_unsafe={summary.get('skipped_unsafe')}",
    ]
    if summary.get("error_count"):
        lines.append(f"errors={summary.get('error_count')}")
        for err in summary.get("errors") or []:
            lines.append(f"  - {safe_error_summary(err)}")
    return "\n".join(lines)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="xbot media cache utilities")
    sub = parser.add_subparsers(dest="command", required=True)
    prune = sub.add_parser("prune", help="prune the profile-scoped media cache")
    prune.add_argument("--profile-home", default=None)
    prune.add_argument("--max-age-seconds", type=int, default=None)
    prune.add_argument("--max-bytes", type=int, default=None)
    prune.add_argument("--max-items", type=int, default=None)
    prune.add_argument("--grace-seconds", type=int, default=None)
    prune.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args(argv)
    if args.command == "prune":
        import xbot_settings

        profile_home = args.profile_home or xbot_settings.default_profile_home()
        settings = xbot_settings.load_profile_config_settings(profile_home)
        cfg = xbot_settings.PluginConfig(
            settings=settings, profile_home=profile_home
        ).media_cache_cfg()
        max_age = (
            cfg["max_age_seconds"]
            if args.max_age_seconds is None
            else args.max_age_seconds
        )
        max_bytes = cfg["max_bytes"] if args.max_bytes is None else args.max_bytes
        max_items = cfg["max_items"] if args.max_items is None else args.max_items
        grace = (
            DEFAULT_MEDIA_PRUNE_GRACE_SECONDS
            if args.grace_seconds is None
            else args.grace_seconds
        )
        summary = prune_media_cache(
            profile_home,
            max_age_seconds=max_age,
            max_total_bytes=max_bytes,
            max_items=max_items,
            grace_seconds=grace,
        )
        if args.as_json:
            print(json.dumps(summary, sort_keys=True))
        else:
            print(_human_summary(summary))
        return 0 if summary.get("ok") else 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
