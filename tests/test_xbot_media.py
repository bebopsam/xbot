"""Offline tests for media URL validation, redirects, and bounded reads."""
import io
import os
import stat
import sys
import unittest
from email.message import Message
from unittest.mock import patch
from urllib.error import URLError
from urllib.request import Request

def _read_bytes(path):
    with open(path, "rb") as handle:
        return handle.read()


HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_media  # noqa: E402
import xbot_reactions  # noqa: E402


class ResponseStub(io.BytesIO):
    def __init__(self, data=b"", content_type="image/png"):
        super().__init__(data)
        headers = Message()
        headers.add_header("Content-Type", content_type)
        self.headers = headers

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()


class MediaSafetyTest(unittest.TestCase):
    def test_validate_media_url_allows_only_official_twimg_https(self):
        for good in (
            "https://pbs.twimg.com/media/example.jpg",
            "https://video.twimg.com/ext_tw_video/1/pu/vid/avc1/1.mp4",
        ):
            self.assertEqual(xbot_media.validate_media_url(good), good)
        for bad in (
            "http://pbs.twimg.com/media/example.jpg",
            "https://evil.example/media/example.jpg",
            "https://pbs.twimg.com.evil.example/x.jpg",
            "https://user:pass@pbs.twimg.com/x.jpg",
            "https://pbs.twimg.com:8443/x.jpg",
            "https://pbs.twimg.com:bad/x.jpg",
            "file:///etc/passwd",
            "",
        ):
            with self.subTest(url=bad):
                with self.assertRaises(ValueError):
                    xbot_media.validate_media_url(bad)

    def test_validate_media_url_rejects_whitespace_and_control_characters(self):
        for bad in (
            "https://pbs.twimg.com/media/x.jpg\n",
            "https://pbs.twimg.com/media/x.jpg ",
            " https://pbs.twimg.com/media/x.jpg",
            "https://pbs.twimg.com/media/x y.jpg",
            "https://pbs.twimg.com/media/\tx.jpg",
            "https://pbs.twimg.com/media/x\x00.jpg",
            "https://pbs.twimg.com/media/x\x7f.jpg",
            "https://pbs.twimg.com/media/x\x9b.jpg",
            "https://pbs\ntwimg.com/media/x.jpg",
            "https://pbs.twimg.com/media/x\u2028.jpg",
        ):
            with self.subTest(url=bad):
                with self.assertRaises(ValueError):
                    xbot_media.validate_media_url(bad)

    def test_open_media_request_closes_response_on_disallowed_final_url(self):
        class RedirectedStub(ResponseStub):
            def geturl(self):
                return "https://evil.example/media/x.png"

        stub = RedirectedStub(b"png")
        fake_opener = type("FakeOpener", (), {"open": lambda self, req, timeout=None: stub})()
        with patch.object(xbot_media, "build_opener", return_value=fake_opener):
            with self.assertRaises(ValueError):
                xbot_media.open_media_request(
                    xbot_media.media_request(
                        "https://pbs.twimg.com/media/x.png", user_agent="t"
                    )
                )
        self.assertTrue(stub.closed)

    def test_redirect_handler_rejects_non_allowlisted_destination(self):
        handler = xbot_media._SafeRedirectHandler()
        req = Request("https://pbs.twimg.com/media/x.png")
        headers = Message()
        with self.assertRaises(URLError):
            handler.redirect_request(
                req, io.BytesIO(), 302, "Found", headers, "https://evil.example/redirect"
            )
        with self.assertRaises(URLError):
            handler.redirect_request(
                req, io.BytesIO(), 302, "Found", headers, "http://pbs.twimg.com/x.png"
            )

    def test_media_request_sets_identity_encoding_and_user_agent(self):
        req = xbot_media.media_request(
            "https://pbs.twimg.com/media/x.png",
            user_agent="hermes-xbot/test",
        )
        self.assertEqual(req.get_header("Accept-encoding"), "identity")
        self.assertEqual(req.get_header("User-agent"), "hermes-xbot/test")

    def test_read_limited_rejects_oversized_and_accepts_exact_limit(self):
        self.assertEqual(xbot_media.read_limited(io.BytesIO(b"abcde"), 5), b"abcde")
        with self.assertRaises(RuntimeError):
            xbot_media.read_limited(io.BytesIO(b"abcdef"), 5)

    def test_reaction_media_rejects_disallowed_url_before_fetch(self):
        with patch.object(xbot_reactions.xbot_media, "open_media_request") as fetch:
            with self.assertRaises(RuntimeError) as ctx:
                xbot_reactions._download_media_data_url(
                    "https://evil.example/image.jpg"
                )
        self.assertIn("media URL not allowed", str(ctx.exception))
        fetch.assert_not_called()

    def test_reaction_media_rejects_non_image_and_oversized_payload(self):
        with patch.object(
            xbot_reactions.xbot_media,
            "open_media_request",
            return_value=ResponseStub(b"not-image", content_type="text/html"),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                xbot_reactions._download_media_data_url(
                    "https://pbs.twimg.com/media/x.jpg"
                )
        self.assertIn("media is not an image", str(ctx.exception))

        with patch.object(xbot_reactions, "MAX_MEDIA_BYTES", 4), patch.object(
            xbot_reactions.xbot_media,
            "open_media_request",
            return_value=ResponseStub(b"12345", content_type="image/png"),
        ):
            with self.assertRaises(RuntimeError) as ctx:
                xbot_reactions._download_media_data_url(
                    "https://pbs.twimg.com/media/x.png"
                )
        self.assertIn("media too large", str(ctx.exception))

    def test_reaction_media_returns_base64_data_url_for_allowed_image(self):
        with patch.object(
            xbot_reactions.xbot_media,
            "open_media_request",
            return_value=ResponseStub(b"png", content_type="image/png"),
        ):
            data_url = xbot_reactions._download_media_data_url(
                "https://pbs.twimg.com/media/x.png"
            )
        self.assertEqual(data_url, "data:image/png;base64,cG5n")


class MediaCachePruneTest(unittest.TestCase):
    ENV_KEYS = (
        "XBOT_MEDIA_CACHE_MAX_AGE_SECONDS",
        "XBOT_MEDIA_CACHE_MAX_BYTES",
        "XBOT_MEDIA_CACHE_MAX_ITEMS",
    )

    def setUp(self):
        import tempfile

        self._tmp = tempfile.TemporaryDirectory()
        self.home = os.path.realpath(self._tmp.name)
        self.root = os.path.join(self.home, "xbot", "media")
        self._saved_env = {key: os.environ.pop(key) for key in self.ENV_KEYS if key in os.environ}

    def tearDown(self):
        for key in self.ENV_KEYS:
            os.environ.pop(key, None)
        os.environ.update(self._saved_env)
        self._tmp.cleanup()

    def _write(self, path, data=b"x", mtime=None):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(data)
        if mtime is not None:
            os.utime(path, (mtime, mtime))
        return path

    def _make_root(self):
        os.makedirs(self.root, exist_ok=True)

    def test_all_zero_noop_without_creating_root(self):
        summary = xbot_media.prune_media_cache(self.home)
        self.assertTrue(summary["ok"])
        self.assertTrue(summary["noop"])
        self.assertFalse(summary["refused"])
        self.assertEqual(summary["reason"], "all_limits_zero")
        self.assertEqual(summary["root"], self.root)
        self.assertEqual(
            summary["limits"],
            {
                "max_age_seconds": 0,
                "max_bytes": 0,
                "max_items": 0,
                "grace_seconds": 300,
            },
        )
        self.assertEqual(summary["removed"], 0)
        self.assertEqual(summary["errors"], [])
        self.assertEqual(summary["error_count"], 0)
        self.assertFalse(os.path.exists(os.path.join(self.home, "xbot")))
        import json

        json.loads(json.dumps(summary))

    def test_missing_root_is_noop_without_creating(self):
        summary = xbot_media.prune_media_cache(self.home, max_items=1)
        self.assertTrue(summary["ok"])
        self.assertTrue(summary["noop"])
        self.assertFalse(summary["refused"])
        self.assertEqual(summary["reason"], "cache_root_missing")
        self.assertFalse(os.path.exists(os.path.join(self.home, "xbot")))

    def test_age_boundary_and_grace_protection(self):
        self._make_root()
        now = 2_000_000.0
        old = self._write(os.path.join(self.root, "old.jpg"), mtime=now - 101)
        borderline = self._write(os.path.join(self.root, "border.jpg"), mtime=now - 100)
        future = self._write(os.path.join(self.root, "future.jpg"), mtime=now + 500)
        summary = xbot_media.prune_media_cache(
            self.home,
            max_age_seconds=100,
            now=now,
            grace_seconds=0,
        )
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["removed"], 1)
        self.assertEqual(summary["removed_files"], 1)
        self.assertEqual(summary["removed_bytes"], 1)
        self.assertFalse(os.path.exists(old))
        self.assertTrue(os.path.exists(borderline))
        self.assertTrue(os.path.exists(future))
        self.assertEqual(summary["kept"], 2)
        self.assertEqual(summary["skipped_recent"], 1)

        # Grace protects recent units from the age pass even when over age.
        grace_root = os.path.join(self.home, "other", "xbot", "media")
        os.makedirs(grace_root)
        recent_path = self._write(os.path.join(grace_root, "recent.jpg"), mtime=now - 50)
        summary2 = xbot_media.prune_media_cache(
            os.path.join(self.home, "other"),
            max_age_seconds=10,
            now=now,
            grace_seconds=300,
        )
        self.assertTrue(summary2["ok"])
        self.assertEqual(summary2["removed"], 0)
        self.assertEqual(summary2["skipped_recent"], 1)
        self.assertTrue(os.path.exists(recent_path))

    def test_item_and_byte_caps_remove_oldest_whole_units(self):
        self._make_root()
        now = 2_000_000.0
        # tweet1: directory with recursive files (30 bytes total), oldest.
        unit1 = os.path.join(self.root, "tweet1")
        self._write(os.path.join(unit1, "a.jpg"), b"a" * 10, mtime=now - 400)
        self._write(os.path.join(unit1, "nested", "b.jpg"), b"b" * 20, mtime=now - 350)
        os.utime(os.path.join(unit1, "nested"), (now - 350, now - 350))
        os.utime(unit1, (now - 400, now - 400))
        # loose file (50 bytes), middle.
        unit2 = self._write(os.path.join(self.root, "loose.bin"), b"c" * 50, mtime=now - 300)
        # tweet2: directory (40 bytes), newest.
        unit3 = os.path.join(self.root, "tweet2")
        self._write(os.path.join(unit3, "d.jpg"), b"d" * 40, mtime=now - 200)
        os.utime(unit3, (now - 200, now - 200))

        summary = xbot_media.prune_media_cache(
            self.home, max_items=2, now=now, grace_seconds=0
        )
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["scanned"], 3)
        self.assertEqual(summary["removed"], 1)
        self.assertEqual(summary["removed_files"], 2)
        self.assertEqual(summary["removed_bytes"], 30)
        self.assertEqual(summary["kept"], 2)
        self.assertEqual(summary["kept_bytes"], 90)
        self.assertFalse(os.path.exists(unit1))
        self.assertTrue(os.path.exists(unit2))
        self.assertTrue(os.path.exists(unit3))

        summary2 = xbot_media.prune_media_cache(
            self.home, max_total_bytes=60, now=now, grace_seconds=0
        )
        self.assertTrue(summary2["ok"])
        self.assertEqual(summary2["removed"], 1)
        self.assertEqual(summary2["removed_bytes"], 50)
        self.assertEqual(summary2["kept"], 1)
        self.assertEqual(summary2["kept_bytes"], 40)
        self.assertFalse(os.path.exists(unit2))
        self.assertTrue(os.path.exists(unit3))

    def test_grace_protected_units_are_never_removed_for_caps(self):
        self._make_root()
        now = 2_000_000.0
        a = self._write(os.path.join(self.root, "a.jpg"), mtime=now - 20)
        b = self._write(os.path.join(self.root, "b.jpg"), mtime=now - 10)
        summary = xbot_media.prune_media_cache(
            self.home,
            max_items=1,
            max_total_bytes=1,
            now=now,
            grace_seconds=300,
        )
        self.assertTrue(summary["ok"])
        self.assertEqual(summary["removed"], 0)
        self.assertEqual(summary["kept"], 2)
        self.assertEqual(summary["skipped_recent"], 2)
        self.assertTrue(os.path.exists(a))
        self.assertTrue(os.path.exists(b))

    def test_shared_fetch_lock_blocks_prune_until_release(self):
        import threading

        self._make_root()
        path = self._write(os.path.join(self.root, "old.jpg"), mtime=100.0)
        done = threading.Event()
        result = {}

        def worker():
            try:
                result["summary"] = xbot_media.prune_media_cache(
                    self.home,
                    max_age_seconds=1,
                    now=1000.0,
                    grace_seconds=0,
                )
            finally:
                done.set()

        with xbot_media.media_cache_fetch(self.home) as fetch_root:
            self.assertEqual(os.path.realpath(fetch_root), os.path.realpath(self.root))
            self.assertTrue(os.path.exists(os.path.join(self.root, ".cache.lock")))
            thread = threading.Thread(target=worker)
            thread.start()
            self.assertFalse(done.wait(0.4))
            self.assertTrue(os.path.exists(path))
        self.assertTrue(done.wait(3.0))
        thread.join(1.0)
        self.assertTrue(result["summary"]["ok"])
        self.assertEqual(result["summary"]["removed"], 1)
        self.assertFalse(os.path.exists(path))

    def test_symlink_roots_and_entries_are_refused_or_skipped(self):
        import tempfile

        # Symlinked xbot parent and symlinked media root both refuse and leave
        # outside files untouched.
        with tempfile.TemporaryDirectory() as outside:
            outside_file = self._write(os.path.join(outside, "keep.txt"), b"keep", mtime=1.0)
            home_a = os.path.join(self.home, "a")
            os.makedirs(home_a)
            os.symlink(outside, os.path.join(home_a, "xbot"))
            summary_a = xbot_media.prune_media_cache(
                home_a, max_items=1, now=1_000_000, grace_seconds=0
            )
            self.assertFalse(summary_a["ok"])
            self.assertTrue(summary_a["refused"])
            self.assertEqual(summary_a["reason"], "cache_root_unsafe")
            self.assertTrue(os.path.exists(outside_file))
            with self.assertRaises(RuntimeError):
                with xbot_media.media_cache_fetch(home_a):
                    pass

            home_b = os.path.join(self.home, "b")
            os.makedirs(os.path.join(home_b, "xbot"))
            media_outside = os.path.join(outside, "media-outside")
            os.makedirs(media_outside)
            inside = self._write(os.path.join(media_outside, "old.jpg"), mtime=1.0)
            os.symlink(media_outside, os.path.join(home_b, "xbot", "media"))
            summary_b = xbot_media.prune_media_cache(
                home_b, max_items=1, now=1_000_000, grace_seconds=0
            )
            self.assertFalse(summary_b["ok"])
            self.assertTrue(summary_b["refused"])
            self.assertEqual(summary_b["reason"], "cache_root_unsafe")
            self.assertTrue(os.path.exists(outside_file))
            self.assertTrue(os.path.exists(inside))
            with self.assertRaises(RuntimeError):
                with xbot_media.media_cache_fetch(home_b):
                    pass

    def test_symlink_entries_and_inside_dirs_skipped_whole_and_lock_symlink_refused(self):
        import tempfile

        with tempfile.TemporaryDirectory() as outside:
            outside_file = self._write(os.path.join(outside, "precious.txt"), b"precious", mtime=1.0)
            self._make_root()
            os.symlink(outside_file, os.path.join(self.root, "evil"))
            tweet_dir = os.path.join(self.root, "tweet")
            os.makedirs(tweet_dir)
            self._write(os.path.join(tweet_dir, "normal.jpg"), b"n", mtime=1.0)
            os.symlink(outside_file, os.path.join(tweet_dir, "link"))
            good = self._write(os.path.join(self.root, "good.jpg"), b"g", mtime=1.0)
            summary = xbot_media.prune_media_cache(
                self.home, max_age_seconds=1, now=1_000_000, grace_seconds=0
            )
            self.assertTrue(summary["ok"])
            self.assertEqual(summary["skipped_unsafe"], 2)
            self.assertEqual(summary["removed"], 1)
            self.assertFalse(os.path.exists(good))
            self.assertTrue(os.path.exists(outside_file))
            self.assertTrue(os.path.exists(tweet_dir))
            self.assertTrue(os.path.exists(os.path.join(tweet_dir, "normal.jpg")))

            # .cache.lock symlink is refused without touching the target.
            lock_home = os.path.join(self.home, "lockhome")
            lock_root = os.path.join(lock_home, "xbot", "media")
            os.makedirs(lock_root)
            lock_target = self._write(os.path.join(outside, "lock-target.txt"), b"lock", mtime=1.0)
            os.symlink(lock_target, os.path.join(lock_root, ".cache.lock"))
            summary2 = xbot_media.prune_media_cache(
                lock_home, max_items=1, now=1_000_000, grace_seconds=0
            )
            self.assertFalse(summary2["ok"])
            self.assertTrue(summary2["refused"])
            self.assertEqual(summary2["reason"], "cache_root_unsafe")
            self.assertTrue(os.path.exists(lock_target))
            with self.assertRaises(OSError):
                with xbot_media.media_cache_fetch(lock_home):
                    pass

    def test_removal_errors_redacted_bounded_and_json_serializable(self):
        import contextlib
        import io
        import json

        self._make_root()
        for index in range(25):
            self._write(os.path.join(self.root, f"{index:02d}.jpg"), mtime=1.0)
        secret_error = PermissionError("failed token=SUPERSECRETVALUE Bearer Abcdefghijklmnop123456")

        with patch.object(xbot_media.os, "unlink", side_effect=secret_error):
            summary = xbot_media.prune_media_cache(
                self.home, max_age_seconds=1, now=1_000_000, grace_seconds=0
            )
        self.assertFalse(summary["ok"])
        self.assertEqual(summary["error_count"], 25)
        self.assertEqual(len(summary["errors"]), 20)
        self.assertEqual(summary["removed"], 0)
        serialized = json.dumps(summary)
        self.assertNotIn("SUPERSECRETVALUE", serialized)
        self.assertNotIn("Abcdefghijklmnop123456", serialized)

        out = io.StringIO()
        with patch.object(xbot_media.os, "unlink", side_effect=secret_error):
            with contextlib.redirect_stdout(out):
                code = xbot_media.main(
                    [
                        "prune",
                        "--profile-home",
                        self.home,
                        "--max-age-seconds",
                        "1",
                        "--grace-seconds",
                        "0",
                        "--json",
                    ]
                )
        self.assertEqual(code, 1)
        payload = json.loads(out.getvalue())
        self.assertFalse(payload["ok"])
        self.assertNotIn("SUPERSECRETVALUE", out.getvalue())
        self.assertLessEqual(len(payload["errors"]), 20)

    def test_cli_json_overrides_and_success_exit(self):
        import contextlib
        import io
        import json
        import time

        self._make_root()
        now = time.time()
        for index in range(3):
            self._write(
                os.path.join(self.root, f"u{index}.jpg"),
                mtime=now - 1000 + index * 10,
            )
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = xbot_media.main(
                [
                    "prune",
                    "--profile-home",
                    self.home,
                    "--max-items",
                    "1",
                    "--grace-seconds",
                    "0",
                    "--json",
                ]
            )
        self.assertEqual(code, 0)
        payload = json.loads(out.getvalue())
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["limits"]["max_items"], 1)
        self.assertEqual(payload["limits"]["grace_seconds"], 0)
        self.assertEqual(payload["removed"], 2)
        self.assertEqual(payload["kept"], 1)

    def test_media_cache_settings_precedence_and_clamps(self):
        import xbot_settings

        class FakeCtx:
            def get_config(self, key, default=None):
                values = {
                    "media_cache_max_age_seconds": "60",
                    "media_cache_max_bytes": 100,
                    "media_cache_max_items": 5,
                }
                return values.get(key, default)

        captured = xbot_settings.capture_ctx_settings(FakeCtx())
        self.assertIn("media_cache_max_age_seconds", captured)
        self.assertIn("media_cache_max_bytes", captured)
        self.assertIn("media_cache_max_items", captured)
        cfg = xbot_settings.PluginConfig(settings=captured, profile_home=self.home).media_cache_cfg()
        self.assertEqual(
            cfg,
            {"max_age_seconds": 60, "max_bytes": 100, "max_items": 5, "enabled": True},
        )
        defaults = xbot_settings.PluginConfig(settings={}, profile_home=self.home).media_cache_cfg()
        self.assertEqual(
            defaults,
            {"max_age_seconds": 0, "max_bytes": 0, "max_items": 0, "enabled": False},
        )
        clamped = xbot_settings.PluginConfig(
            settings={
                "media_cache_max_age_seconds": 10**12,
                "media_cache_max_bytes": 10**13,
                "media_cache_max_items": 10**7,
            },
            profile_home=self.home,
        ).media_cache_cfg()
        self.assertEqual(
            clamped,
            {
                "max_age_seconds": 31536000,
                "max_bytes": 10737418240,
                "max_items": 100000,
                "enabled": True,
            },
        )
        malformed = xbot_settings.PluginConfig(
            settings={
                "media_cache_max_age_seconds": "not-an-int",
                "media_cache_max_bytes": "-5",
                "media_cache_max_items": "x",
            },
            profile_home=self.home,
        ).media_cache_cfg()
        self.assertEqual(
            malformed,
            {"max_age_seconds": 0, "max_bytes": 0, "max_items": 0, "enabled": False},
        )
        os.environ["XBOT_MEDIA_CACHE_MAX_AGE_SECONDS"] = "7"
        env_cfg = xbot_settings.PluginConfig(
            settings={"media_cache_max_age_seconds": 60}, profile_home=self.home
        ).media_cache_cfg()
        self.assertEqual(env_cfg["max_age_seconds"], 7)
        os.environ["XBOT_MEDIA_CACHE_MAX_AGE_SECONDS"] = "-3"
        env_clamped = xbot_settings.PluginConfig(
            settings={"media_cache_max_age_seconds": 60}, profile_home=self.home
        ).media_cache_cfg()
        self.assertEqual(env_clamped["max_age_seconds"], 0)


class MediaCacheHardeningTest(unittest.TestCase):
    ENV_KEYS = (
        "XBOT_MEDIA_CACHE_MAX_AGE_SECONDS",
        "XBOT_MEDIA_CACHE_MAX_BYTES",
        "XBOT_MEDIA_CACHE_MAX_ITEMS",
    )

    def setUp(self):
        import tempfile

        self._tmp = tempfile.TemporaryDirectory()
        self.home = os.path.realpath(self._tmp.name)
        self.root = os.path.join(self.home, "xbot", "media")
        self._saved_env = {
            key: os.environ.pop(key) for key in self.ENV_KEYS if key in os.environ
        }

    def tearDown(self):
        for key in self.ENV_KEYS:
            os.environ.pop(key, None)
        os.environ.update(self._saved_env)
        self._tmp.cleanup()

    def _write(self, path, data=b"x", mtime=None):
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "wb") as handle:
            handle.write(data)
        if mtime is not None:
            os.utime(path, (mtime, mtime))
        return path

    def test_atomic_write_and_copy_replace_leaf_symlinks(self):
        import tempfile

        with tempfile.TemporaryDirectory() as outside:
            precious = self._write(os.path.join(outside, "precious.txt"), b"outside")
            with xbot_media.media_cache_fetch(self.home) as root:
                tweet_fd = xbot_media.open_cache_subdir(root.fd, "123", create=True)
                try:
                    os.symlink(precious, "0.jpg", dir_fd=tweet_fd)
                    xbot_media.write_media_file(tweet_fd, "0.jpg", b"inside")
                    self.assertEqual(_read_bytes(precious), b"outside")
                    st = os.stat("0.jpg", dir_fd=tweet_fd, follow_symlinks=False)
                    self.assertTrue(stat.S_ISREG(st.st_mode))
                    self.assertEqual(_read_bytes(os.path.join(str(root), "123", "0.jpg")), b"inside")

                    tmp_name, tmp_fd = xbot_media.create_private_dir(tweet_fd)
                    try:
                        raw_fd = os.open(
                            "0-frame-01.jpg",
                            os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                            0o600,
                            dir_fd=tmp_fd,
                        )
                        os.write(raw_fd, b"frame")
                        os.close(raw_fd)
                        os.symlink(precious, "0-frame-01.jpg", dir_fd=tweet_fd)
                        xbot_media.copy_media_file(
                            tmp_fd, "0-frame-01.jpg", tweet_fd, "0-frame-01.jpg"
                        )
                        self.assertEqual(_read_bytes(precious), b"outside")
                        final = os.path.join(str(root), "123", "0-frame-01.jpg")
                        self.assertEqual(_read_bytes(final), b"frame")
                        self.assertFalse(
                            stat.S_ISLNK(
                                os.stat("0-frame-01.jpg", dir_fd=tweet_fd, follow_symlinks=False).st_mode
                            )
                        )
                    finally:
                        os.close(tmp_fd)
                        xbot_media.remove_tree_at(tweet_fd, tmp_name)

                    # Opening a leaf symlink for reading is refused.
                    os.symlink(precious, "evil-read.jpg", dir_fd=tweet_fd)
                    with self.assertRaises(OSError):
                        xbot_media.open_media_regular(tweet_fd, "evil-read.jpg")
                finally:
                    os.close(tweet_fd)

    def test_open_cache_subdir_racing_symlink_refused(self):
        import tempfile

        with tempfile.TemporaryDirectory() as outside:
            include = os.path.join(outside, "inside.txt")
            self._write(include, b"keep")
            real_mkdir = xbot_media.os.mkdir

            def racing_mkdir(name, mode=0o777, *, dir_fd=None):
                if name == "race":
                    os.symlink(outside, name, dir_fd=dir_fd)
                    raise FileExistsError
                return real_mkdir(name, mode, dir_fd=dir_fd)

            with xbot_media.media_cache_fetch(self.home) as root:
                with patch.object(xbot_media.os, "mkdir", side_effect=racing_mkdir):
                    with self.assertRaises(OSError):
                        xbot_media.open_cache_subdir(root.fd, "race", create=True)
            self.assertEqual(_read_bytes(include), b"keep")

    def test_root_swap_during_fetch_cannot_redirect_writes(self):
        import tempfile

        with tempfile.TemporaryDirectory() as outside:
            precious = self._write(os.path.join(outside, "keep.txt"), b"keep")
            with xbot_media.media_cache_fetch(self.home) as root:
                os.rename(os.path.join(self.home, "xbot"), os.path.join(self.home, "xbot_old"))
                os.symlink(outside, os.path.join(self.home, "xbot"))
                tweet_fd = xbot_media.open_cache_subdir(root.fd, "55", create=True)
                try:
                    xbot_media.write_media_file(tweet_fd, "0.jpg", b"data")
                finally:
                    os.close(tweet_fd)
            self.assertEqual(_read_bytes(precious), b"keep")
            self.assertEqual(os.listdir(outside), ["keep.txt"])
            self.assertEqual(
                open(
                    os.path.join(self.home, "xbot_old", "media", "55", "0.jpg"), "rb"
                ).read(),
                b"data",
            )

    def test_prune_unit_swap_after_verify_fails_closed(self):
        import tempfile

        with tempfile.TemporaryDirectory() as outside:
            outside_file = self._write(os.path.join(outside, "keep.txt"), b"keep")
            for kind in ("dir", "file"):
                home = os.path.join(self.home, kind)
                root = os.path.join(home, "xbot", "media")
                os.makedirs(root)
                if kind == "dir":
                    unit_dir = os.path.join(root, "tweet")
                    os.makedirs(unit_dir)
                    self._write(os.path.join(unit_dir, "a.jpg"), b"a", mtime=1.0)
                    os.utime(unit_dir, (1.0, 1.0))
                else:
                    self._write(os.path.join(root, "old.jpg"), b"old", mtime=1.0)
                real_verify = xbot_media._verify_node
                swapped = {"done": False}

                def racing_verify(parent_fd, node):
                    real_verify(parent_fd, node)
                    if node["name"] in ("tweet", "old.jpg") and not swapped["done"]:
                        swapped["done"] = True
                        if node["type"] == "dir":
                            os.rename(
                                "tweet", "tweet_hold",
                                src_dir_fd=parent_fd,
                                dst_dir_fd=parent_fd,
                            )
                            os.symlink(outside, "tweet", dir_fd=parent_fd)
                        else:
                            os.rename(
                                "old.jpg", "old_hold",
                                src_dir_fd=parent_fd,
                                dst_dir_fd=parent_fd,
                            )
                            os.symlink(outside_file, "old.jpg", dir_fd=parent_fd)

                with patch.object(xbot_media, "_verify_node", side_effect=racing_verify):
                    summary = xbot_media.prune_media_cache(
                        home,
                        max_age_seconds=1,
                        now=1_000_000,
                        grace_seconds=0,
                    )
                self.assertFalse(summary["ok"], kind)
                self.assertEqual(summary["removed"], 0, kind)
                self.assertEqual(summary["error_count"], 1, kind)
                self.assertEqual(summary["errors"], ["OSError(EIO)"], kind)
                self.assertTrue(os.path.exists(outside_file))
                self.assertEqual(_read_bytes(outside_file), b"keep")
                self.assertTrue(
                    os.path.exists(
                        os.path.join(root, "tweet_hold" if kind == "dir" else "old_hold")
                    )
                )

    def test_nested_child_disappearance_reports_partial_removal(self):
        root = self.root
        tweet_dir = os.path.join(root, "tweet")
        os.makedirs(tweet_dir)
        a_path = self._write(os.path.join(tweet_dir, "a.jpg"), b"a" * 10, mtime=1.0)
        b_path = self._write(os.path.join(tweet_dir, "b.jpg"), b"b" * 20, mtime=1.0)
        os.utime(tweet_dir, (1.0, 1.0))
        real_unlink = xbot_media.os.unlink

        def racing_unlink(name, *, dir_fd=None):
            if name == "b.jpg":
                raise FileNotFoundError(2, "vanished")
            return real_unlink(name, dir_fd=dir_fd)

        with patch.object(xbot_media.os, "unlink", side_effect=racing_unlink):
            summary = xbot_media.prune_media_cache(
                self.home,
                max_age_seconds=1,
                now=1_000_000,
                grace_seconds=0,
            )
        self.assertFalse(summary["ok"])
        self.assertEqual(summary["error_count"], 1)
        self.assertEqual(summary["errors"], ["FileNotFoundError(ENOENT)"])
        self.assertEqual(summary["removed"], 0)
        self.assertEqual(summary["removed_files"], 1)
        self.assertEqual(summary["removed_bytes"], 10)
        self.assertEqual(summary["kept"], 1)
        self.assertEqual(summary["kept_bytes"], 20)
        self.assertFalse(os.path.exists(a_path))
        self.assertTrue(os.path.exists(b_path))
        self.assertTrue(os.path.isdir(tweet_dir))

    def test_error_summary_cli_and_errors_do_not_leak_paths_or_secrets(self):
        import contextlib
        import io
        import json

        secret_exc = PermissionError(
            13, "failed /home/private-account/token-123456 Bearer Abcdefghijklmnop123456"
        )
        summary_text = xbot_media.safe_error_summary(secret_exc)
        self.assertEqual(summary_text, "PermissionError(EACCES)")
        self.assertNotIn("private-account", summary_text)
        self.assertNotIn("token-123456", summary_text)
        self.assertNotIn("Abcdefghijklmnop123456", summary_text)
        string_summary = xbot_media.safe_error_summary(
            "failed /tmp/private-path-123 Bearer Abcdefghijklmnop123456"
        )
        self.assertNotIn("/tmp/private-path-123", string_summary)
        self.assertNotIn("Abcdefghijklmnop123456", string_summary)
        for text in (
            "PermissionError: '/home/secret-account/file'",
            'PermissionError: "/home/secret-account/file"',
            "path=/home/secret-account/file",
            "path='/home/secret account/file'",
        ):
            cleaned = xbot_media.safe_error_summary(text)
            self.assertNotIn("secret-account", cleaned)
            self.assertNotIn("/home/", cleaned)

        os.makedirs(self.root, exist_ok=True)
        self._write(os.path.join(self.root, "old.jpg"), b"x", mtime=1.0)
        secret_error = PermissionError(13, "failed /secret-path-abc token=SUPERSECRET")
        out = io.StringIO()
        with patch.object(xbot_media.os, "unlink", side_effect=secret_error):
            with contextlib.redirect_stdout(out):
                code = xbot_media.main(
                    [
                        "prune",
                        "--profile-home",
                        self.home,
                        "--max-age-seconds",
                        "1",
                        "--grace-seconds",
                        "0",
                        "--json",
                    ]
                )
        self.assertEqual(code, 1)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["errors"], ["PermissionError(EACCES)"])
        self.assertNotIn("secret-path", out.getvalue())
        self.assertNotIn("SUPERSECRET", out.getvalue())
        self.assertNotIn("/secret-path", out.getvalue())

    def test_prune_and_cli_clamp_limits(self):
        import contextlib
        import io
        import json

        os.makedirs(self.root, exist_ok=True)
        summary = xbot_media.prune_media_cache(
            self.home,
            max_age_seconds=10**12,
            max_total_bytes=10**13,
            max_items=10**7,
            grace_seconds=0,
        )
        self.assertEqual(
            summary["limits"],
            {
                "max_age_seconds": 31536000,
                "max_bytes": 10737418240,
                "max_items": 100000,
                "grace_seconds": 0,
            },
        )
        negative = xbot_media.prune_media_cache(
            self.home,
            max_age_seconds=-5,
            max_total_bytes=-1,
            max_items=-2,
        )
        self.assertTrue(negative["noop"])
        self.assertEqual(negative["reason"], "all_limits_zero")

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = xbot_media.main(
                [
                    "prune",
                    "--profile-home",
                    self.home,
                    "--max-age-seconds",
                    str(10**12),
                    "--max-bytes",
                    str(10**13),
                    "--max-items",
                    str(10**7),
                    "--json",
                ]
            )
        self.assertEqual(code, 0)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["limits"]["max_age_seconds"], 31536000)
        self.assertEqual(payload["limits"]["max_bytes"], 10737418240)
        self.assertEqual(payload["limits"]["max_items"], 100000)

    def test_cli_uses_target_profile_settings_and_overrides_only(self):
        import contextlib
        import io
        import json
        import time

        home_a = os.path.join(self.home, "profile-a")
        home_b = os.path.join(self.home, "profile-b")
        os.makedirs(home_a)
        os.makedirs(home_b)
        with open(os.path.join(home_a, "config.yaml"), "w", encoding="utf-8") as handle:
            handle.write(
                "plugins:\n"
                "  entries:\n"
                "    xbot:\n"
                "      settings:\n"
                "        media_cache_max_items: 5\n"
            )
        with open(os.path.join(home_b, "config.yaml"), "w", encoding="utf-8") as handle:
            handle.write(
                "plugins:\n"
                "  entries:\n"
                "    xbot:\n"
                "      settings:\n"
                "        media_cache_max_items: 1\n"
            )
        root_a = os.path.join(home_a, "xbot", "media")
        root_b = os.path.join(home_b, "xbot", "media")
        os.makedirs(root_a)
        os.makedirs(root_b)
        now = time.time()
        for index in range(2):
            self._write(os.path.join(root_a, f"a{index}.jpg"), b"a", mtime=now - 100 + index)
        for index in range(3):
            self._write(os.path.join(root_b, f"b{index}.jpg"), b"b", mtime=now - 100 + index)

        import xbot_settings

        loaded_a = xbot_settings.load_profile_config_settings(home_a)
        loaded_b = xbot_settings.load_profile_config_settings(home_b)
        self.assertEqual(loaded_a.get("media_cache_max_items"), 5)
        self.assertEqual(loaded_b.get("media_cache_max_items"), 1)

        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = xbot_media.main(
                [
                    "prune",
                    "--profile-home",
                    home_b,
                    "--grace-seconds",
                    "0",
                    "--json",
                ]
            )
        self.assertEqual(code, 0)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["limits"]["max_items"], 1)
        self.assertEqual(payload["removed"], 2)
        self.assertEqual(len(os.listdir(root_a)), 2)
        self.assertEqual(
            [n for n in os.listdir(root_b) if n != xbot_media.MEDIA_CACHE_LOCK_NAME],
            ["b2.jpg"],
        )

        # Restore B to three units and confirm CLI override beats profile settings.
        for index in range(2):
            self._write(os.path.join(root_b, f"c{index}.jpg"), b"c", mtime=now - 50 + index)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = xbot_media.main(
                [
                    "prune",
                    "--profile-home",
                    home_b,
                    "--max-items",
                    "3",
                    "--grace-seconds",
                    "0",
                    "--json",
                ]
            )
        self.assertEqual(code, 0)
        payload = json.loads(out.getvalue())
        self.assertEqual(payload["limits"]["max_items"], 3)
        self.assertEqual(payload["removed"], 0)
        self.assertEqual(len(os.listdir(root_a)), 2)
        self.assertEqual(
            len([n for n in os.listdir(root_b) if n != xbot_media.MEDIA_CACHE_LOCK_NAME]),
            3,
        )

if __name__ == "__main__":
    unittest.main()
