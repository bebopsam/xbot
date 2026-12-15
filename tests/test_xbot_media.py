"""Offline tests for media URL validation, redirects, and bounded reads."""
import io
import os
import sys
import unittest
from email.message import Message
from unittest.mock import patch
from urllib.error import URLError
from urllib.request import Request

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


if __name__ == "__main__":
    unittest.main()
