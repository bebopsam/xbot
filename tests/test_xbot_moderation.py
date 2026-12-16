"""Offline deterministic tests for the optional moderation / SafetyGuard gate."""
import asyncio
import hashlib
import importlib.util
import io
import json
import logging
import os
import socket
import ssl
import stat
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError, URLError

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_events  # noqa: E402
import xbot_moderation  # noqa: E402
import xbot_operator_reply  # noqa: E402
import xbot_original  # noqa: E402
import xbot_state  # noqa: E402
import xbot_worker  # noqa: E402

if os.path.join(HERE, "tests") not in sys.path:
    sys.path.insert(0, os.path.join(HERE, "tests"))
import gateway_stub  # noqa: E402

gateway_stub.ensure_gateway_stub()
import adapter as _adapter  # noqa: E402

HAVE_GATEWAY = _adapter is not None


class FakeResponse:
    def __init__(self, body=b'{"flagged": false}', status=200, final_url=None):
        self._body = io.BytesIO(body)
        self.status = status
        self._final_url = final_url
        self.closed = False

    def read(self, size=-1):
        return self._body.read(size)

    def close(self):
        self.closed = True

    def geturl(self):
        return self._final_url

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


class _LogCapture(logging.Handler):
    def __init__(self):
        super().__init__()
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


def _base_env(td, **extra):
    env = {
        "HOME": td,
        "HERMES_HOME": td,
        "XBOT_STATE_DIR": os.path.join(td, "state"),
    }
    env.update(extra)
    return env


class NormalizeAndLocalTest(unittest.TestCase):
    def test_normalization_nfkc_casefold_controls_bidi_zerowidth_whitespace(self):
        text = "  ＢＡＤ\u202e\u200b\u200c\u200d\u2066\u2069\n\tWORD  "
        self.assertEqual(xbot_moderation.normalize_text(text), "bad word")
        self.assertEqual(xbot_moderation.normalize_text(None), "")
        self.assertEqual(xbot_moderation.normalize_text("A\u00a0B"), "a b")

    def test_normalization_strips_combining_marks_variation_selectors_cgj(self):
        marked = "b\u034f\u0301a\ufe0fd\u200b\ufe00"
        self.assertEqual(xbot_moderation.normalize_text(marked), "bad")
        # A blocklist phrase written with marks/compat glyphs normalizes the
        # same way as text carrying marks or variation selectors.
        with patch.dict(
            os.environ,
            {
                "XBOT_MODERATION_MODE": "local",
                "XBOT_MODERATION_BLOCKLIST": "b\u034fa\ufe0fd",
            },
            clear=True,
        ):
            blocked = xbot_moderation.moderate_inbound(
                "please do b\u0301ad\ufe0f now"
            )
            self.assertTrue(blocked["blocked"])
            self.assertEqual(blocked["reason"], "blocklist")

    def test_local_blocklist_blocks_normalized_obfuscated_phrase_and_allows_clean(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_MODERATION_MODE": "local",
                "XBOT_MODERATION_BLOCKLIST": "bad word, second phrase",
            },
            clear=True,
        ):
            blocked = xbot_moderation.moderate_inbound(
                "please do ＢＡＤ\u200b\n\tWORD now"
            )
            self.assertTrue(blocked["blocked"])
            self.assertEqual(blocked["reason"], "blocklist")
            self.assertEqual(blocked["mode"], "local")
            clean = xbot_moderation.moderate_inbound("a perfectly clean reply")
            self.assertTrue(clean["allowed"])
            self.assertEqual(clean["reason"], "allowed")

    def test_local_empty_or_malformed_blocklist_fails_closed_config_error(self):
        cases = [
            "",
            "   ",
            ",",
            "x" * 129,
            ",".join(f"p{i}" for i in range(101)),
            "a" * 32769,
        ]
        for raw in cases:
            with self.subTest(length=len(raw)), patch.dict(
                os.environ,
                {"XBOT_MODERATION_MODE": "local", "XBOT_MODERATION_BLOCKLIST": raw},
                clear=True,
            ):
                result = xbot_moderation.moderate_inbound("clean")
                self.assertTrue(result["blocked"])
                self.assertEqual(result["reason"], "config_error")

    def test_invalid_mode_fails_closed_config_error(self):
        for raw in ("bogus", "0", "LOCAL; rm", "remote "):
            with self.subTest(raw=raw), patch.dict(
                os.environ, {"XBOT_MODERATION_MODE": raw}, clear=True
            ):
                if raw.strip().lower() == "remote":
                    # "remote " is a valid mode spelling; missing URL is config_error.
                    pass
                result = xbot_moderation.moderate_inbound("clean")
                self.assertTrue(result["blocked"])
                self.assertEqual(result["reason"], "config_error")

    def test_off_mode_ignores_malformed_config_and_never_touches_network_or_state(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="off",
                XBOT_MODERATION_BLOCKLIST="x" * 50000,
                XBOT_MODERATION_URL="http://bad",
                XBOT_MODERATION_TIMEOUT_SECONDS="nan",
            ),
            clear=True,
        ), patch.object(
            xbot_moderation, "_resolve_remote_host", side_effect=AssertionError("network")
        ), patch.object(
            xbot_moderation, "_open_request", side_effect=AssertionError("network")
        ):
            inbound = xbot_moderation.moderate_inbound("anything")
            outbound = xbot_moderation.moderate_outbound("anything")
            recorded = xbot_moderation.record_posted_outbound("anything")
            self.assertTrue(inbound["allowed"])
            self.assertTrue(outbound["allowed"])
            self.assertFalse(recorded)
            self.assertFalse(
                os.path.exists(os.path.join(td, "state", "moderation_state.json"))
            )


class DuplicateHistoryTest(unittest.TestCase):
    def test_duplicate_history_is_hash_only_bounded_and_record_only_after_post(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ):
            profile = td
            first = xbot_moderation.moderate_outbound("Hello World", profile_home=profile)
            self.assertTrue(first["allowed"])
            self.assertTrue(
                xbot_moderation.record_posted_outbound("Hello World", profile_home=profile)
            )
            store_path = Path(td, "state", "moderation_state.json")
            self.assertTrue(store_path.exists())
            raw = store_path.read_text(encoding="utf-8")
            self.assertNotIn("Hello World", raw)
            self.assertNotIn("hello world", raw.lower())
            data = json.loads(raw)
            expected = hashlib.sha256(b"hello world").hexdigest()
            self.assertEqual(data["hashes"], [expected])
            # Same normalized text in another form is a duplicate on outbound.
            dup = xbot_moderation.moderate_outbound(
                "ＨＥＬＬＯ\u200b  world", profile_home=profile
            )
            self.assertTrue(dup["blocked"])
            self.assertEqual(dup["reason"], "duplicate")
            # Duplicate history is outbound-only; inbound is not duplicate-blocked.
            inbound = xbot_moderation.moderate_inbound("hello world", profile_home=profile)
            self.assertTrue(inbound["allowed"])
            # Blocked/blocklisted outbound text is not added to history.
            self.assertTrue(
                xbot_moderation.moderate_outbound("forbidden text", profile_home=profile)[
                    "blocked"
                ]
            )
            self.assertEqual(
                json.loads(store_path.read_text(encoding="utf-8"))["hashes"], [expected]
            )

    def test_duplicate_history_is_bounded_to_100_latest_hashes(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ):
            profile = td
            for index in range(105):
                self.assertTrue(
                    xbot_moderation.record_posted_outbound(
                        f"reply number {index}", profile_home=profile
                    )
                )
            data = json.loads(
                Path(td, "state", "moderation_state.json").read_text(encoding="utf-8")
            )
            self.assertEqual(len(data["hashes"]), 100)
            old = xbot_moderation.moderate_outbound(
                "reply number 0", profile_home=profile
            )
            recent = xbot_moderation.moderate_outbound(
                "reply number 104", profile_home=profile
            )
            self.assertTrue(old["allowed"])
            self.assertTrue(recent["blocked"])
            self.assertEqual(recent["reason"], "duplicate")

    def test_corrupt_duplicate_state_fails_closed_without_overwrite(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ):
            state_dir = Path(td, "state")
            state_dir.mkdir(parents=True, exist_ok=True)
            store = state_dir / "moderation_state.json"
            corrupt_cases = [
                "{not json",
                json.dumps([]),
                json.dumps({"version": 1}),
                json.dumps({"version": 2, "hashes": []}),
                json.dumps({"version": 1, "hashes": ["not-a-hash"]}),
                json.dumps(
                    {"version": 1, "hashes": [hashlib.sha256(b"x").hexdigest()] * 101}
                ),
            ]
            for payload in corrupt_cases:
                with self.subTest(payload=payload[:40]):
                    store.write_text(payload, encoding="utf-8")
                    result = xbot_moderation.moderate_outbound(
                        "clean reply", profile_home=td
                    )
                    self.assertTrue(result["blocked"])
                    self.assertEqual(result["reason"], "config_error")
                    self.assertFalse(
                        xbot_moderation.record_posted_outbound(
                            "clean reply", profile_home=td
                        )
                    )
                    self.assertEqual(store.read_text(encoding="utf-8"), payload)

    def test_duplicate_history_strips_combining_marks_and_variation_selectors(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ):
            self.assertTrue(
                xbot_moderation.record_posted_outbound(
                    "same\u034freply", profile_home=td
                )
            )
            dup = xbot_moderation.moderate_outbound(
                "s\u0301ame\ufe0freply\u200b", profile_home=td
            )
            self.assertTrue(dup["blocked"])
            self.assertEqual(dup["reason"], "duplicate")

    def test_record_validates_full_mode_config_before_writing(self):
        with tempfile.TemporaryDirectory() as td:
            invalid_cases = [
                {"XBOT_MODERATION_MODE": "local", "XBOT_MODERATION_BLOCKLIST": ""},
                {"XBOT_MODERATION_MODE": "remote"},
                {
                    "XBOT_MODERATION_MODE": "remote",
                    "XBOT_MODERATION_URL": "http://bad.example/check",
                },
                {
                    "XBOT_MODERATION_MODE": "remote",
                    "XBOT_MODERATION_URL": "https://moderation.example/check",
                    "XBOT_MODERATION_TIMEOUT_SECONDS": "nan",
                },
            ]
            for env in invalid_cases:
                with self.subTest(env=env), patch.dict(
                    os.environ, _base_env(td, **env), clear=True
                ):
                    self.assertFalse(
                        xbot_moderation.record_posted_outbound(
                            "clean reply", profile_home=td
                        )
                    )
                    self.assertFalse(
                        os.path.exists(
                            os.path.join(td, "state", "moderation_state.json")
                        )
                    )

    def test_profile_scoping_file_mode_and_directory_mode(self):
        with tempfile.TemporaryDirectory() as td:
            env = {
                "HOME": td,
                "HERMES_HOME": td,
                "XBOT_MODERATION_MODE": "local",
                "XBOT_MODERATION_BLOCKLIST": "forbidden",
            }
            profile_a = os.path.join(td, "profile-a")
            profile_b = os.path.join(td, "profile-b")
            os.makedirs(profile_a, mode=0o700)
            os.makedirs(profile_b, mode=0o700)
            with patch.dict(os.environ, env, clear=True):
                self.assertTrue(
                    xbot_moderation.record_posted_outbound(
                        "profile scoped reply", profile_home=profile_a
                    )
                )
                self.assertTrue(
                    xbot_moderation.record_posted_outbound(
                        "other profile reply", profile_home=profile_b
                    )
                )
                dup_a = xbot_moderation.moderate_outbound(
                    "profile scoped reply", profile_home=profile_a
                )
                dup_b = xbot_moderation.moderate_outbound(
                    "other profile reply", profile_home=profile_b
                )
                clean_b = xbot_moderation.moderate_outbound(
                    "profile scoped reply", profile_home=profile_b
                )
                clean_a = xbot_moderation.moderate_outbound(
                    "other profile reply", profile_home=profile_a
                )
            self.assertEqual(dup_a["reason"], "duplicate")
            self.assertEqual(dup_b["reason"], "duplicate")
            self.assertTrue(clean_b["allowed"])
            self.assertTrue(clean_a["allowed"])
            for profile in (profile_a, profile_b):
                state_dir = Path(profile, "xbot")
                store = state_dir / "moderation_state.json"
                self.assertTrue(store.exists())
                self.assertEqual(
                    stat.S_IMODE(os.stat(store).st_mode), 0o600
                )
                self.assertEqual(
                    stat.S_IMODE(os.stat(state_dir).st_mode), 0o700
                )

    def test_unwritable_or_bad_state_path_fails_closed(self):
        with tempfile.TemporaryDirectory() as td:
            bad_state = Path(td, "state-file")
            bad_state.write_text("not a dir", encoding="utf-8")
            with patch.dict(
                os.environ,
                _base_env(
                    td,
                    XBOT_MODERATION_MODE="local",
                    XBOT_MODERATION_BLOCKLIST="forbidden",
                )
                | {"XBOT_STATE_DIR": str(bad_state)},
                clear=True,
            ):
                blocked = xbot_moderation.moderate_outbound(
                    "clean reply", profile_home=td
                )
                self.assertTrue(blocked["blocked"])
                self.assertEqual(blocked["reason"], "config_error")
                self.assertFalse(
                    xbot_moderation.record_posted_outbound(
                        "clean reply", profile_home=td
                    )
                )


class AdminConfigStateTest(unittest.TestCase):
    def test_moderation_settings_are_process_env_only_not_profile_dotenv(self):
        with tempfile.TemporaryDirectory() as td:
            Path(td, ".env").write_text(
                "XBOT_MODERATION_MODE=local\n"
                "XBOT_MODERATION_BLOCKLIST=forbidden\n",
                encoding="utf-8",
            )
            env = {"HOME": td, "HERMES_HOME": td, "PATH": os.environ.get("PATH", "")}
            with patch.dict(os.environ, env, clear=True):
                result = xbot_moderation.moderate_inbound(
                    "forbidden text", profile_home=td
                )
                self.assertTrue(result["allowed"])
                self.assertEqual(result["mode"], "off")
                self.assertEqual(xbot_moderation.status()["mode"], "off")

    def test_status_redacts_phrases_urls_and_exception_details(self):
        with patch.dict(
            os.environ,
            {
                "XBOT_MODERATION_MODE": "local",
                "XBOT_MODERATION_BLOCKLIST": "SECRET_PHRASE_ONE, two",
            },
            clear=True,
        ):
            status = xbot_moderation.status()
            rendered = json.dumps(status)
            self.assertEqual(status["mode"], "local")
            self.assertTrue(status["configured"])
            self.assertEqual(status["blocklist_phrases"], 2)
            self.assertNotIn("SECRET_PHRASE_ONE", rendered)
        with patch.dict(
            os.environ,
            {
                "XBOT_MODERATION_MODE": "remote",
                "XBOT_MODERATION_URL": "https://moderation.example/check?token=SECRET_URL_TOKEN",
                "XBOT_MODERATION_TIMEOUT_SECONDS": "4",
            },
            clear=True,
        ):
            status = xbot_moderation.status()
            rendered = json.dumps(status)
            self.assertTrue(status["configured"])
            self.assertEqual(status["timeout_seconds"], 4.0)
            self.assertNotIn("SECRET_URL_TOKEN", rendered)
            self.assertNotIn("moderation.example", rendered)
        with patch.dict(
            os.environ,
            {"XBOT_MODERATION_MODE": "SECRET_INVALID_MODE"},
            clear=True,
        ):
            status = xbot_moderation.status()
            self.assertEqual(status["mode"], "invalid")
            self.assertFalse(status["configured"])
            self.assertEqual(status["error"], "config_error")
            self.assertNotIn("SECRET_INVALID_MODE", json.dumps(status))


class RemoteConfigTest(unittest.TestCase):
    def _remote_env(self, url="https://moderation.example/check?v=1", timeout="5"):
        env = {
            "XBOT_MODERATION_MODE": "remote",
            "XBOT_MODERATION_URL": url,
            "XBOT_MODERATION_TIMEOUT_SECONDS": timeout,
        }
        return env

    def test_remote_url_validation_matrix_rejects_as_config_error(self):
        bad_urls = [
            "",
            "not a url",
            "http://moderation.example/check",
            "ftp://moderation.example/check",
            "https://user:pass@moderation.example/check",
            "https://user@moderation.example/check",
            "https://moderation.example:8443/check",
            "https://moderation.example:443/check",
            "https:///check",
            "https://moderation.example/check with space",
            "https://moderation.example\\@evil.example/check",
            "https://[bad/check",
        ]
        for url in bad_urls:
            with self.subTest(url=url), patch.dict(
                os.environ, self._remote_env(url=url), clear=True
            ), patch.object(
                xbot_moderation, "_resolve_remote_host", side_effect=AssertionError
            ), patch.object(
                xbot_moderation, "_open_request", side_effect=AssertionError
            ):
                result = xbot_moderation.moderate_inbound("clean")
                self.assertTrue(result["blocked"])
                self.assertEqual(result["reason"], "config_error")

    def test_remote_timeout_validation_bounds_and_nan_like_values(self):
        for timeout in ("nan", "NaN", "inf", "-inf", "infinity", "abc", "0", "0.5", "15.1", "30"):
            with self.subTest(timeout=timeout), patch.dict(
                os.environ, self._remote_env(timeout=timeout), clear=True
            ), patch.object(
                xbot_moderation, "_resolve_remote_host", side_effect=AssertionError
            ):
                result = xbot_moderation.moderate_inbound("clean")
                self.assertTrue(result["blocked"])
                self.assertEqual(result["reason"], "config_error")
        for timeout in ("1", "5", "15", ""):
            with self.subTest(ok_timeout=timeout), patch.dict(
                os.environ, self._remote_env(timeout=timeout), clear=True
            ), patch.object(
                xbot_moderation, "_resolve_remote_host", return_value=["93.184.216.34"]
            ), patch.object(
                xbot_moderation,
                "_open_request",
                return_value=FakeResponse(b'{"flagged": false}'),
            ):
                self.assertTrue(xbot_moderation.moderate_inbound("clean")["allowed"])

    def test_ssrf_address_classification_matrix(self):
        blocked = [
            "127.0.0.1",
            "10.0.0.1",
            "172.16.0.1",
            "192.168.1.1",
            "169.254.169.254",
            "0.0.0.0",
            "224.0.0.1",
            "100.64.0.1",
            "198.18.0.1",
            "::1",
            "fe80::1",
            "fc00::1",
            "ff02::1",
            "::",
            "::ffff:127.0.0.1",
            "2001:db8::1",
        ]
        for address in blocked:
            with self.subTest(address=address):
                self.assertTrue(xbot_moderation._is_disallowed_address(address))
        for address in ("93.184.216.34", "2606:4700:4700::1111"):
            with self.subTest(address=address):
                self.assertFalse(xbot_moderation._is_disallowed_address(address))

    def test_remote_dns_private_loopback_ipv6_and_resolution_fail_are_remote_error(self):
        cases = [
            [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))],
            [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("10.1.2.3", 443))],
            [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("169.254.169.254", 443))],
            [(socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::1", 443, 0, 0))],
            [(socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("fe80::1", 443, 0, 0))],
            [(socket.AF_INET6, socket.SOCK_STREAM, 6, "", ("::ffff:10.0.0.1", 443, 0, 0))],
            [],
        ]
        for infos in cases:
            with self.subTest(infos=infos), patch.dict(
                os.environ, self._remote_env(), clear=True
            ), patch.object(
                xbot_moderation.socket, "getaddrinfo", return_value=infos
            ), patch.object(
                xbot_moderation, "_open_request", side_effect=AssertionError("no request")
            ):
                result = xbot_moderation.moderate_inbound("clean")
                self.assertTrue(result["blocked"])
                self.assertEqual(result["reason"], "remote_error")
        with patch.dict(os.environ, self._remote_env(), clear=True), patch.object(
            xbot_moderation.socket, "getaddrinfo", side_effect=socket.gaierror("no dns")
        ), patch.object(
            xbot_moderation, "_open_request", side_effect=AssertionError("no request")
        ):
            result = xbot_moderation.moderate_inbound("clean")
            self.assertEqual(result["reason"], "remote_error")

    def test_remote_ipv6_literal_url_loopback_fails_remote_error(self):
        with patch.dict(
            os.environ, self._remote_env(url="https://[::1]/check"), clear=True
        ), patch.object(
            xbot_moderation, "_open_request", side_effect=AssertionError("no request")
        ):
            result = xbot_moderation.moderate_inbound("clean")
            self.assertTrue(result["blocked"])
            self.assertEqual(result["reason"], "remote_error")


class RemoteRequestTest(unittest.TestCase):
    URL = "https://moderation.example/check"

    def setUp(self):
        self._td = tempfile.TemporaryDirectory()
        self.td = self._td.name

    def tearDown(self):
        self._td.cleanup()

    def _run(self, response=None, side_effect=None, text="hello world", envex=None, resolver=None):
        env = _base_env(
            self.td,
            XBOT_MODERATION_MODE="remote",
            XBOT_MODERATION_URL=self.URL,
            XBOT_MODERATION_TIMEOUT_SECONDS="4",
        )
        if envex:
            env.update(envex)
        calls = []

        def fake_open(req, timeout):
            calls.append((req, timeout))
            if side_effect is not None:
                raise side_effect
            return response

        with patch.dict(os.environ, env, clear=True), patch.object(
            xbot_moderation, "_resolve_remote_host", return_value=resolver or ["93.184.216.34"]
        ) as resolve, patch.object(
            xbot_moderation, "_open_request", side_effect=fake_open
        ):
            result = xbot_moderation.moderate_inbound(text)
        return result, calls, resolve

    def test_remote_minimal_payload_headers_and_allow(self):
        result, calls, resolve = self._run(
            response=FakeResponse(b'{"flagged": false}')
        )
        self.assertTrue(result["allowed"])
        self.assertEqual(result["reason"], "allowed")
        resolve.assert_called_once_with("moderation.example")
        self.assertEqual(len(calls), 1)
        req, timeout = calls[0]
        self.assertEqual(req.get_method(), "POST")
        self.assertEqual(req.full_url, self.URL)
        self.assertEqual(timeout, 4.0)
        payload = json.loads(req.data.decode("utf-8"))
        self.assertEqual(payload, {"text": "hello world"})
        self.assertEqual(req.get_header("Content-type"), "application/json")
        self.assertEqual(req.get_header("Accept-encoding"), "identity")
        self.assertIsNone(req.get_header("Authorization"))
        self.assertNotIn("secret", req.data.decode("utf-8").lower())

    def test_remote_flagged_true_blocks_remote_flagged(self):
        result, _, _ = self._run(response=FakeResponse(b'{"flagged": true}'))
        self.assertTrue(result["blocked"])
        self.assertEqual(result["reason"], "remote_flagged")

    def test_strict_response_schema_rejects_malformed_extra_ambiguous(self):
        bodies = [
            b"",
            b"not json",
            b"null",
            b"[]",
            b"true",
            b"{}",
            b'{"flagged": true, "extra": 1}',
            b'{"flagged": "true"}',
            b'{"flagged": 1}',
            b'{"flagged": 0}',
            b'{"flagged": null}',
            b'{"flagged": false, "flagged": true}',
            b'{"flagged": false}{"flagged": true}',
            b"\xff\xfe",
        ]
        for body in bodies:
            with self.subTest(body=body):
                result, _, _ = self._run(response=FakeResponse(body))
                self.assertTrue(result["blocked"])
                self.assertEqual(result["reason"], "remote_error")

    def test_remote_response_size_bound_and_non_2xx_and_redirect_and_timeout(self):
        oversized = b'{"flagged": false}' + b" " * 9000
        result, _, _ = self._run(response=FakeResponse(oversized))
        self.assertEqual(result["reason"], "remote_error")
        result, _, _ = self._run(
            response=FakeResponse(b'{"flagged": false}', status=500)
        )
        self.assertEqual(result["reason"], "remote_error")
        result, _, _ = self._run(
            response=FakeResponse(
                b'{"flagged": false}', final_url="https://evil.example/other"
            )
        )
        self.assertEqual(result["reason"], "remote_error")
        for exc in (
            HTTPError(self.URL, 302, "Found", {}, None),
            HTTPError(self.URL, 500, "error", {}, None),
            URLError("timeout"),
            TimeoutError("timed out"),
        ):
            with self.subTest(exc=type(exc).__name__):
                result, _, _ = self._run(side_effect=exc)
                self.assertEqual(result["reason"], "remote_error")

    def test_redirect_handler_disables_redirects(self):
        handler = xbot_moderation._NoRedirectHandler()
        self.assertIsNone(
            handler.redirect_request(None, None, 302, "Found", {}, "https://evil.example/")
        )

    def test_remote_oversize_input_fails_closed_without_network(self):
        result, calls, resolve = self._run(
            response=FakeResponse(b'{"flagged": false}'),
            text="x" * (xbot_moderation.MAX_REMOTE_TEXT_CHARS + 1),
        )
        self.assertTrue(result["blocked"])
        self.assertEqual(result["reason"], "remote_error")
        self.assertEqual(calls, [])
        resolve.assert_not_called()

    def test_remote_logs_never_contain_raw_text_response_or_exception_secrets(self):
        logger = logging.getLogger("plugins.platforms.xbot.moderation")
        capture = _LogCapture()
        logger.addHandler(capture)
        try:
            secret_text = "SUPER SECRET TWEET BODY 12345"
            result, _, _ = self._run(
                response=FakeResponse(b'{"flagged": "SECRET RESPONSE BODY"}'),
                text=secret_text,
                envex={"XBOT_MODERATION_MODE": "local", "XBOT_MODERATION_BLOCKLIST": secret_text},
            )
            local, _, _ = self._run_logged_local(secret_text, capture)
            self.assertTrue(local["blocked"])
            self.assertEqual(local["reason"], "blocklist")
            result2, _, _ = self._run(
                side_effect=URLError(f"failed with SECRET_HEADER {secret_text}"),
                text=secret_text,
            )
            self.assertEqual(result2["reason"], "remote_error")
        finally:
            logger.removeHandler(capture)
        joined = "\n".join(capture.messages)
        self.assertNotIn(secret_text, joined)
        self.assertNotIn("SECRET RESPONSE BODY", joined)
        self.assertNotIn("SECRET_HEADER", joined)
        self.assertIn("blocklist", joined)
        self.assertIn("remote_error", joined)

    def _run_logged_local(self, text, _capture):
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST=text,
            ),
            clear=True,
        ):
            return xbot_moderation.moderate_inbound(text), [], None

    def test_remote_dns_flapping_pins_validated_ip_without_re_resolving(self):
        public = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))]
        private = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("127.0.0.1", 443))]
        captured = []

        def fake_open(req, timeout):
            captured.append(req)
            return FakeResponse(b'{"flagged": false}')

        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL=self.URL,
                XBOT_MODERATION_TIMEOUT_SECONDS="4",
            ),
            clear=True,
        ), patch.object(
            xbot_moderation.socket, "getaddrinfo", side_effect=[public, private]
        ) as dns, patch.object(xbot_moderation, "_open_request", side_effect=fake_open):
            result = xbot_moderation.moderate_inbound("hello")
        self.assertTrue(result["allowed"])
        self.assertEqual(dns.call_count, 1)
        self.assertEqual(len(captured), 1)
        self.assertEqual(captured[0]._xbot_pinned_ip, "93.184.216.34")
        self.assertEqual(captured[0]._xbot_allowed_ips, ("93.184.216.34",))
        self.assertEqual(captured[0].get_header("Host"), "moderation.example")

    def test_opener_disables_env_proxies_and_uses_pinned_handler(self):
        from urllib.request import ProxyHandler

        proxy_env = {
            "HTTP_PROXY": "http://127.0.0.1:9",
            "HTTPS_PROXY": "http://127.0.0.1:9",
            "ALL_PROXY": "socks5://127.0.0.1:9",
            "http_proxy": "http://127.0.0.1:9",
            "https_proxy": "http://127.0.0.1:9",
        }
        with patch.dict(os.environ, proxy_env, clear=False):
            opener = xbot_moderation._build_opener(
                "93.184.216.34",
                ["93.184.216.34"],
                "moderation.example",
                time.monotonic() + 5,
            )
        proxy_handlers = [
            handler for handler in opener.handlers if isinstance(handler, ProxyHandler)
        ]
        for handler in proxy_handlers:
            self.assertEqual(handler.proxies, {})
            self.assertNotIn("127.0.0.1:9", repr(handler.proxies))
        self.assertFalse(
            any(
                getattr(handler, "proxies", None)
                for handler in opener.handlers
                if getattr(handler, "proxies", None)
            )
        )
        self.assertTrue(
            any(
                isinstance(handler, xbot_moderation._PinnedHTTPSHandler)
                for handler in opener.handlers
            )
        )

    def test_pinned_connection_connects_to_ip_with_sni_and_peer_check(self):
        class FakeSocket:
            def __init__(self, peer="93.184.216.34"):
                self.peer = peer
                self.timeout = None
                self.closed = False
                self._io_refs = 0

            def getpeername(self):
                return (self.peer, 443)

            def settimeout(self, value):
                self.timeout = value

            def close(self):
                self.closed = True

        class FakeContext:
            verify_mode = ssl.CERT_REQUIRED
            check_hostname = True

            def __init__(self):
                self.calls = []

            def wrap_socket(self, sock, server_hostname=None):
                self.calls.append((sock, server_hostname))
                return FakeSocket(sock.peer)

        context = FakeContext()
        raw = FakeSocket("93.184.216.34")
        with patch.object(
            xbot_moderation.socket, "create_connection", return_value=raw
        ) as create, patch.object(
            xbot_moderation.socket, "getaddrinfo", side_effect=AssertionError("no dns")
        ):
            conn = xbot_moderation._PinnedHTTPSConnection(
                "moderation.example",
                pinned_ip="93.184.216.34",
                allowed_ips=["93.184.216.34"],
                server_hostname="moderation.example",
                deadline=time.monotonic() + 5,
                context=context,
            )
            conn.connect()
        self.assertEqual(create.call_args.args[0], ("93.184.216.34", 443))
        self.assertGreater(create.call_args.kwargs["timeout"], 0)
        self.assertEqual(len(context.calls), 1)
        self.assertEqual(context.calls[0][1], "moderation.example")
        self.assertIsInstance(conn.sock, xbot_moderation._DeadlineSocketAdapter)
        mismatched = FakeSocket("10.0.0.1")
        context2 = FakeContext()
        with patch.object(
            xbot_moderation.socket, "create_connection", return_value=mismatched
        ):
            conn2 = xbot_moderation._PinnedHTTPSConnection(
                "moderation.example",
                pinned_ip="93.184.216.34",
                allowed_ips=["93.184.216.34"],
                server_hostname="moderation.example",
                deadline=time.monotonic() + 5,
                context=context2,
            )
            with self.assertRaises(ssl.SSLError):
                conn2.connect()
        self.assertEqual(context2.calls, [])
        self.assertTrue(mismatched.closed)
        expired = FakeSocket()
        with patch.object(
            xbot_moderation.socket, "create_connection"
        ) as expired_create:
            conn3 = xbot_moderation._PinnedHTTPSConnection(
                "moderation.example",
                pinned_ip="93.184.216.34",
                allowed_ips=["93.184.216.34"],
                server_hostname="moderation.example",
                deadline=time.monotonic() - 1,
                context=FakeContext(),
            )
            with self.assertRaises(TimeoutError):
                conn3.connect()
            expired_create.assert_not_called()

    def test_deadline_socket_adapter_enforces_monotonic_deadline(self):
        class FakeSocket:
            def __init__(self):
                self.timeouts = []
                self._io_refs = 0

            def settimeout(self, value):
                self.timeouts.append(value)

            def recv_into(self, buf, n=0):
                return 0

        sock = FakeSocket()
        adapter = xbot_moderation._DeadlineSocketAdapter(sock, time.monotonic() + 5)
        self.assertEqual(adapter.recv_into(bytearray(4)), 0)
        self.assertTrue(sock.timeouts)
        self.assertGreater(sock.timeouts[-1], 0)
        expired = xbot_moderation._DeadlineSocketAdapter(
            sock, time.monotonic() - 1
        )
        with self.assertRaises(TimeoutError):
            expired.recv_into(bytearray(4))

    def test_slow_drip_response_exceeds_total_deadline_fast(self):
        clock = {"now": 1000.0}
        chunks = [b'{"fla', b'gged": ', b"false}"]

        class DripResponse:
            status = 200

            def read(self, size=-1):
                clock["now"] += 3.0
                if chunks:
                    return chunks.pop(0)
                return b""

            def close(self):
                return None

        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL=self.URL,
                XBOT_MODERATION_TIMEOUT_SECONDS="5",
            ),
            clear=True,
        ), patch.object(
            xbot_moderation.time, "monotonic", side_effect=lambda: clock["now"]
        ), patch.object(
            xbot_moderation, "_resolve_remote_host", return_value=["93.184.216.34"]
        ), patch.object(
            xbot_moderation, "_open_request", return_value=DripResponse()
        ):
            result = xbot_moderation.moderate_inbound("hello")
        self.assertTrue(result["blocked"])
        self.assertEqual(result["reason"], "remote_error")

    def test_dns_deadline_exceeded_fails_closed(self):
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL=self.URL,
                XBOT_MODERATION_TIMEOUT_SECONDS="1",
            ),
            clear=True,
        ), patch.object(
            xbot_moderation, "_resolve_remote_host"
        ) as resolve, patch.object(
            xbot_moderation, "_open_request"
        ) as open_req, patch.object(
            xbot_moderation, "MIN_TIMEOUT_SECONDS", 0.05
        ), patch.dict(
            os.environ, {"XBOT_MODERATION_TIMEOUT_SECONDS": "0.05"}, clear=False
        ):
            resolve.side_effect = lambda host: time.sleep(0.2) or ["93.184.216.34"]
            result = xbot_moderation.moderate_inbound("hello")
        self.assertTrue(result["blocked"])
        self.assertEqual(result["reason"], "remote_error")
        open_req.assert_not_called()

    def test_lone_surrogate_text_fails_closed_remote_error_without_network(self):
        for direction in ("inbound", "outbound"):
            with self.subTest(direction=direction), patch.dict(
                os.environ,
                _base_env(
                    self.td,
                    XBOT_MODERATION_MODE="remote",
                    XBOT_MODERATION_URL=self.URL,
                ),
                clear=True,
            ), patch.object(
                xbot_moderation, "_resolve_remote_host", side_effect=AssertionError("dns")
            ), patch.object(
                xbot_moderation, "_open_request", side_effect=AssertionError("net")
            ):
                if direction == "inbound":
                    result = xbot_moderation.moderate_inbound("bad \ud800 text")
                else:
                    result = xbot_moderation.moderate_outbound(
                        "bad \ud800 text", profile_home=self.td
                    )
                self.assertTrue(result["blocked"])
                self.assertEqual(result["reason"], "remote_error")

    def test_open_request_requires_pinned_target(self):
        from urllib.request import Request

        with self.assertRaises(xbot_moderation._RemoteError):
            xbot_moderation._open_request(Request("https://moderation.example/check"), 1)


class WorkerIntegrationTest(unittest.TestCase):
    def test_collect_actionable_skips_blocked_inbound_and_keeps_clean(self):
        data = {
            "data": [
                {
                    "id": "10",
                    "author_id": "1",
                    "conversation_id": "10",
                    "text": "please do forbidden thing",
                },
                {
                    "id": "11",
                    "author_id": "1",
                    "conversation_id": "11",
                    "text": "clean question",
                },
            ],
            "includes": {"users": [{"id": "1", "username": "alice"}]},
        }
        cfg = {
            "allowlist": ["alice"],
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
        }
        state = {"replied_ids": [], "per_user_day": {}, "counts": {}}
        skips = []
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(xbot_worker, "owner_thread_check", return_value=(True, "")):
            actionable, max_id = xbot_worker.collect_actionable(
                cfg, state, data, skips=skips, profile_home=td
            )
        self.assertEqual([item["tweet"]["id"] for item in actionable], ["11"])
        self.assertEqual(max_id, "11")
        self.assertEqual(len(skips), 1)
        self.assertIn("blocklist", skips[0]["reason"])

    def test_run_once_blocks_inbound_before_draft_or_approval(self):
        import contextlib

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_DRY_RUN="0",
                XBOT_ALLOWLIST="alice",
                XBOT_USER_ID="42",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value={
                "data": [
                    {
                        "id": "10",
                        "author_id": "1",
                        "conversation_id": "10",
                        "text": "forbidden mention",
                    },
                    {
                        "id": "11",
                        "author_id": "2",
                        "conversation_id": "11",
                        "text": "forbidden from stranger",
                    },
                ],
                "includes": {
                    "users": [
                        {"id": "1", "username": "alice"},
                        {"id": "2", "username": "stranger"},
                    ]
                },
            }
        ), patch.object(xbot_worker, "generate_reply") as generate, patch.object(
            xbot_worker.xbot_approval, "submit_reply_request"
        ) as submit, patch.object(
            xbot_worker.xbot_xapi, "post_tweet"
        ) as post, patch.object(
            xbot_worker.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(
            xbot_worker.xbot_state, "load", return_value={
                "since_id": None,
                "replied_ids": [],
                "claims": {},
                "per_user_day": {},
                "counts": {},
            }
        ), patch.object(
            xbot_worker.xbot_state, "save"
        ):
            report = xbot_worker.run_once(profile_home=td)
        self.assertEqual(report["posted"], 0)
        self.assertEqual(report["moderation_blocked"], 2)
        self.assertEqual(report["skipped"], 2)
        generate.assert_not_called()
        submit.assert_not_called()
        post.assert_not_called()

    def test_run_once_blocks_outbound_without_post_counters_or_hash(self):
        import contextlib

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_DRY_RUN="0",
                XBOT_ALLOWLIST="alice",
                XBOT_USER_ID="42",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi, "get_mentions", return_value={
                "data": [
                    {
                        "id": "10",
                        "author_id": "1",
                        "conversation_id": "10",
                        "text": "clean question",
                    }
                ],
                "includes": {"users": [{"id": "1", "username": "alice"}]},
            }
        ), patch.object(
            xbot_worker, "generate_reply", return_value="a forbidden draft"
        ) as generate, patch.object(
            xbot_worker.xbot_xapi, "post_tweet"
        ) as post, patch.object(
            xbot_worker.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(
            xbot_worker.xbot_state, "load", return_value={
                "since_id": None,
                "replied_ids": [],
                "claims": {},
                "per_user_day": {},
                "counts": {},
            }
        ), patch.object(
            xbot_worker.xbot_state, "save"
        ):
            report = xbot_worker.run_once(profile_home=td)
        self.assertEqual(report["posted"], 0)
        self.assertEqual(report["moderation_blocked"], 1)
        self.assertIn("blocklist", report["errors"][0])
        generate.assert_called_once()
        post.assert_not_called()
        self.assertFalse(
            os.path.exists(os.path.join(td, "state", "moderation_state.json"))
        )

    def test_run_once_records_duplicate_hash_only_after_live_post(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_DRY_RUN="0",
                XBOT_ALLOWLIST="alice",
                XBOT_USER_ID="42",
                XBOT_MAX_REPLIES_PER_USER_DAY="5",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ):
            def mentions(tweet_id):
                return {
                    "data": [
                        {
                            "id": tweet_id,
                            "author_id": "1",
                            "conversation_id": tweet_id,
                            "text": "clean question",
                        }
                    ],
                    "includes": {"users": [{"id": "1", "username": "alice"}]},
                }

            with patch.object(
                xbot_worker.xbot_xapi, "credentials_present", return_value=True
            ), patch.object(
                xbot_worker.xbot_xapi,
                "get_mentions",
                side_effect=[mentions("10"), mentions("11")],
            ), patch.object(
                xbot_worker, "generate_reply", return_value="same clean reply"
            ), patch.object(
                xbot_worker.xbot_xapi,
                "post_tweet",
                return_value={"data": {"id": "r1"}},
            ) as post:
                first = xbot_worker.run_once(profile_home=td)
                self.assertEqual(first["posted"], 1)
                self.assertEqual(post.call_count, 1)
                self.assertTrue(
                    os.path.exists(
                        os.path.join(td, "state", "moderation_state.json")
                    )
                )
                second = xbot_worker.run_once(profile_home=td)
            self.assertEqual(second["posted"], 0)
            self.assertEqual(second["moderation_blocked"], 1)
            self.assertIn("duplicate", second["errors"][0])
            self.assertEqual(post.call_count, 1)
            state = xbot_state.load(profile_home=td)
            self.assertEqual(state["replied_ids"], ["10"])
            self.assertEqual(state["counts"]["replies"], 1)

    def test_run_once_off_mode_ignores_moderation_and_writes_no_moderation_state(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_DRY_RUN="0",
                XBOT_ALLOWLIST="alice",
                XBOT_USER_ID="42",
                XBOT_MODERATION_MODE="off",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_mentions",
            return_value={
                "data": [
                    {
                        "id": "10",
                        "author_id": "1",
                        "conversation_id": "10",
                        "text": "forbidden mention",
                    }
                ],
                "includes": {"users": [{"id": "1", "username": "alice"}]},
            },
        ), patch.object(
            xbot_worker, "generate_reply", return_value="forbidden draft"
        ), patch.object(
            xbot_worker.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "r1"}},
        ) as post:
            report = xbot_worker.run_once(profile_home=td)
        self.assertEqual(report["posted"], 1)
        post.assert_called_once()
        self.assertFalse(
            os.path.exists(os.path.join(td, "state", "moderation_state.json"))
        )

    def test_run_once_dry_run_does_not_disclose_outbound_draft_to_remote(self):
        payloads = []

        def fake_open(req, timeout):
            payloads.append(json.loads(req.data.decode("utf-8")))
            return FakeResponse(b'{"flagged": false}')

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_DRY_RUN="1",
                XBOT_ALLOWLIST="alice",
                XBOT_USER_ID="42",
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL="https://moderation.example/check",
                XBOT_MODERATION_TIMEOUT_SECONDS="2",
            ),
            clear=True,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_mentions",
            return_value={
                "data": [
                    {
                        "id": "10",
                        "author_id": "1",
                        "conversation_id": "10",
                        "text": "clean mention text",
                    }
                ],
                "includes": {"users": [{"id": "1", "username": "alice"}]},
            },
        ), patch.object(
            xbot_worker, "generate_reply", return_value="PRIVATE DRAFT TEXT"
        ), patch.object(
            xbot_moderation,
            "_resolve_remote_host",
            return_value=["93.184.216.34"],
        ), patch.object(xbot_moderation, "_open_request", side_effect=fake_open):
            report = xbot_worker.run_once(profile_home=td)
        self.assertEqual(len(report["previews"]), 1)
        self.assertEqual(report["previews"][0]["text"], "PRIVATE DRAFT TEXT")
        self.assertEqual(payloads, [{"text": "clean mention text"}])

    def test_run_once_non_allowlisted_approval_moderates_once_remote(self):
        calls = []

        def fake_open(req, timeout):
            calls.append(json.loads(req.data.decode("utf-8")))
            return FakeResponse(b'{"flagged": false}')

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_DRY_RUN="0",
                XBOT_ALLOWLIST="alice",
                XBOT_USER_ID="42",
                XBOT_APPROVAL_MODE="on",
                XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
                XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL="https://moderation.example/check",
                XBOT_MODERATION_TIMEOUT_SECONDS="2",
            ),
            clear=True,
        ), patch.object(
            xbot_worker.xbot_xapi, "credentials_present", return_value=True
        ), patch.object(
            xbot_worker.xbot_xapi,
            "get_mentions",
            return_value={
                "data": [
                    {
                        "id": "10",
                        "author_id": "2",
                        "conversation_id": "10",
                        "text": "clean stranger mention",
                    }
                ],
                "includes": {"users": [{"id": "2", "username": "stranger"}]},
            },
        ), patch.object(
            xbot_moderation,
            "_resolve_remote_host",
            return_value=["93.184.216.34"],
        ), patch.object(xbot_moderation, "_open_request", side_effect=fake_open):
            report = xbot_worker.run_once(profile_home=td)
            import xbot_approval

            requests = xbot_approval.ApprovalBroker(
                profile_home=td
            ).list_requests()
        self.assertEqual(report["skipped"], 1)
        self.assertEqual(calls, [{"text": "clean stranger mention"}])
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0]["tweet_id"], "10")


def _event(text="hi @bot", author="alice", tweet_id="111", uuid="evt-1"):
    return {
        "data": {
            "event_type": "post.mention.create",
            "event_uuid": uuid,
            "filter": {"user_id": "1"},
            "payload": {
                "id": tweet_id,
                "author_id": "42",
                "conversation_id": tweet_id,
                "text": text,
            },
            "includes": {"users": [{"id": "42", "username": author}]},
        }
    }


class EventsIntegrationTest(unittest.TestCase):
    def _cfg(self, **kw):
        cfg = {
            "allowlist": ["alice"],
            "max_day": 20,
            "max_user_day": 5,
            "dry_run": False,
            "allow_urls": False,
        }
        cfg.update(kw)
        return cfg

    def test_is_actionable_blocks_moderated_text(self):
        norm = xbot_events.normalize_event(_event(text="forbidden words"))
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ):
            ok, reason = xbot_events.is_actionable(norm, self._cfg(), profile_home=td)
        self.assertFalse(ok)
        self.assertEqual(reason, "blocklist")

    def test_handle_event_blocks_inbound_before_draft_and_approval(self):
        import contextlib

        for author, extra in (("alice", {}), ("stranger", {"approval": True})):
            with self.subTest(author=author), tempfile.TemporaryDirectory() as td, patch.dict(
                os.environ,
                _base_env(
                    td,
                    XBOT_MODERATION_MODE="local",
                    XBOT_MODERATION_BLOCKLIST="forbidden",
                    XBOT_APPROVAL_MODE="on" if extra.get("approval") else "off",
                    XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
                    XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
                ),
                clear=True,
            ), patch.object(
                xbot_events.xbot_worker, "generate_reply"
            ) as generate, patch.object(
                xbot_events.xbot_approval, "submit_reply_request"
            ) as submit, patch.object(
                xbot_events.xbot_state, "exclusive", return_value=contextlib.nullcontext()
            ), patch.object(
                xbot_events.xbot_state,
                "load",
                return_value={
                    "since_id": None,
                    "replied_ids": [],
                    "claims": {},
                    "per_user_day": {},
                    "counts": {},
                    "seen_event_uuids": [],
                },
            ), patch.object(
                xbot_events.xbot_state, "save"
            ):
                norm = xbot_events.normalize_event(
                    _event(text="forbidden mention", author=author)
                )
                result = xbot_events.handle_event(
                    norm, self._cfg(), profile_home=td
                )
            self.assertFalse(result["handled"])
            self.assertEqual(result["reason"], "blocklist")
            generate.assert_not_called()
            submit.assert_not_called()

    def test_handle_event_blocks_outbound_and_does_not_post_or_save_counters(self):
        import contextlib

        state = {
            "since_id": None,
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
            "seen_event_uuids": [],
        }
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            return_value="forbidden reply",
        ), patch.object(
            xbot_events.xbot_xapi, "post_tweet"
        ) as post, patch.object(
            xbot_events.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(xbot_events.xbot_state, "save") as save:
            norm = xbot_events.normalize_event(_event())
            result = xbot_events.handle_event(
                norm, self._cfg(), state=state, profile_home=td
            )
        self.assertFalse(result["handled"])
        self.assertEqual(result["reason"], "blocklist")
        post.assert_not_called()
        save.assert_not_called()
        self.assertEqual(state["replied_ids"], [])
        self.assertEqual(state["counts"], {})
        self.assertEqual(state["seen_event_uuids"], [])
        self.assertFalse(
            os.path.exists(os.path.join(td, "state", "moderation_state.json"))
        )

    def test_handle_event_live_post_records_hash_and_duplicate_blocks_next(self):
        import contextlib

        state = {
            "since_id": None,
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
            "seen_event_uuids": [],
        }
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            xbot_events.xbot_worker, "generate_reply", return_value="same clean reply"
        ), patch.object(
            xbot_events.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "r1"}},
        ) as post, patch.object(
            xbot_events.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ):
            with patch.object(xbot_events.xbot_state, "save"):
                first = xbot_events.handle_event(
                    xbot_events.normalize_event(_event(tweet_id="111", uuid="e1")),
                    self._cfg(),
                    state=state,
                    profile_home=td,
                )
            with patch("xbot_events.xbot_state.load", return_value=state), patch.object(
                xbot_events.xbot_state, "save"
            ):
                second = xbot_events.handle_event(
                    xbot_events.normalize_event(_event(tweet_id="222", uuid="e2")),
                    self._cfg(),
                    state=state,
                    profile_home=td,
                )
        self.assertTrue(first["handled"])
        self.assertTrue(first["posted"])
        self.assertFalse(second["handled"])
        self.assertEqual(second["reason"], "duplicate")
        self.assertEqual(post.call_count, 1)
        self.assertEqual(state["replied_ids"], ["111"])
        self.assertEqual(state["counts"]["replies"], 1)

    def test_handle_event_dry_run_does_not_disclose_outbound_draft_remote(self):
        import contextlib

        payloads = []

        def fake_open(req, timeout):
            payloads.append(json.loads(req.data.decode("utf-8")))
            return FakeResponse(b'{"flagged": false}')

        state = {
            "counts": {},
            "per_user_day": {},
            "replied_ids": [],
            "seen_event_uuids": [],
        }
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL="https://moderation.example/check",
                XBOT_MODERATION_TIMEOUT_SECONDS="2",
            ),
            clear=True,
        ), patch.object(
            xbot_events.xbot_worker,
            "generate_reply",
            return_value="SECRET DRAFT NOT DISCLOSED",
        ), patch.object(
            xbot_moderation,
            "_resolve_remote_host",
            return_value=["93.184.216.34"],
        ), patch.object(xbot_moderation, "_open_request", side_effect=fake_open), patch.object(
            xbot_events.xbot_state, "exclusive", return_value=contextlib.nullcontext()
        ), patch.object(xbot_events.xbot_state, "save"):
            result = xbot_events.handle_event(
                xbot_events.normalize_event(_event(text="clean mention")),
                self._cfg(dry_run=True),
                state=state,
                profile_home=td,
            )
        self.assertTrue(result["handled"])
        self.assertTrue(result["dry_run"])
        self.assertEqual(result["text"], "SECRET DRAFT NOT DISCLOSED")
        self.assertEqual(payloads, [{"text": "clean mention"}])

    def test_approval_candidates_skip_blocked_inbound(self):
        data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "forbidden mention",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
        }
        state = {"replied_ids": [], "claims": {}}
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            xbot_events.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("owner root read for blocked text"),
        ) as owner:
            candidates = xbot_events.approval_candidates(
                {"allowlist": ["alice"]},
                state,
                data,
                profile_home=td,
            )
        self.assertEqual(candidates, [])
        owner.assert_not_called()


class ApprovalCreationIntegrationTest(unittest.TestCase):
    def test_submit_reply_request_moderates_inbound_by_default(self):
        import xbot_approval

        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            _base_env(
                td,
                XBOT_DRY_RUN="0",
                XBOT_APPROVAL_MODE="on",
                XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
                XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ):
            result = xbot_approval.submit_reply_request(
                tweet_id="111",
                author_id="42",
                author_username="stranger",
                text="forbidden mention",
                conversation_id="111",
                trigger="poll",
                cfg={"allowlist": ["alice"], "max_day": 20, "max_user_day": 5},
                profile_home=td,
            )
        self.assertFalse(result["created"])
        self.assertEqual(result["reason"], "blocklist")
        self.assertFalse(
            os.path.exists(os.path.join(td, "state", "approvals.sqlite3"))
        )


class OperatorAndOriginalIntegrationTest(unittest.TestCase):
    def _operator_env(self, td, **extra):
        env = _base_env(
            td,
            XBOT_ALLOWLIST="alice",
            XBOT_DRY_RUN="0",
            XBOT_APPROVAL_MODE="on",
            XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
            XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
            XBOT_ALLOW_OPERATOR_REPLIES="1",
            XBOT_USER_ID="bot-id",
            XBOT_BOT_USERNAME="zero_two_bot",
        )
        env.update(extra)
        return env

    def test_operator_reply_request_blocks_moderated_text_before_approval(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            self._operator_env(
                td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            xbot_operator_reply, "_validate_target", side_effect=AssertionError("lookup")
        ):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100", "text": "a forbidden reply"},
                profile_home=td,
            )
        self.assertFalse(result["ok"])
        self.assertEqual(result["status"], "rejected")
        self.assertEqual(result["reason"], "blocklist")
        self.assertFalse(
            os.path.exists(os.path.join(td, "state", "approvals.sqlite3"))
        )

    def test_operator_reply_and_original_dry_run_do_not_disclose_remote(self):
        tweets = {
            "100": (
                {
                    "id": "100",
                    "author_id": "alice-id",
                    "conversation_id": "100",
                    "text": "my tweet",
                },
                "alice",
                {},
            )
        }
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            self._operator_env(
                td,
                XBOT_DRY_RUN="1",
                XBOT_USER_ID="42",
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL="https://moderation.example/check",
                XBOT_MODERATION_TIMEOUT_SECONDS="2",
            ),
            clear=True,
        ), patch("xbot_worker._fetch_tweet", side_effect=lambda tid: tweets[str(tid)]), patch.object(
            xbot_moderation, "_resolve_remote_host", side_effect=AssertionError("dns")
        ), patch.object(
            xbot_moderation, "_open_request", side_effect=AssertionError("network")
        ):
            result = xbot_operator_reply.handle_tool_request(
                {"tweet_id": "100", "text": "operator draft preview"},
                profile_home=td,
            )
            self.assertTrue(result["ok"], result)
            self.assertEqual(result["status"], "dry_run")
            original = xbot_original.post_original(
                "A quiet original preview.",
                cfg={
                    "dry_run": True,
                    "allow_originals": False,
                    "originals_daily": 20,
                    "original_min_interval": 0,
                },
                state={},
                profile_home=td,
            )
            self.assertTrue(original["dry_run"])
            self.assertFalse(original["posted"])

    def test_operator_reply_execution_rechecks_outbound_moderation(self):
        tweets = {
            "100": (
                {
                    "id": "100",
                    "author_id": "alice-id",
                    "conversation_id": "100",
                    "text": "my tweet",
                },
                "alice",
                {},
            )
        }
        with tempfile.TemporaryDirectory() as td:
            with patch.dict(
                os.environ, self._operator_env(td), clear=True
            ), patch("xbot_worker._fetch_tweet", side_effect=lambda tid: tweets[str(tid)]):
                created = xbot_operator_reply.handle_tool_request(
                    {"tweet_id": "100", "text": "clean reply text"},
                    profile_home=td,
                )
            self.assertTrue(created["ok"], created)
            rid = created["request_id"]
            now = int(__import__("time").time())
            with patch.dict(os.environ, self._operator_env(td), clear=True):
                broker = xbot_approval_broker(td)
                self.assertIsNotNone(broker.claim_delivery(rid, "test", now=now))
                self.assertEqual(
                    broker.attach_deliveries(
                        rid,
                        [
                            {
                                "platform": "matrix",
                                "chat_id": "!room:s",
                                "message_id": "$m",
                                "status": "sent",
                            }
                        ],
                        now=now,
                    )["status"],
                    "pending",
                )
                decided = broker.decide(
                    rid,
                    "approve",
                    {"platform": "matrix", "user_id": "@op:s", "chat_id": "!room:s"},
                    now=now,
                )
                self.assertTrue(decided["ok"], decided)
                claimed = broker.claim_dispatch(rid, "gw-owner", now=now)
                self.assertIsNotNone(claimed)
            with patch.dict(
                os.environ,
                self._operator_env(
                    td,
                    XBOT_MODERATION_MODE="local",
                    XBOT_MODERATION_BLOCKLIST="clean reply",
                ),
                clear=True,
            ), patch("xbot_worker._fetch_tweet", side_effect=lambda tid: tweets[str(tid)]), patch(
                "xbot_xapi.post_tweet"
            ) as post:
                executed = xbot_operator_reply.execute_approved_reply(
                    claimed, profile_home=td
                )
            self.assertEqual(executed["status"], "gate_rejected")
            self.assertIn("blocklist", executed["error"])
            post.assert_not_called()
            state = xbot_state.load(profile_home=td)
            self.assertNotIn("100", state.get("direct_replies", {}))
            self.assertEqual(state.get("claims", {}), {})

    def test_original_post_blocks_moderated_and_records_hash_after_post(self):
        with tempfile.TemporaryDirectory() as td, patch.dict(
            os.environ,
            {
                "XBOT_USER_ID": "42",
                "XBOT_STATE_DIR": os.path.join(td, "state"),
                "XBOT_MODERATION_MODE": "local",
                "XBOT_MODERATION_BLOCKLIST": "forbidden",
            },
            clear=True,
        ), patch.object(
            xbot_original.xbot_xapi, "get_user_tweets", return_value={"data": []}
        ), patch.object(
            xbot_original.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "99"}},
        ) as post:
            cfg = {
                "dry_run": False,
                "allow_originals": True,
                "originals_daily": 20,
                "original_min_interval": 0,
            }
            blocked = xbot_original.post_original(
                "forbidden original post", cfg=cfg, profile_home=td
            )
            self.assertFalse(blocked["posted"])
            self.assertIn("blocklist", blocked["error"])
            post.assert_not_called()
            first = xbot_original.post_original(
                "A clean original post.", cfg=cfg, state={}, profile_home=td
            )
            self.assertTrue(first["posted"])
            second = xbot_original.post_original(
                "A clean original post.", cfg=cfg, state={}, profile_home=td
            )
            self.assertFalse(second["posted"])
            self.assertEqual(second["reason"], "duplicate")
            self.assertEqual(post.call_count, 1)


def xbot_approval_broker(td):
    import xbot_approval

    return xbot_approval.ApprovalBroker(profile_home=td)


class AdapterModerationTest(unittest.TestCase):
    def setUp(self):
        self._td = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.td = self._td.name

    def tearDown(self):
        self._td.cleanup()

    def _instance(self):
        return _adapter.XbotAdapter(
            _adapter.PlatformConfig(), profile_home=self.td, settings={}
        )

    def test_send_blocks_outbound_releases_claim_and_never_posts(self):
        instance = self._instance()
        instance._approval_runtime = object()
        cfg = {"allowlist": ["alice"], "dry_run": False}
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_ALLOWLIST="alice",
                XBOT_DRY_RUN="0",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            _adapter.xbot_xapi, "post_tweet"
        ) as post, patch.object(
            instance._approval_broker, "complete_dispatch_by_tweet"
        ) as complete:
            self.assertTrue(instance._claim_message("5", "alice"))
            result = asyncio.run(instance.send("1", "a forbidden reply", reply_to="5"))
        self.assertFalse(result.success)
        self.assertIn("blocklist", result.error)
        post.assert_not_called()
        complete.assert_called_once()
        self.assertEqual(complete.call_args.args[0], "5")
        self.assertEqual(complete.call_args.args[1], "gate_rejected")
        self.assertIn("blocklist", complete.call_args.args[2])
        state = xbot_state.load(profile_home=self.td)
        self.assertNotIn("5", state.get("claims", {}))
        self.assertEqual(state.get("counts", {}).get("replies", 0), 0)

    def test_send_dry_run_does_not_disclose_outbound_draft_remote(self):
        instance = self._instance()
        cfg = {"allowlist": ["alice"], "dry_run": True}
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_ALLOWLIST="alice",
                XBOT_DRY_RUN="1",
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL="https://moderation.example/check",
                XBOT_MODERATION_TIMEOUT_SECONDS="2",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            xbot_moderation, "_resolve_remote_host", side_effect=AssertionError("dns")
        ), patch.object(
            xbot_moderation, "_open_request", side_effect=AssertionError("network")
        ):
            result = asyncio.run(
                instance.send("1", "dry run draft text", reply_to="5")
            )
        self.assertFalse(result.success)
        self.assertIn("dry run", result.error)

    def test_send_success_records_duplicate_hash_for_next_send(self):
        instance = self._instance()
        cfg = {"allowlist": ["alice"], "dry_run": False}
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_ALLOWLIST="alice",
                XBOT_DRY_RUN="0",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            _adapter.xbot_xapi,
            "post_tweet",
            return_value={"data": {"id": "r1"}},
        ) as post:
            first = asyncio.run(instance.send("1", "same clean reply", reply_to="5"))
            second = asyncio.run(instance.send("1", "same clean reply", reply_to="6"))
        self.assertTrue(first.success)
        self.assertFalse(second.success)
        self.assertIn("duplicate", second.error)
        self.assertEqual(post.call_count, 1)

    def test_poll_skips_blocked_allowlisted_inbound(self):
        instance = self._instance()
        cfg = {
            "allowlist": ["alice"],
            "dry_run": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "forbidden mention",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        state = {
            "since_id": None,
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
            "seen_event_uuids": [],
        }
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_USER_ID="999",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            _adapter, "check_requirements", return_value=True
        ), patch.object(
            _adapter.xbot_xapi, "get_mentions", return_value=data
        ), patch.object(
            _adapter.xbot_state, "load", return_value=state
        ), patch.object(
            _adapter.xbot_state,
            "update",
            side_effect=lambda mutate, **kwargs: mutate(state),
        ), patch.object(
            instance, "_build_event", side_effect=AssertionError("blocked mention built")
        ):
            events = instance._poll_once()
        self.assertEqual(events, [])
        self.assertEqual(state["counts"], {})
        self.assertEqual(state["replied_ids"], [])

    def test_pending_scan_skips_blocked_non_allowlisted_inbound(self):
        instance = self._instance()
        data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "forbidden mention",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "stranger"}]},
        }
        state = {"replied_ids": [], "claims": {}}
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_APPROVAL_MODE="on",
                XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
                XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_events.xbot_approval, "submit_reply_request"
        ) as submit, patch.object(
            _adapter.xbot_worker,
            "owner_thread_check",
            side_effect=AssertionError("owner root read for blocked text"),
        ) as owner:
            count = instance._record_pending_from_mentions(
                {"allowlist": ["alice"]}, state, data, trigger="poll"
            )
        self.assertEqual(count, 0)
        submit.assert_not_called()
        owner.assert_not_called()

    def test_poll_remote_moderation_once_per_mention(self):
        instance = self._instance()
        cfg = {
            "allowlist": ["alice"],
            "dry_run": True,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "clean mention once",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        state = {
            "since_id": None,
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
            "seen_event_uuids": [],
        }
        payloads = []

        def fake_open(req, timeout):
            payloads.append(json.loads(req.data.decode("utf-8")))
            return FakeResponse(b'{"flagged": false}')

        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_USER_ID="999",
                XBOT_MODERATION_MODE="remote",
                XBOT_MODERATION_URL="https://moderation.example/check",
                XBOT_MODERATION_TIMEOUT_SECONDS="2",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            _adapter, "check_requirements", return_value=True
        ), patch.object(
            _adapter.xbot_xapi, "get_mentions", return_value=data
        ), patch.object(
            _adapter.xbot_state, "load", return_value=state
        ), patch.object(
            _adapter.xbot_state,
            "update",
            side_effect=lambda mutate, **kwargs: mutate(state),
        ), patch.object(
            _adapter.xbot_worker, "owner_thread_check", return_value=(True, "")
        ), patch.object(
            xbot_moderation,
            "_resolve_remote_host",
            return_value=["93.184.216.34"],
        ), patch.object(xbot_moderation, "_open_request", side_effect=fake_open):
            events = instance._poll_once()
        self.assertEqual(events, [])
        self.assertEqual(payloads, [{"text": "clean mention once"}])

    def test_stream_prepare_blocks_before_hydration(self):
        instance = self._instance()
        cfg = {
            "allowlist": ["alice"],
            "dry_run": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        raw = {
            "data": {
                "event_type": "post.mention.create",
                "event_uuid": "evt-stream-1",
                "filter": {"user_id": "999"},
                "payload": {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "forbidden stream mention",
                },
                "includes": {"users": [{"id": "42", "username": "alice"}]},
            }
        }
        state = {
            "since_id": None,
            "replied_ids": [],
            "claims": {},
            "per_user_day": {},
            "counts": {},
            "seen_event_uuids": [],
        }
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            _adapter, "check_requirements", return_value=True
        ), patch.object(
            _adapter.xbot_state, "load", return_value=state
        ), patch.object(
            instance,
            "_stream_mentions_data",
            side_effect=AssertionError("hydrated blocked stream event"),
        ), patch.object(
            instance,
            "_record_pending_from_mentions",
            side_effect=AssertionError("approval scanned blocked stream event"),
        ):
            message = instance._prepare_stream_event(raw)
        self.assertIsNone(message)

    def test_like_on_mention_skips_blocked_inbound(self):
        instance = self._instance()
        data = {
            "data": [
                {
                    "id": "111",
                    "author_id": "42",
                    "conversation_id": "111",
                    "text": "forbidden mention",
                }
            ],
            "includes": {"users": [{"id": "42", "username": "alice"}]},
        }
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_LIKE_MODE="propose",
                XBOT_LIKE_ON_MENTION="1",
                XBOT_APPROVAL_MODE="on",
                XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
                XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
            ),
            clear=True,
        ), patch("xbot_reactions.handle_tool_request") as handle:
            count = instance._maybe_propose_likes_for_mentions(data, trigger="poll")
        self.assertEqual(count, 0)
        handle.assert_not_called()

    def test_dispatch_approved_reply_blocks_moderated_inbound(self):
        instance = self._instance()
        cfg = {
            "allowlist": ["alice"],
            "dry_run": False,
            "max_run": 3,
            "max_day": 20,
            "max_user_day": 5,
            "allow_urls": False,
            "parent_depth": 3,
            "max_images": 4,
            "video_frames": 3,
        }
        claimed = {
            "request_id": "rid-1",
            "kind": "reply",
            "tweet_id": "111",
            "event_uuid": "",
            "author_id": "42",
            "author_username": "stranger",
            "conversation_id": "111",
            "summary": {},
            "meta": {},
        }
        tweet = {
            "id": "111",
            "author_id": "42",
            "conversation_id": "111",
            "text": "forbidden mention",
        }
        with patch.dict(
            os.environ,
            _base_env(
                self.td,
                XBOT_MODERATION_MODE="local",
                XBOT_MODERATION_BLOCKLIST="forbidden",
                XBOT_APPROVAL_MODE="on",
                XBOT_APPROVAL_MATRIX_ROOM_ID="!room:s",
                XBOT_APPROVAL_MATRIX_USER_ID="@op:s",
            ),
            clear=True,
        ), patch.object(
            _adapter.xbot_worker, "load_config", return_value=cfg
        ), patch.object(
            instance._approval_broker,
            "get_request",
            return_value={
                **claimed,
                "status": "approved",
                "summary": {},
                "meta": {},
            },
        ), patch.object(
            _adapter.xbot_worker,
            "_fetch_tweet",
            return_value=(tweet, "stranger", {}),
        ):
            result = asyncio.run(instance.dispatch_approved_reply(claimed))
        self.assertEqual(result[0], "gate_rejected")
        self.assertIn("blocklist", result[1])


if __name__ == "__main__":
    unittest.main()
