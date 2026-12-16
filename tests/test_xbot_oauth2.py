"""Offline tests for crash-safe OAuth 2.0 refresh CAS, lineage, and recovery."""
from __future__ import annotations

import contextlib
import io
import json
import logging
import os
import sqlite3
import stat
import sys
import tempfile
import threading
import time
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_oauth2
import xbot_tools
import xbot_xapi


class _Resp:
    def __init__(self, body, status=200):
        self.body = body
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def read(self):
        return self.body

    def getcode(self):
        return self.status


class OAuth2StateBase(unittest.TestCase):
    def setUp(self):
        self._saved_env = dict(os.environ)
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.td = self._td.name
        self.state_dir = os.path.join(self.td, "state")
        self.token_file = os.path.join(self.td, "oauth2.json")
        os.environ.update(
            {
                "HERMES_HOME": self.td,
                "XBOT_STATE_DIR": self.state_dir,
                "XBOT_TOKEN_FILE": self.token_file,
                "XBOT_CLIENT_ID": "client-old",
                "XBOT_CLIENT_SECRET": "client-secret-supersecret",
                "XBOT_USER_ID": "42",
                "XBOT_OAUTH_SEED": "seed-old",
                "XBOT_USER_REFRESH_TOKEN": "",
                "XBOT_USER_ACCESS_TOKEN": "",
                "XBOT_DRY_RUN": "1",
            }
        )

    def tearDown(self):
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        os.environ.update(self._saved_env)

    def save_record(self, record):
        with open(self.token_file, "w", encoding="utf-8") as fh:
            json.dump(record, fh, indent=2, sort_keys=True)
        os.chmod(self.token_file, 0o600)

    def raw_record(self):
        with open(self.token_file, "rb") as fh:
            return fh.read()

    def store_initial(self, access="access-old", refresh="refresh-old", expires_in=3600):
        xbot_oauth2.store_response(
            {
                "access_token": access,
                "refresh_token": refresh,
                "expires_in": expires_in,
                "scope": "tweet.read tweet.write",
            },
            "client-old",
        )

    def token_response_body(self, access="access-new", refresh="refresh-new"):
        return json.dumps(
            {
                "access_token": access,
                "refresh_token": refresh,
                "expires_in": 3600,
                "scope": "tweet.read tweet.write",
            }
        ).encode("utf-8")


class RefreshCoalescingTest(OAuth2StateBase):
    def test_two_concurrent_refresh_callers_one_post_and_same_token(self):
        self.store_initial()
        started = threading.Event()
        release = threading.Event()
        calls = []
        results = []
        errors = []

        def fake_urlopen(req, timeout=None):
            calls.append(req.data)
            started.set()
            release.wait(5.0)
            return _Resp(self.token_response_body())

        def worker():
            try:
                results.append(xbot_oauth2.refresh())
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        with mock.patch.object(xbot_oauth2, "urlopen", side_effect=fake_urlopen):
            t1 = threading.Thread(target=worker)
            t2 = threading.Thread(target=worker)
            t1.start()
            self.assertTrue(started.wait(3.0))
            t2.start()
            # Let the second caller enter and coalesce on the in-flight task.
            for _ in range(50):
                if len(results) or errors:
                    break
                time.sleep(0.01)
            self.assertEqual(len(calls), 1)
            release.set()
            t1.join(5.0)
            t2.join(5.0)
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(len(calls), 1)
        self.assertEqual(results, ["access-new", "access-new"])
        stored = xbot_oauth2.load_tokens()
        self.assertEqual(stored["access_token"], "access-new")
        self.assertEqual(stored["refresh_token"], "refresh-new")
        # A caller arriving immediately after a completed rotation reuses it.
        with mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("no second POST")
        ):
            self.assertEqual(xbot_oauth2.refresh(), "access-new")


class CrashRecoveryTest(OAuth2StateBase):
    def test_crash_between_exchange_and_final_commit_recovers_pending_without_post(self):
        self.store_initial()
        post_calls = []

        def fake_urlopen(req, timeout=None):
            post_calls.append(req.data)
            return _Resp(self.token_response_body())

        with mock.patch.object(xbot_oauth2, "urlopen", side_effect=fake_urlopen), \
                mock.patch.object(
                    xbot_oauth2, "save_tokens", side_effect=SystemExit("simulated crash before commit")
                ), self.assertRaises(SystemExit):
            xbot_oauth2.refresh()
        self.assertEqual(len(post_calls), 1)
        pending = xbot_oauth2._read_tokens_raw()
        self.assertEqual(pending.get("pending_access_token"), "access-new")
        self.assertEqual(pending.get("pending_refresh_token"), "refresh-new")
        # Restart: recovery commits the pending token, never exchanges again.
        with mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("must not re-exchange")
        ):
            recovered = xbot_oauth2.refresh()
        self.assertEqual(recovered, "access-new")
        self.assertEqual(len(post_calls), 1)
        stored = xbot_oauth2.load_tokens()
        self.assertEqual(stored["access_token"], "access-new")
        self.assertEqual(stored["refresh_token"], "refresh-new")
        self.assertNotIn("access-old", self.raw_record().decode("utf-8"))
        self.assertNotIn("refresh-old", self.raw_record().decode("utf-8"))
        self.assertNotIn("pending_access_token", stored)
        self.assertNotIn("pending_claim", stored)

    def test_crash_after_pending_before_store_settle_recovers(self):
        self.store_initial()
        post_calls = []

        def fake_urlopen(req, timeout=None):
            post_calls.append(req.data)
            return _Resp(self.token_response_body())

        with mock.patch.object(xbot_oauth2, "urlopen", side_effect=fake_urlopen), \
                mock.patch.object(
                    xbot_oauth2, "_store_settle", side_effect=SystemExit("crash")
                ), self.assertRaises(SystemExit):
            xbot_oauth2.refresh()
        self.assertEqual(len(post_calls), 1)
        self.assertEqual(
            xbot_oauth2._read_tokens_raw().get("pending_access_token"), "access-new"
        )
        with mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("no re-exchange")
        ):
            self.assertEqual(xbot_oauth2.refresh(), "access-new")
        self.assertEqual(len(post_calls), 1)
        self.assertEqual(xbot_oauth2.load_tokens()["access_token"], "access-new")

    def test_startup_empty_claim_is_released_and_old_record_retained(self):
        self.store_initial()
        old_bytes = self.raw_record()
        lineage = xbot_oauth2.lineage_fingerprint("42", "client-old", "seed-old")
        ok, info = xbot_oauth2._store_claim("orphan-claim", lineage)
        self.assertTrue(ok)
        record = json.loads(old_bytes.decode("utf-8"))
        record["claim"] = "orphan-claim"
        record["claim_expires_at"] = info["expires_at"]
        record["state"] = "refreshing"
        self.save_record(record)
        recovered = xbot_oauth2.recover_pending_refresh()
        self.assertIsInstance(recovered, dict)
        cleaned = xbot_oauth2.load_tokens()
        self.assertEqual(cleaned["access_token"], "access-old")
        self.assertNotIn("claim", cleaned)
        self.assertEqual(xbot_oauth2._store_read_meta().get("claim"), "")


class ClaimAndRevisionTest(OAuth2StateBase):
    def test_stale_claim_settle_refused_and_revision_monotonic(self):
        self.store_initial()
        initial_meta = xbot_oauth2._store_read_meta()
        initial_rev = int(initial_meta.get("revision") or 0)
        lineage = xbot_oauth2.lineage_fingerprint("42", "client-old", "seed-old")
        ok, _info = xbot_oauth2._store_claim("claim-stale", lineage)
        self.assertTrue(ok)
        xbot_oauth2._remember_active_claim("claim-stale")
        try:
            # A live claim blocks a competing claim.
            busy_ok, _ = xbot_oauth2._store_claim("claim-other", lineage)
            self.assertFalse(busy_ok)
            # Simulate expiry/takeover by a newer writer.
            self.assertTrue(xbot_oauth2._store_release("claim-stale", "ready"))
            xbot_oauth2._forget_active_claim("claim-stale")
            ok2, _ = xbot_oauth2._store_claim("claim-new", lineage)
            self.assertTrue(ok2)
            xbot_oauth2._remember_active_claim("claim-new")
            new_rev = xbot_oauth2._store_settle("claim-new", lineage)
            self.assertIsInstance(new_rev, int)
            assert isinstance(new_rev, int)
            self.assertGreater(new_rev, initial_rev)
            # Newer writer commits its token record.
            newer = {
                "access_token": "newer-access",
                "refresh_token": "newer-refresh",
                "expires_at": int(time.time()) + 3600,
                "revision": int(new_rev),
                "state": "ready",
                "lineage": lineage,
                "client_id": "client-old",
                "user_id": "42",
                "seed": "seed-old",
            }
            self.save_record(newer)
            newer_bytes = self.raw_record()
            # Stale writer carrying the old claim uuid is refused.
            self.assertIsNone(xbot_oauth2._store_settle("claim-stale", lineage))
            self.assertEqual(self.raw_record(), newer_bytes)
            meta_after = xbot_oauth2._store_read_meta()
            self.assertEqual(int(meta_after.get("revision") or 0), int(new_rev))
            status = xbot_oauth2.status()
            self.assertEqual(status["state"], "ready")
            self.assertEqual(status["revision"], int(new_rev))
        finally:
            xbot_oauth2._forget_active_claim("claim-stale")
            xbot_oauth2._forget_active_claim("claim-new")

    def test_stale_writer_during_exchange_leaves_newer_token_intact(self):
        self.store_initial()
        lineage = xbot_oauth2.lineage_fingerprint("42", "client-old", "seed-old")
        started = threading.Event()
        release = threading.Event()
        errors = []
        results = []

        def fake_urlopen(req, timeout=None):
            started.set()
            release.wait(5.0)
            return _Resp(self.token_response_body(access="stale-new"))

        def worker():
            try:
                results.append(xbot_oauth2.refresh())
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        with mock.patch.object(xbot_oauth2, "urlopen", side_effect=fake_urlopen):
            t = threading.Thread(target=worker)
            t.start()
            self.assertTrue(started.wait(3.0))
            claim_uuid = xbot_oauth2._read_tokens_raw().get("claim")
            self.assertTrue(claim_uuid)
            # Newer writer takes over the expired claim and commits its token.
            self.assertTrue(xbot_oauth2._store_release(claim_uuid, "ready"))
            xbot_oauth2._forget_active_claim(claim_uuid)
            ok, _ = xbot_oauth2._store_claim("newer-claim", lineage)
            self.assertTrue(ok)
            xbot_oauth2._remember_active_claim("newer-claim")
            try:
                new_rev = xbot_oauth2._store_settle("newer-claim", lineage)
                self.assertIsInstance(new_rev, int)
                assert isinstance(new_rev, int)
                newer = {
                    "access_token": "newer-access",
                    "refresh_token": "newer-refresh",
                    "expires_at": int(time.time()) + 3600,
                    "revision": int(new_rev),
                    "state": "ready",
                    "lineage": lineage,
                    "client_id": "client-old",
                    "user_id": "42",
                    "seed": "seed-old",
                }
                self.save_record(newer)
                newer_bytes = self.raw_record()
                release.set()
                t.join(5.0)
            finally:
                xbot_oauth2._forget_active_claim("newer-claim")
        self.assertFalse(t.is_alive())
        self.assertEqual(results, [])
        self.assertEqual(len(errors), 1)
        self.assertIsInstance(errors[0], xbot_oauth2.OAuth2Error)
        self.assertEqual(self.raw_record(), newer_bytes)
        stored = xbot_oauth2.load_tokens()
        self.assertEqual(stored["access_token"], "newer-access")
        self.assertEqual(stored["refresh_token"], "newer-refresh")

    def test_doctor_revision_advances_after_refresh(self):
        self.store_initial()
        before = xbot_oauth2.status()
        self.assertEqual(before["state"], "ready")
        with mock.patch.object(
            xbot_oauth2, "urlopen", return_value=_Resp(self.token_response_body())
        ):
            self.assertEqual(xbot_oauth2.refresh(), "access-new")
        after = xbot_oauth2.status()
        self.assertEqual(after["state"], "ready")
        self.assertGreater(after["revision"], before["revision"])
        info = json.loads(xbot_tools._tool_doctor(_profile_home=self.td))
        self.assertEqual(info["oauth2"]["state"], "ready")
        self.assertEqual(info["oauth2"]["revision"], after["revision"])
        self.assertEqual(info["oauth2_token_state"], "ready")
        self.assertEqual(info["oauth2_token_revision"], after["revision"])


class LineageTest(OAuth2StateBase):
    def test_lineage_drift_quarantines_and_refuses_with_doctor_error(self):
        for env_key, new_value in (
            ("XBOT_CLIENT_ID", "client-rotated"),
            ("XBOT_USER_ID", "99"),
            ("XBOT_OAUTH_SEED", "seed-rotated"),
        ):
            with self.subTest(env_key=env_key):
                # Reset fresh records each subtest.
                for name in os.listdir(self.td):
                    path = os.path.join(self.td, name)
                    if os.path.isfile(path):
                        with contextlib.suppress(OSError):
                            os.remove(path)
                if os.path.isdir(self.state_dir):
                    for name in os.listdir(self.state_dir):
                        with contextlib.suppress(OSError):
                            os.remove(os.path.join(self.state_dir, name))
                os.environ["XBOT_CLIENT_ID"] = "client-old"
                os.environ["XBOT_USER_ID"] = "42"
                os.environ["XBOT_OAUTH_SEED"] = "seed-old"
                self.store_initial()
                self.assertTrue(os.path.exists(self.token_file))
                os.environ[env_key] = new_value
                # Doctor detects drift read-only before any load.
                status = xbot_oauth2.status()
                self.assertEqual(status["state"], "error")
                self.assertEqual(status["reason"], "lineage_mismatch")
                self.assertEqual(xbot_oauth2.load_tokens(), {})
                self.assertFalse(os.path.exists(self.token_file))
                quarantined = [
                    n for n in os.listdir(self.td) if "quarantine" in n
                ]
                self.assertEqual(len(quarantined), 1)
                self.assertLessEqual(len(quarantined[0]), 240)
                with self.assertRaises(xbot_oauth2.OAuth2Error):
                    xbot_oauth2.get_access_token()
                info = json.loads(xbot_tools._tool_doctor(_profile_home=self.td))
                self.assertEqual(info["oauth2"]["state"], "error")
                self.assertEqual(info["oauth2"]["reason"], "lineage_mismatch")
                self.assertEqual(info["oauth2_token_state"], "error")
                # Restore test env for next subtest.
                os.environ[env_key] = {
                    "XBOT_CLIENT_ID": "client-old",
                    "XBOT_USER_ID": "42",
                    "XBOT_OAUTH_SEED": "seed-old",
                }[env_key]

    def test_lineage_fingerprint_is_sha256_of_identity_tuple(self):
        import hashlib

        fp = xbot_oauth2.lineage_fingerprint("1", "cid", "seed")
        expected = hashlib.sha256(
            json.dumps(["1", "cid", "seed"], separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        self.assertEqual(fp, expected)
        self.assertNotEqual(fp, xbot_oauth2.lineage_fingerprint("1", "cid", "other"))


class Conditional401Test(OAuth2StateBase):
    def test_401_for_replaced_token_surfaces_without_touching_current_token(self):
        self.store_initial(access="access-old", refresh="refresh-old")
        current_record = xbot_oauth2.load_tokens()
        current_record.update(
            {
                "access_token": "access-newer",
                "refresh_token": "refresh-newer",
                "revision": int(current_record.get("revision") or 0) + 1,
            }
        )
        self.save_record(current_record)
        before = self.raw_record()

        def fake_send_api(method, path, query=None, json_body=None, token=None):
            return xbot_oauth2.RawResponse(
                401, {}, "HTTP 401 on GET /tweets/5: bearer supersecret rawbody"
            )

        with mock.patch.object(
            xbot_oauth2, "get_access_token", return_value="access-old"
        ), mock.patch.object(
            xbot_oauth2, "send_api", side_effect=fake_send_api
        ), mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("no token POST")
        ), self.assertRaises(xbot_xapi.XApiError) as ctx:
            xbot_xapi.request("GET", "/tweets/5", profile_home=self.td)
        self.assertEqual(ctx.exception.status, 401)
        self.assertNotIn("supersecret", str(ctx.exception))
        self.assertEqual(self.raw_record(), before)
        self.assertEqual(xbot_oauth2.load_tokens()["access_token"], "access-newer")

    def test_refresh_expected_access_mismatch_is_refused_without_touch(self):
        self.store_initial(access="access-old", refresh="refresh-old")
        record = xbot_oauth2.load_tokens()
        record.update({"access_token": "access-newer", "refresh_token": "refresh-newer"})
        self.save_record(record)
        before = self.raw_record()
        with mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("must not POST")
        ), self.assertRaises(xbot_oauth2.OAuth2Error):
            xbot_oauth2.refresh(expected_access="access-old")
        self.assertEqual(self.raw_record(), before)


class MalformedResponseAndLeakageTest(OAuth2StateBase):
    def test_malformed_token_response_leaves_record_byte_identical_typed_error(self):
        self.store_initial()
        before = self.raw_record()
        bad_bodies = [
            b"{not-json",
            b"\xff\xfe",
            b"[]",
            b'{"refresh_token":"r2"}',
            b'{"access_token":""}',
            b'{"access_token":"new","refresh_token":""}',
            b'{"access_token":"new","refresh_token":123}',
            b'{"access_token":"new","scope":123}',
            b'{"access_token":"new","expires_in":"3600"}',
            b'{"access_token":"new","expires_in":true}',
            b'{"access_token":"new","expires_in":-1}',
            b'{"access_token":"new","expires_in":1.5}',
            b'{"access_token":"new","expires_in":366000000}',
        ]
        for body in bad_bodies:
            with self.subTest(body=body):
                with mock.patch.object(
                    xbot_oauth2, "urlopen", return_value=_Resp(body)
                ), self.assertRaises(xbot_oauth2.OAuth2Error) as ctx:
                    xbot_oauth2.refresh()
                self.assertIsInstance(ctx.exception, xbot_oauth2.OAuth2ResponseError)
                self.assertEqual(self.raw_record(), before)
                self.assertNotIn("supersecret", str(ctx.exception))
                self.assertNotIn("access-old", str(ctx.exception))
                self.assertNotIn("refresh-old", str(ctx.exception))

    def test_no_token_material_in_logs_exceptions_doctor_or_audit(self):
        self.store_initial(
            access="SUPERSECRET_ACCESS_123",
            refresh="SUPERSECRET_REFRESH_456",
        )
        # Produce a HTTP error exception path with a body containing a secret.
        http_body = b'{"error":"bad","access_token":"SUPERSECRET_ACCESS_123"}'
        with mock.patch.object(
            xbot_oauth2,
            "urlopen",
            return_value=_Resp(http_body, status=400),
        ), self.assertRaises(xbot_oauth2.OAuth2Error) as ctx:
            xbot_oauth2.refresh()
        paths = [str(ctx.exception)]
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        root = logging.getLogger()
        root.addHandler(handler)
        try:
            with mock.patch.object(
                xbot_oauth2, "urlopen", return_value=_Resp(self.token_response_body())
            ):
                xbot_oauth2.refresh()
            raw_doctor = xbot_tools._tool_doctor(_profile_home=self.td)
            paths.append(raw_doctor)
            paths.append(stream.getvalue())
        finally:
            root.removeHandler(handler)
        db_path = os.path.join(self.state_dir, "xbot.sqlite3")
        audit_dump = ""
        if os.path.isfile(db_path):
            conn = sqlite3.connect(db_path)
            try:
                tables = [
                    row[0]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                ]
                parts = []
                for table in tables:
                    if table in ("reactions",):
                        continue
                    for row in conn.execute(f"SELECT * FROM {table}").fetchall():
                        parts.append(repr(row))
                audit_dump = "\n".join(parts)
            finally:
                conn.close()
        paths.append(audit_dump)
        combined = "\n".join(paths)
        for secret in (
            "SUPERSECRET_ACCESS_123",
            "SUPERSECRET_REFRESH_456",
            "client-secret-supersecret",
        ):
            self.assertNotIn(secret, combined)
        self.assertEqual(stat.S_IMODE(os.stat(self.token_file).st_mode), 0o600)
        # Doctor exposes only the enum state and revision.
        info = json.loads(raw_doctor)
        self.assertIn(info["oauth2"]["state"], xbot_oauth2.TOKEN_STATES)
        self.assertIsInstance(info["oauth2"]["revision"], int)


if __name__ == "__main__":
    unittest.main()
