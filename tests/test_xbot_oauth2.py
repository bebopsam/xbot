"""Offline tests for crash-safe OAuth 2.0 refresh CAS, lineage, and recovery."""
from __future__ import annotations

import contextlib
import io
import json
import logging
import multiprocessing
import os
import signal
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


def _mp_refresh_child(token_file, started, result_q, calls_path, mode, delay):
    import xbot_oauth2 as oauth

    def fake_urlopen(req, timeout=None):
        with open(calls_path, "a", encoding="utf-8") as fh:
            fh.write("POST\n")
        started.set()
        if mode == "hang":
            time.sleep(30.0)
        else:
            time.sleep(delay)
        return _Resp(
            json.dumps(
                {
                    "access_token": "child-access",
                    "refresh_token": "child-refresh",
                    "expires_in": 3600,
                    "scope": "tweet.read tweet.write",
                }
            ).encode("utf-8")
        )

    oauth.urlopen = fake_urlopen
    try:
        result_q.put(("ok", oauth.refresh()))
    except BaseException as exc:  # noqa: BLE001
        result_q.put(("err", type(exc).__name__, str(exc)))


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

        waiter_entered = threading.Event()
        flights = {"owner": 0, "waiter": 0, "once": 0, "claims": 0}
        real_join = xbot_oauth2._join_flight
        real_once = xbot_oauth2._refresh_once
        real_claim = xbot_oauth2._store_claim

        def spy_join(key):
            flight, owner = real_join(key)
            if owner:
                flights["owner"] += 1
            else:
                flights["waiter"] += 1
                waiter_entered.set()
            return flight, owner

        def spy_once(*args, **kwargs):
            flights["once"] += 1
            return real_once(*args, **kwargs)

        def spy_claim(*args, **kwargs):
            flights["claims"] += 1
            return real_claim(*args, **kwargs)

        with mock.patch.object(xbot_oauth2, "urlopen", side_effect=fake_urlopen), \
                mock.patch.object(xbot_oauth2, "_join_flight", side_effect=spy_join), \
                mock.patch.object(xbot_oauth2, "_refresh_once", side_effect=spy_once), \
                mock.patch.object(xbot_oauth2, "_store_claim", side_effect=spy_claim):
            t1 = threading.Thread(target=worker)
            t2 = threading.Thread(target=worker)
            t1.start()
            self.assertTrue(started.wait(3.0))
            t2.start()
            # Prove the second caller entered the waiter path and is blocked.
            self.assertTrue(waiter_entered.wait(3.0))
            self.assertEqual(flights["owner"], 1)
            self.assertEqual(flights["waiter"], 1)
            self.assertEqual(flights["once"], 1)
            self.assertEqual(flights["claims"], 1)
            self.assertEqual(len(calls), 1)
            self.assertEqual(results, [])
            self.assertEqual(errors, [])
            release.set()
            t1.join(5.0)
            t2.join(5.0)
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(flights["once"], 1)
        self.assertEqual(flights["claims"], 1)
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
        self.assertEqual(xbot_oauth2._store_read_meta().get("state"), "ready")
        self.assertEqual(xbot_oauth2.status()["state"], "ready")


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


class ErrorBodyReflectionTest(OAuth2StateBase):
    def test_http_400_reflected_tokens_absent_from_exception_logs_doctor_and_audit(self):
        self.store_initial(
            access="SECRET_ACCESS_ABC",
            refresh="SECRET_REFRESH_XYZ",
        )
        before = self.raw_record()
        reflected = json.dumps(
            {
                "error": "invalid_grant",
                "error_description": (
                    "bad refresh_token=SECRET_REFRESH_XYZ "
                    "access_token=SECRET_ACCESS_ABC"
                ),
                "token": "SECRET_REFRESH_XYZ",
            }
        ).encode("utf-8")
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        root = logging.getLogger()
        root.addHandler(handler)
        caught = []
        try:
            with mock.patch.object(
                xbot_oauth2, "urlopen", return_value=_Resp(reflected, status=400)
            ), self.assertRaises(xbot_oauth2.OAuth2Error) as ctx:
                xbot_oauth2.refresh()
            caught.append(str(ctx.exception))
            self.assertEqual(ctx.exception.status, 400)
            self.assertEqual(self.raw_record(), before)
            # XApiError must not copy reflected token material from OAuth2Error.
            xapi_oauth2 = xbot_xapi.xbot_oauth2
            with mock.patch.object(
                xapi_oauth2, "get_access_token", return_value="SECRET_ACCESS_ABC"
            ), mock.patch.object(
                xapi_oauth2,
                "send_api",
                return_value=oauth2_resp(401, "denied"),
            ), mock.patch.object(
                xapi_oauth2,
                "urlopen",
                return_value=_Resp(reflected, status=400),
            ), self.assertRaises(xbot_xapi.XApiError) as xctx:
                xbot_xapi.request("GET", "/tweets/5", profile_home=self.td)
            caught.append(str(xctx.exception))
            # Unkeyed/plain and error_description-only reflections too.
            for body in (
                reflected,
                b"SECRET_REFRESH_XYZ SECRET_ACCESS_ABC plain denial",
                json.dumps(
                    {"error_description": "SECRET_REFRESH_XYZ SECRET_ACCESS_ABC"}
                ).encode("utf-8"),
            ):
                with mock.patch.object(
                    xbot_oauth2, "urlopen", return_value=_Resp(body, status=400)
                ), self.assertRaises(xbot_oauth2.OAuth2Error) as c:
                    xbot_oauth2.refresh()
                caught.append(str(c.exception))
            doctor_raw = xbot_tools._tool_doctor(_profile_home=self.td)
            caught.append(doctor_raw)
            caught.append(stream.getvalue())
        finally:
            root.removeHandler(handler)
        db_path = os.path.join(self.state_dir, "xbot.sqlite3")
        if os.path.isfile(db_path):
            conn = sqlite3.connect(db_path)
            try:
                tables = [
                    row[0]
                    for row in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                ]
                for table in tables:
                    for row in conn.execute(f"SELECT * FROM {table}").fetchall():
                        caught.append(repr(row))
            finally:
                conn.close()
        combined = "\n".join(caught)
        for secret in (
            "SECRET_ACCESS_ABC",
            "SECRET_REFRESH_XYZ",
            "client-secret-supersecret",
            "error_description",
        ):
            self.assertNotIn(secret, combined)
        self.assertIn("invalid_grant", caught[0])

    def test_do_compatibility_helper_does_not_echo_raw_error_body(self):
        body = b'{"error":"invalid_grant","access_token":"SECRET_ACCESS_ABC"}'
        with mock.patch.object(
            xbot_oauth2, "urlopen", return_value=_Resp(body, status=400)
        ), self.assertRaises(xbot_oauth2.OAuth2Error) as ctx:
            xbot_oauth2._do("GET", "/tweets/5", None, None, "SECRET_ACCESS_ABC")
        self.assertEqual(ctx.exception.status, 400)
        self.assertNotIn("SECRET_ACCESS_ABC", str(ctx.exception))
        self.assertIn("invalid_grant", str(ctx.exception))

    def test_non_allowlisted_error_value_is_not_surfaced(self):
        self.store_initial()
        before = self.raw_record()
        body = b'{"error":"SECRET_ACCESS_ABC"}'
        with mock.patch.object(
            xbot_oauth2, "urlopen", return_value=_Resp(body, status=400)
        ), self.assertRaises(xbot_oauth2.OAuth2Error) as ctx:
            xbot_oauth2.refresh()
        self.assertEqual(ctx.exception.status, 400)
        self.assertNotIn("SECRET_ACCESS_ABC", str(ctx.exception))
        self.assertEqual(self.raw_record(), before)
        with mock.patch.object(
            xbot_oauth2, "urlopen", return_value=_Resp(body, status=400)
        ), self.assertRaises(xbot_oauth2.OAuth2Error) as do_ctx:
            xbot_oauth2._do("GET", "/tweets/5", None, None, "SECRET_TOKEN_XYZ")
        self.assertEqual(do_ctx.exception.status, 400)
        self.assertNotIn("SECRET_ACCESS_ABC", str(do_ctx.exception))


def oauth2_resp(status, body):
    return xbot_oauth2.RawResponse(status, {}, body)


class RequiredRefreshTokenTest(OAuth2StateBase):
    def test_refresh_response_without_refresh_token_leaves_record_byte_identical(self):
        self.store_initial()
        before = self.raw_record()
        revision_before = xbot_oauth2._store_read_meta().get("revision")
        body = json.dumps(
            {"access_token": "new-access", "expires_in": 3600}
        ).encode("utf-8")
        with mock.patch.object(
            xbot_oauth2, "urlopen", return_value=_Resp(body)
        ), self.assertRaises(xbot_oauth2.OAuth2ResponseError):
            xbot_oauth2.refresh()
        self.assertEqual(self.raw_record(), before)
        self.assertEqual(
            xbot_oauth2._store_read_meta().get("revision"), revision_before
        )
        self.assertEqual(
            xbot_oauth2._store_read_meta().get("claim"), ""
        )

    def test_empty_refresh_token_also_rejected_byte_identical(self):
        self.store_initial()
        before = self.raw_record()
        body = json.dumps(
            {"access_token": "new-access", "refresh_token": "", "expires_in": 3600}
        ).encode("utf-8")
        with mock.patch.object(
            xbot_oauth2, "urlopen", return_value=_Resp(body)
        ), self.assertRaises(xbot_oauth2.OAuth2ResponseError):
            xbot_oauth2.refresh()
        self.assertEqual(self.raw_record(), before)


class ClearedLineageAndLegacyTest(OAuth2StateBase):
    def _reset(self):
        for name in os.listdir(self.td):
            path = os.path.join(self.td, name)
            if os.path.isfile(path):
                with contextlib.suppress(OSError):
                    os.remove(path)
        if os.path.isdir(self.state_dir):
            for name in os.listdir(self.state_dir):
                with contextlib.suppress(OSError):
                    os.remove(os.path.join(self.state_dir, name))

    def test_clearing_each_identity_env_var_quarantines(self):
        for action in ("unset", "empty"):
            for env_key in ("XBOT_CLIENT_ID", "XBOT_USER_ID", "XBOT_OAUTH_SEED"):
                with self.subTest(action=action, env_key=env_key):
                    self._reset()
                    os.environ["XBOT_CLIENT_ID"] = "client-old"
                    os.environ["XBOT_USER_ID"] = "42"
                    os.environ["XBOT_OAUTH_SEED"] = "seed-old"
                    self.store_initial()
                    if action == "unset":
                        os.environ.pop(env_key, None)
                    else:
                        os.environ[env_key] = ""
                    self.assertEqual(xbot_oauth2.status()["state"], "error")
                    self.assertEqual(xbot_oauth2.load_tokens(), {})
                    self.assertFalse(os.path.exists(self.token_file))
                    with self.assertRaises(xbot_oauth2.OAuth2Error):
                        xbot_oauth2.get_access_token()

    def test_legacy_record_without_lineage_checks_present_identity_fields(self):
        # Matching legacy record is accepted.
        self.save_record(
            {
                "access_token": "legacy-access",
                "refresh_token": "legacy-refresh",
                "client_id": "client-old",
                "user_id": "42",
            }
        )
        self.assertEqual(xbot_oauth2.load_tokens().get("access_token"), "legacy-access")
        # Rotating any present legacy identity field quarantines before use.
        self.save_record(
            {
                "access_token": "legacy-access",
                "refresh_token": "legacy-refresh",
                "client_id": "client-old",
                "user_id": "42",
            }
        )
        os.environ["XBOT_CLIENT_ID"] = "client-new"
        self.assertEqual(xbot_oauth2.status()["state"], "error")
        self.assertEqual(xbot_oauth2.load_tokens(), {})
        self.assertFalse(os.path.exists(self.token_file))
        # Clearing an env identity var also mismatches a legacy record field.
        self._reset()
        os.environ["XBOT_CLIENT_ID"] = "client-old"
        self.save_record(
            {"access_token": "legacy-access", "client_id": "client-old"}
        )
        os.environ["XBOT_CLIENT_ID"] = ""
        self.assertEqual(xbot_oauth2.load_tokens(), {})
        self.assertFalse(os.path.exists(self.token_file))


class DoctorReconciliationTest(OAuth2StateBase):
    def test_doctor_reports_idle_after_token_file_deleted(self):
        self.store_initial()
        self.assertEqual(xbot_oauth2.status()["state"], "ready")
        os.remove(self.token_file)
        status = xbot_oauth2.status()
        self.assertEqual(status["state"], "idle")
        self.assertFalse(xbot_oauth2.has_user_token())
        info = json.loads(xbot_tools._tool_doctor(_profile_home=self.td))
        self.assertEqual(info["oauth2"]["state"], "idle")

    def test_orphan_release_with_no_token_sets_idle_state(self):
        lineage = xbot_oauth2.lineage_fingerprint("42", "client-old", "seed-old")
        ok, _info = xbot_oauth2._store_claim("orphan-no-token", lineage)
        self.assertTrue(ok)
        recovered = xbot_oauth2.recover_pending_refresh()
        self.assertIsInstance(recovered, dict)
        meta = xbot_oauth2._store_read_meta()
        self.assertEqual(meta.get("claim"), "")
        self.assertEqual(meta.get("state"), "idle")
        self.assertEqual(xbot_oauth2.status()["state"], "idle")


class InvalidateAndConditionalEmptyTest(OAuth2StateBase):
    def test_invalidate_access_token_conditional_and_revision(self):
        self.store_initial()
        before = self.raw_record()
        before_rev = int(xbot_oauth2.status()["revision"])
        self.assertFalse(xbot_oauth2.invalidate_access_token("different-token"))
        self.assertEqual(self.raw_record(), before)
        self.assertTrue(xbot_oauth2.invalidate_access_token("access-old"))
        changed = self.raw_record()
        self.assertNotEqual(changed, before)
        stored = xbot_oauth2.load_tokens()
        self.assertFalse(stored.get("access_token"))
        self.assertEqual(stored.get("refresh_token"), "refresh-old")
        self.assertEqual(stored.get("state"), "error")
        self.assertGreater(int(stored.get("revision") or 0), before_rev)
        self.assertEqual(xbot_oauth2.status()["state"], "error")
        self.assertGreater(xbot_oauth2.status()["revision"], before_rev)

    def _conditional_flow(self):
        before = self.raw_record() if os.path.exists(self.token_file) else None
        meta_before = xbot_oauth2._store_read_meta()
        with mock.patch.object(
            xbot_oauth2, "get_access_token", return_value="access-old"
        ), mock.patch.object(
            xbot_oauth2,
            "send_api",
            return_value=oauth2_resp(401, "HTTP 401 on GET /tweets/5: denied"),
        ), mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("must not refresh")
        ), self.assertRaises(xbot_xapi.XApiError) as ctx:
            xbot_xapi.request(
                "GET", "/tweets/5", auth="oauth2", profile_home=self.td
            )
        self.assertEqual(ctx.exception.status, 401)
        after = self.raw_record() if os.path.exists(self.token_file) else None
        self.assertEqual(after, before)
        self.assertEqual(xbot_oauth2._store_read_meta(), meta_before)

    def test_401_with_empty_access_token_record_is_conditional(self):
        self.store_initial()
        record = xbot_oauth2.load_tokens()
        record["access_token"] = ""
        self.save_record(record)
        self._conditional_flow()

    def test_401_after_invalidation_between_401_is_conditional(self):
        self.store_initial()
        self.assertTrue(xbot_oauth2.invalidate_access_token("access-old"))
        self._conditional_flow()

    def test_401_with_quarantined_or_drifted_lineage_is_conditional(self):
        # Drifted but not yet quarantined: no mutation at all.
        self.store_initial()
        os.environ["XBOT_CLIENT_ID"] = "client-drifted"
        self._conditional_flow()
        # Already quarantined: stays missing with error meta unchanged.
        self.assertEqual(xbot_oauth2.load_tokens(), {})
        self.assertFalse(os.path.exists(self.token_file))
        self._conditional_flow()

    def test_refresh_expected_access_refuses_empty_or_quarantined_before_writes(self):
        self.store_initial()
        self.assertTrue(xbot_oauth2.invalidate_access_token("access-old"))
        before = self.raw_record()
        meta_before = xbot_oauth2._store_read_meta()
        with mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("must not POST")
        ), self.assertRaises(xbot_oauth2.OAuth2Error):
            xbot_oauth2.refresh(expected_access="access-old")
        self.assertEqual(self.raw_record(), before)
        self.assertEqual(xbot_oauth2._store_read_meta(), meta_before)
        # Quarantined missing file/meta error refuses before claim/file writes.
        self.store_initial()
        os.environ["XBOT_CLIENT_ID"] = "client-drifted"
        self.assertEqual(xbot_oauth2.load_tokens(), {})
        meta_error = xbot_oauth2._store_read_meta()
        self.assertEqual(meta_error.get("state"), "error")
        with mock.patch.object(
            xbot_oauth2, "urlopen", side_effect=AssertionError("must not POST")
        ), self.assertRaises(xbot_oauth2.OAuth2Error):
            xbot_oauth2.refresh(expected_access="access-old")
        self.assertFalse(os.path.exists(self.token_file))
        self.assertEqual(xbot_oauth2._store_read_meta(), meta_error)


class SlowExchangeAndCrossProcessTest(OAuth2StateBase):
    def _expire_claim_in_store(self):
        store = xbot_oauth2._open_meta_store()
        old = int(time.time()) - 120
        with store.transaction() as conn:
            pid = store.profile_id
            key = xbot_oauth2._meta_key()
            lease_name = xbot_oauth2._lease_name()
            meta = xbot_oauth2._read_meta_conn(conn, pid, key)
            meta["claim_expires_at"] = old
            xbot_oauth2._write_meta_conn(conn, pid, key, meta, old)
            conn.execute(
                "UPDATE leases SET expires_at=? WHERE profile_id=? AND lease_name=?",
                (old, pid, lease_name),
            )

    def test_expired_but_live_owner_claim_not_stolen_and_response_preserved(self):
        self.store_initial()
        self.assertGreater(
            xbot_oauth2._effective_claim_ttl(),
            int(float(xbot_oauth2.TIMEOUT)),
        )
        initial = xbot_oauth2.load_tokens()
        started = threading.Event()
        release = threading.Event()
        owner_results = []
        second_results = []
        second_posts = []
        errors = []

        def owner_urlopen(req, timeout=None):
            started.set()
            release.wait(5.0)
            return _Resp(self.token_response_body("owner-access", "owner-refresh"))

        def second_urlopen(req, timeout=None):
            second_posts.append(req.data)
            return _Resp(self.token_response_body("stolen-access", "stolen-refresh"))

        def owner_worker():
            try:
                with mock.patch.object(
                    xbot_oauth2, "urlopen", side_effect=owner_urlopen
                ):
                    owner_results.append(xbot_oauth2.refresh())
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        def second_worker():
            try:
                with mock.patch.object(
                    xbot_oauth2, "urlopen", side_effect=second_urlopen
                ):
                    second_results.append(
                        xbot_oauth2._refresh_once(initial, "access-old", None)
                    )
            except BaseException as exc:  # noqa: BLE001
                errors.append(exc)

        owner = threading.Thread(target=owner_worker)
        owner.start()
        self.assertTrue(started.wait(3.0))
        self._expire_claim_in_store()
        second = threading.Thread(target=second_worker)
        second.start()
        time.sleep(0.25)
        self.assertEqual(second_posts, [])
        self.assertTrue(second.is_alive())
        release.set()
        owner.join(5.0)
        second.join(5.0)
        self.assertFalse(owner.is_alive())
        self.assertFalse(second.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(owner_results, ["owner-access"])
        self.assertEqual(second_results, ["owner-access"])
        self.assertEqual(second_posts, [])
        stored = xbot_oauth2.load_tokens()
        self.assertEqual(stored["access_token"], "owner-access")
        self.assertEqual(stored["refresh_token"], "owner-refresh")

    def test_claim_heartbeat_renew_extends_expiry(self):
        lineage = xbot_oauth2.lineage_fingerprint("42", "client-old", "seed-old")
        ok, _hb_info = xbot_oauth2._store_claim("hb-claim", lineage, ttl=2, now=100)
        self.assertTrue(ok)
        xbot_oauth2._remember_active_claim("hb-claim")
        try:
            self.assertTrue(
                xbot_oauth2._store_renew_claim("hb-claim", ttl=40, now=110)
            )
            meta = xbot_oauth2._store_read_meta()
            self.assertEqual(meta.get("claim"), "hb-claim")
            expires = meta.get("claim_expires_at")
            self.assertIsInstance(expires, int)
            self.assertEqual(expires, 150)
        finally:
            xbot_oauth2._forget_active_claim("hb-claim")

    def test_two_process_refresh_single_post_and_same_token(self):
        self.store_initial()
        ctx = multiprocessing.get_context("fork")
        calls_path = os.path.join(self.td, "calls.log")
        started = ctx.Event()
        result_q = ctx.Queue()
        child = ctx.Process(
            target=_mp_refresh_child,
            args=(self.token_file, started, result_q, calls_path, "ok", 0.4),
        )
        child.start()
        try:
            self.assertTrue(started.wait(5.0))
            parent_posts = []

            def parent_urlopen(req, timeout=None):
                parent_posts.append(req.data)
                return _Resp(self.token_response_body("parent-access", "parent-refresh"))

            with mock.patch.object(
                xbot_oauth2, "urlopen", side_effect=parent_urlopen
            ):
                parent_token = xbot_oauth2.refresh()
            child.join(10.0)
            self.assertEqual(child.exitcode, 0)
            status, child_token = result_q.get(timeout=3.0)
        finally:
            if child.is_alive():
                child.kill()
                child.join(5.0)
        self.assertEqual(status, "ok")
        self.assertEqual(parent_token, "child-access")
        self.assertEqual(child_token, "child-access")
        self.assertEqual(parent_posts, [])
        with open(calls_path, encoding="utf-8") as fh:
            self.assertEqual(len(fh.read().splitlines()), 1)

    def test_sigkill_owner_waiter_recovers_and_succeeds(self):
        self.store_initial()
        ctx = multiprocessing.get_context("fork")
        calls_path = os.path.join(self.td, "calls.log")
        started = ctx.Event()
        result_q = ctx.Queue()
        child = ctx.Process(
            target=_mp_refresh_child,
            args=(self.token_file, started, result_q, calls_path, "hang", 0),
        )
        child.start()
        parent_calls = []
        parent_results = []
        parent_errors = []

        def parent_urlopen(req, timeout=None):
            parent_calls.append(req.data)
            return _Resp(self.token_response_body("recovered-access", "recovered-refresh"))

        def parent_worker():
            try:
                with mock.patch.object(
                    xbot_oauth2, "urlopen", side_effect=parent_urlopen
                ):
                    parent_results.append(xbot_oauth2.refresh())
            except BaseException as exc:  # noqa: BLE001
                parent_errors.append(exc)

        thread = None
        try:
            self.assertTrue(started.wait(5.0))
            thread = threading.Thread(target=parent_worker)
            thread.start()
            time.sleep(0.25)
            self.assertTrue(thread.is_alive())
            self.assertIsNotNone(child.pid)
            assert child.pid is not None
            os.kill(child.pid, signal.SIGKILL)
            child.join(5.0)
            thread.join(10.0)
        finally:
            if child.is_alive():
                child.kill()
                child.join(5.0)
            if thread is not None and thread.is_alive():
                thread.join(5.0)
        self.assertIsNotNone(thread)
        assert thread is not None
        self.assertFalse(thread.is_alive())
        self.assertEqual(parent_errors, [])
        self.assertEqual(parent_results, ["recovered-access"])
        self.assertEqual(len(parent_calls), 1)
        stored = xbot_oauth2.load_tokens()
        self.assertEqual(stored["access_token"], "recovered-access")
        self.assertEqual(xbot_oauth2._store_read_meta().get("claim"), "")
        self.assertEqual(xbot_oauth2.status()["state"], "ready")


if __name__ == "__main__":
    unittest.main()
