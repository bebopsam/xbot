"""Fail-first contract tests for issue #32: per-account X rate limiter and writer lease.

These tests are offline, deterministic, stdlib-only unittest tests. They use
temporary profile directories, an injected callable clock (``now``), and a
fake transport for ``xbot_xapi``/``xbot_oauth2``/``xbot_activity``.

Public contract exercised (see issue #32's Phase 1 solution comment):

- ``xbot_rate_limit.classify(method, path)`` returns an endpoint spec
  (mapping or object) with ``endpoint_key``, ``action``, ``exempt`` and
  ``buckets`` (each with ``scope``, ``window_seconds`` and ``limit``).
  Unknown endpoints raise a typed error with ``kind == "unclassified_endpoint"``.
- ``xbot_rate_limit.reserve(profile_home, account_id, app_id, endpoint_key,
  *, owner=None, fencing_token=None, now=clock)`` atomically reserves one
  call across every applicable bucket and returns a reservation with
  ``reservation_id``; denials raise ``RateLimitError`` with one of the
  documented ``ERROR_KINDS``. Writes (post/like) require a valid writer lease,
  reads do not.
- ``xbot_rate_limit.observe(profile_home, reservation_id, status, *,
  headers=None, body=None, owner=None, fencing_token=None, now=clock)``
  records outcome headers/RFC7807 body/status in a new transaction and returns
  an outcome (or raises ``RateLimitError`` for terminal conditions) carrying
  ``kind``. Conservative headers never raise capacity.
- ``xbot_rate_limit.writer_lease(profile_home, account_id, action, *,
  owner=None, ttl=None, now=clock)`` is a non-blocking context manager yielding
  a lease with ``owner``, ``fencing_token`` and ``expires_at``. The lease lives
  in #30's generic ``leases`` table as ``x_writer:<account>:<post|like>``.
- ``xbot_rate_limit.peek(profile_home, account_id, app_id, endpoint_key, *,
  now=clock)`` is non-consuming; ``hydration_cost(parent_depth, has_quoted,
  extra_root)`` returns the number of additional tweet_read calls.
- ``xbot_rate_limit.metrics_snapshot(profile_home, *, now=clock)`` reports
  buckets/counters/queues/providers/leases without mutating state.
- ``xbot_rate_limit.ERROR_KINDS`` contains the seven #31 error kinds.

All state lives in the profile's #30 ``xbot.sqlite3`` (tables
``x_rate_buckets``, ``x_rate_reservations``, ``x_rate_audit``); no separate DB
and no runtime ``state.json`` fallback.
"""
from __future__ import annotations

import calendar
import contextlib
import email.message
import email.utils
import io
import json
import multiprocessing
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from collections import deque
from unittest import mock

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import xbot_activity  # noqa: E402
import xbot_oauth2  # noqa: E402
import xbot_xapi  # noqa: E402

try:
    import xbot_rate_limit  # noqa: E402
except Exception as exc:  # pragma: no cover - fail-first before module lands
    xbot_rate_limit = None
    _RATE_LIMIT_IMPORT_ERROR = exc
else:
    _RATE_LIMIT_IMPORT_ERROR = None


T0 = calendar.timegm((2026, 12, 15, 12, 0, 0))
ACCT = "42"
APP = "app-hash-1"
EXPECTED_ERROR_KINDS = {
    "rate_limited",
    "quota_paused",
    "usage_capped",
    "writer_lease_busy",
    "writer_lease_lost",
    "store_unavailable",
    "unclassified_endpoint",
}


class Clock:
    """Deterministic callable epoch clock compatible with #30's now callable."""

    def __init__(self, start=T0):
        self.t = int(start)

    def __call__(self):
        return self.t

    def set(self, value):
        self.t = int(value)

    def advance(self, seconds):
        self.t += int(seconds)


def _get(obj, *names, default=None):
    for name in names:
        if isinstance(obj, dict):
            if name in obj and obj[name] is not None:
                return obj[name]
        elif hasattr(obj, name):
            value = getattr(obj, name)
            if value is not None:
                return value
    return default


def _kind(obj):
    if isinstance(obj, BaseException):
        value = getattr(obj, "kind", None)
        if value is None:
            value = getattr(obj, "error_kind", None)
    else:
        value = _get(obj, "kind", "error_kind")
    return str(value).lower() if value is not None else ""


def _endpoint_key(spec):
    if isinstance(spec, str):
        return spec
    return str(_get(spec, "endpoint_key", "key", "name", default=""))


def _is_exempt(spec):
    if isinstance(spec, str):
        return False
    if bool(_get(spec, "exempt", default=False)):
        return True
    action = str(_get(spec, "action", default="")).lower()
    return action in ("exempt", "exempted")


def _bucket_desc(bucket):
    if isinstance(bucket, (tuple, list)) and len(bucket) >= 3:
        return (str(bucket[0]), int(bucket[1]), int(bucket[2]))
    scope = str(_get(bucket, "scope", default=""))
    window = int(_get(bucket, "window_seconds", "window", "limit_window", default=0))
    limit = int(_get(bucket, "limit", "capacity", "max", default=0))
    return (scope, window, limit)


def _spec_buckets(spec):
    raw = _get(spec, "buckets", "limits", "dimensions", default=[])
    if isinstance(raw, dict):
        items = []
        for key, value in raw.items():
            if isinstance(value, dict):
                item = dict(value)
                item.setdefault("scope", key)
                items.append(item)
            elif isinstance(value, (tuple, list)) and len(value) >= 2:
                items.append((key, value[0], value[1]))
            else:
                items.append((key, value))
        return items
    return list(raw or [])


def _res_id(reservation):
    if isinstance(reservation, (str, int)):
        return str(reservation)
    value = _get(reservation, "reservation_id", "id")
    if value is None:
        raise AssertionError(f"reservation has no reservation_id: {reservation!r}")
    return str(value)


def _lease_owner(lease):
    value = _get(lease, "owner")
    if not value:
        raise AssertionError(f"lease has no owner: {lease!r}")
    return str(value)


def _lease_token(lease):
    value = _get(lease, "fencing_token", "token", "fence")
    if value is None:
        raise AssertionError(f"lease has no fencing token: {lease!r}")
    return int(value)


def _lease_expires(lease):
    value = _get(lease, "expires_at")
    if value is None:
        raise AssertionError(f"lease has no expires_at: {lease!r}")
    return int(value)


def _peek_allowed(result):
    value = _get(result, "allowed", "ok", "permitted")
    if value is None:
        raise AssertionError(f"peek result has no allowed/ok flag: {result!r}")
    return bool(value)


def _hydration_int(value):
    if isinstance(value, bool):
        raise AssertionError(f"hydration_cost returned bool: {value!r}")
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, dict):
        for key in ("tweet_read", "total", "reads"):
            if key in value:
                return int(value[key])
        numeric = [v for v in value.values() if isinstance(v, (int, float)) and not isinstance(v, bool)]
        if numeric:
            return int(sum(numeric))
    raise AssertionError(f"unexpected hydration_cost result: {value!r}")


def _mp_read_worker(profile_home, account_id, app_id, endpoint_key, barrier, count, out, stamp):
    """Process worker for the cross-process reservation boundary race."""
    import xbot_rate_limit as rl  # local import after fork

    try:
        barrier.wait(30)
    except Exception as exc:  # pragma: no cover - broken barrier
        out.put(("barrier", repr(exc)))
        return
    ok = 0
    denied = 0
    errors = []
    for _ in range(count):
        try:
            rl.reserve(
                profile_home,
                account_id,
                app_id,
                endpoint_key,
                now=lambda: stamp,
            )
            ok += 1
        except Exception as exc:  # noqa: BLE001
            if _kind(exc) in ("rate_limited", "quota_paused"):
                denied += 1
            else:
                errors.append(repr(exc))
    out.put((ok, denied, errors))


class FakeResponse:
    def __init__(self, status=200, body=None, headers=None):
        self.status = status
        if body is None:
            body = {}
        if isinstance(body, (dict, list)):
            body = json.dumps(body).encode("utf-8")
        elif isinstance(body, str):
            body = body.encode("utf-8")
        self._body = body
        message = email.message.Message()
        for key, value in (headers or {}).items():
            message.add_header(str(key), str(value))
        self.headers = message
        self._closed = False

    def read(self):
        return self._body

    def getcode(self):
        return self.status

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self._closed = True
        return False


class FakeTransport:
    """Intercept urllib requests in xapi/oauth2/activity without network."""

    def __init__(self, responses=None, default=None, handler=None):
        self.responses = deque(responses or [])
        self.default = default or FakeResponse(200, {"data": {"id": "1", "text": "ok"}})
        self.handler = handler
        self.calls = []
        self.lock = threading.Lock()

    def __call__(self, req, *args, **kwargs):
        if isinstance(req, urllib.request.Request):
            url = req.full_url
            method = req.get_method()
            headers = {k.lower(): v for k, v in req.header_items()}
            body = req.data
        else:
            url = str(req)
            method = "POST" if kwargs.get("data") is not None else "GET"
            headers = {str(k).lower(): str(v) for k, v in (kwargs.get("headers") or {}).items()}
            body = kwargs.get("data")
        info = {"method": method, "url": url, "headers": headers, "body": body}
        with self.lock:
            self.calls.append(info)
            if len(self.calls) > 250:
                raise AssertionError("runaway HTTP retry storm detected")
        item = None
        if self.handler is not None:
            item = self.handler(info, self)
        if item is None:
            with self.lock:
                item = self.responses.popleft() if self.responses else self.default
        if callable(item) and not isinstance(item, (FakeResponse, BaseException)):
            item = item(info)
        if isinstance(item, BaseException):
            raise item
        if isinstance(item, urllib.error.HTTPError):
            raise item
        if not isinstance(item, FakeResponse):
            raise AssertionError(f"fake transport got unexpected response {item!r}")
        if item.status >= 400:
            raise urllib.error.HTTPError(
                url,
                item.status,
                "fake error",
                item.headers,
                io.BytesIO(item.read()),
            )
        return item


class RateLimitTestBase(unittest.TestCase):
    def setUp(self):
        self._saved_env = dict(os.environ)
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        self._td = tempfile.TemporaryDirectory()
        self.addCleanup(self._td.cleanup)
        self.profile = self._td.name
        os.environ.update(
            {
                "HERMES_HOME": self.profile,
                "XBOT_USER_ID": ACCT,
                "XBOT_HTTP_TIMEOUT": "20",
                "XBOT_API_BASE": "https://api.x.com/2",
                "XBOT_TOKEN_FILE": os.path.join(self.profile, "no-oauth2.json"),
            }
        )
        self.clock = Clock(T0)
        self.rl = self._require_rate_limit()

    def tearDown(self):
        for key in list(os.environ):
            if key.startswith("XBOT_") or key == "HERMES_HOME":
                os.environ.pop(key, None)
        os.environ.update(self._saved_env)

    def _require_rate_limit(self):
        if xbot_rate_limit is None:
            self.fail(
                f"xbot_rate_limit.py is not implemented yet (fail-first): "
                f"{_RATE_LIMIT_IMPORT_ERROR!r}"
            )
        return xbot_rate_limit

    def _new_profile(self):
        td = tempfile.TemporaryDirectory()
        self.addCleanup(td.cleanup)
        return td.name

    def _db_path(self, profile_home=None):
        base = profile_home or self.profile
        return os.path.join(base, "xbot", "xbot.sqlite3")

    def _query(self, sql, params=(), profile_home=None):
        path = self._db_path(profile_home)
        self.assertTrue(os.path.isfile(path), f"missing store DB {path}")
        conn = sqlite3.connect(path)
        conn.row_factory = sqlite3.Row
        try:
            return [dict(row) for row in conn.execute(sql, params).fetchall()]
        finally:
            conn.close()

    def _rows(self, table, profile_home=None):
        if not os.path.isfile(self._db_path(profile_home)):
            return []
        return self._query(f"SELECT * FROM {table}", profile_home=profile_home)

    def _rows_for_endpoint(self, endpoint_key, profile_home=None):
        if not os.path.isfile(self._db_path(profile_home)):
            return []
        rows = self._rows("x_rate_buckets", profile_home=profile_home)
        exact = [r for r in rows if str(r.get("last_endpoint")) == endpoint_key]
        if exact:
            return exact
        return [
            r
            for r in rows
            if endpoint_key in str(r.get("last_endpoint", ""))
            or endpoint_key in str(r.get("bucket_key", ""))
        ]

    def _db_text(self, profile_home=None):
        path = self._db_path(profile_home)
        conn = sqlite3.connect(path)
        chunks = []
        try:
            tables = [
                row[0]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                ).fetchall()
            ]
            for table in tables:
                for row in conn.execute(f'SELECT * FROM "{table}"').fetchall():
                    chunks.append(" ".join(str(v) for v in row if v is not None))
        finally:
            conn.close()
        return "\n".join(chunks)

    def _dir_contains(self, directory, needle):
        raw = needle.encode("utf-8")
        for root, _dirs, files in os.walk(directory):
            for name in files:
                path = os.path.join(root, name)
                try:
                    with open(path, "rb") as fh:
                        if raw in fh.read():
                            return True
                except OSError:
                    continue
        return False

    def _assert_rate_limit_error(self, kinds, fn, *args, **kwargs):
        if isinstance(kinds, str):
            kinds = {kinds}
        else:
            kinds = set(kinds)
        try:
            result = fn(*args, **kwargs)
        except AssertionError:
            raise
        except Exception as exc:  # noqa: BLE001
            kind = _kind(exc)
            self.assertIn(
                kind,
                kinds,
                f"expected error kind {sorted(kinds)}, got kind={kind!r} exc={exc!r}",
            )
            return exc
        self.fail(f"expected error kind {sorted(kinds)} but call returned {result!r}")

    def _enter_error(self, kinds, manager):
        if isinstance(kinds, str):
            kinds = {kinds}
        else:
            kinds = set(kinds)
        try:
            entered = manager.__enter__()
        except AssertionError:
            raise
        except Exception as exc:  # noqa: BLE001
            kind = _kind(exc)
            self.assertIn(
                kind,
                kinds,
                f"expected error kind {sorted(kinds)}, got kind={kind!r} exc={exc!r}",
            )
            return exc
        try:
            manager.__exit__(None, None, None)
        except Exception:
            pass
        self.fail(f"expected error kind {sorted(kinds)} but context entered {entered!r}")

    def _observe(self, reservation_id, status, *, headers=None, body=None,
                 owner=None, fencing_token=None, profile_home=None, now=None):
        kwargs = {
            "headers": headers or {},
            "body": body,
            "owner": owner,
            "fencing_token": fencing_token,
            "now": self.clock if now is None else now,
        }
        try:
            return self.rl.observe(
                profile_home or self.profile,
                reservation_id,
                status,
                **kwargs,
            )
        except self.rl.RateLimitError as exc:
            return exc

    def _reserve_write(self, endpoint_key, lease, account=ACCT, app=APP,
                       profile_home=None, now=None):
        return self.rl.reserve(
            profile_home or self.profile,
            account,
            app,
            endpoint_key,
            owner=_lease_owner(lease),
            fencing_token=_lease_token(lease),
            now=self.clock if now is None else now,
        )

    def _patch_transport(self, fake):
        stack = contextlib.ExitStack()
        for module in (xbot_xapi, xbot_oauth2, xbot_activity, urllib.request):
            if hasattr(module, "urlopen"):
                stack.enter_context(mock.patch.object(module, "urlopen", fake))
        return stack

    def _oauth1_env(self):
        os.environ.pop("XBOT_USER_ACCESS_TOKEN", None)
        os.environ["XBOT_TOKEN_FILE"] = os.path.join(self.profile, "no-oauth2.json")
        os.environ.update(
            {
                "XBOT_CONSUMER_KEY": "consumer-key-do-not-leak",
                "XBOT_CONSUMER_SECRET": "consumer-secret-do-not-leak",
                "XBOT_ACCESS_TOKEN": "access-token-do-not-leak",
                "XBOT_ACCESS_SECRET": "access-secret-do-not-leak",
            }
        )

    def _oauth2_env(self, profile_home=None):
        for key in (
            "XBOT_CONSUMER_KEY",
            "XBOT_CONSUMER_SECRET",
            "XBOT_ACCESS_TOKEN",
            "XBOT_ACCESS_SECRET",
            "XBOT_USER_ACCESS_TOKEN",
        ):
            os.environ.pop(key, None)
        base = profile_home or self.profile
        token_file = os.path.join(base, "oauth2.json")
        with open(token_file, "w", encoding="utf-8") as fh:
            json.dump(
                {
                    "access_token": "tok-a",
                    "refresh_token": "refresh-1",
                    "expires_at": 4102444800,
                    "scope": "tweet.read tweet.write",
                },
                fh,
            )
        os.environ.update(
            {
                "XBOT_TOKEN_FILE": token_file,
                "XBOT_CLIENT_ID": "client-id-do-not-leak",
                "XBOT_CLIENT_SECRET": "client-secret-do-not-leak",
            }
        )


class EndpointClassificationTest(RateLimitTestBase):
    def test_endpoint_bucket_matrix_and_shared_like_bucket(self):
        matrix = [
            (
                "POST",
                "/tweets",
                "post",
                "post",
                {("user", 900): 100, ("app", 86400): 10000},
            ),
            (
                "POST",
                f"/users/{ACCT}/likes",
                "like",
                "like",
                {("user", 900): 50, ("user", 86400): 1000},
            ),
            (
                "DELETE",
                f"/users/{ACCT}/likes/777",
                "like",
                "like",
                {("user", 900): 50, ("user", 86400): 1000},
            ),
            (
                "GET",
                "/tweets/777",
                "tweet_read",
                "read",
                {("app", 900): 450, ("user", 900): 900},
            ),
            (
                "GET",
                f"/users/{ACCT}/mentions",
                "mention_read",
                "read",
                {("app", 900): 450, ("user", 900): 300},
            ),
            (
                "GET",
                f"/users/{ACCT}/tweets",
                "user_tweets_read",
                "read",
                {("app", 900): 10000, ("user", 900): 900},
            ),
            (
                "GET",
                "/users/me",
                "users_me_read",
                "read",
                {("user", 900): 75},
            ),
            (
                "POST",
                "/activity/subscriptions",
                "activity_subscriptions",
                "read",
                {("app", 900): 500},
            ),
            (
                "DELETE",
                "/activity/subscriptions/123",
                "activity_subscriptions",
                "read",
                {("app", 900): 500},
            ),
            (
                "POST",
                "/webhooks",
                "webhook_management",
                "read",
                {("app", 900): 450},
            ),
            (
                "PUT",
                "/webhooks/55",
                "webhook_management",
                "read",
                {("app", 900): 450},
            ),
            (
                "POST",
                "/webhooks/replay",
                "webhook_replay",
                "read",
                {("app", 900): 100},
            ),
        ]
        for method, path, key, action, expected_buckets in matrix:
            with self.subTest(method=method, path=path):
                spec = self.rl.classify(method, path)
                self.assertEqual(_endpoint_key(spec), key)
                self.assertEqual(str(_get(spec, "action", default="")), action)
                self.assertFalse(_is_exempt(spec))
                buckets = {}
                for bucket in _spec_buckets(spec):
                    scope, window, limit = _bucket_desc(bucket)
                    self.assertNotIn((scope, window), buckets)
                    buckets[(scope, window)] = limit
                self.assertEqual(buckets, expected_buckets)

        # /2 prefixed and static classifier normalize to the same endpoint.
        prefixed = self.rl.classify("GET", "/2/tweets/55")
        self.assertEqual(_endpoint_key(prefixed), "tweet_read")
        self.assertEqual(
            _endpoint_key(self.rl.classify("GET", "/tweets/999")), "tweet_read"
        )

    def test_unknown_endpoint_raises_typed_error_and_exempt_paths_classified(self):
        for method, path in (
            ("GET", "/does-not-exist"),
            ("DELETE", "/tweets"),
            ("GET", f"/users/{ACCT}/likes"),
            ("POST", "/tweets/123"),
        ):
            with self.subTest(method=method, path=path):
                exc = self._assert_rate_limit_error(
                    "unclassified_endpoint", self.rl.classify, method, path
                )
                self.assertEqual(_kind(exc), "unclassified_endpoint")

        spec = self.rl.classify("GET", "/activity/stream")
        self.assertTrue(
            _is_exempt(spec),
            f"GET /activity/stream must be explicitly exempt, got {spec!r}",
        )
        for method, path in (
            ("POST", "/webhooks"),
            ("GET", "/activity/subscriptions"),
            ("DELETE", "/activity/subscriptions/123"),
            ("POST", "/webhooks/replay"),
        ):
            with self.subTest(method=method, path=path):
                spec = self.rl.classify(method, path)
                self.assertFalse(
                    _is_exempt(spec),
                    f"{method} {path} must not be exempt, got {spec!r}",
                )
        self._assert_rate_limit_error(
            "unclassified_endpoint", self.rl.classify, "POST", "/oauth2/token"
        )

    def test_safety_margin_lowers_capacity_never_raises_above_documented(self):
        for margin, expected_user, expected_app in (
            ("2.0", 900.0, 450.0),
            ("0.5", 450.0, 225.0),
            ("0.01", 90.0, 45.0),
        ):
            with self.subTest(margin=margin):
                profile = self._new_profile()
                os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = margin
                self.rl.reserve(profile, ACCT, APP, "tweet_read", now=self.clock)
                rows = self._rows_for_endpoint("tweet_read", profile_home=profile)
                by_scope = {str(r["scope"]): r for r in rows}
                self.assertAlmostEqual(
                    float(by_scope["user"]["capacity"]), expected_user, places=3
                )
                self.assertAlmostEqual(
                    float(by_scope["app"]["capacity"]), expected_app, places=3
                )
                self.assertLessEqual(
                    float(by_scope["user"]["tokens"]),
                    float(by_scope["user"]["capacity"]),
                )
        # Classification stays at documented ceilings regardless of margin.
        os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = "2.0"
        spec = self.rl.classify("POST", "/tweets")
        got = {(_bucket_desc(b)[0], _bucket_desc(b)[1]): _bucket_desc(b)[2] for b in _spec_buckets(spec)}
        self.assertEqual(got[("user", 900)], 100)
        self.assertEqual(got[("app", 86400)], 10000)


class ReservationBudgetTest(RateLimitTestBase):
    def test_thread_reservations_at_post_boundary_never_overshoot(self):
        os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = "0.1"
        results = []
        lock = threading.Lock()
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="worker", now=self.clock
        ) as lease:
            owner = _lease_owner(lease)
            token = _lease_token(lease)

            def reserve_one():
                try:
                    self.rl.reserve(
                        self.profile,
                        ACCT,
                        APP,
                        "post",
                        owner=owner,
                        fencing_token=token,
                        now=self.clock,
                    )
                    outcome = "ok"
                except Exception as exc:  # noqa: BLE001
                    outcome = "err:" + _kind(exc)
                with lock:
                    results.append(outcome)

            threads = [threading.Thread(target=reserve_one) for _ in range(16)]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(30)
                self.assertFalse(thread.is_alive(), "reservation thread hung")

        self.assertEqual(results.count("ok"), 10, results)
        self.assertEqual(results.count("err:rate_limited"), 6, results)
        rows = self._rows_for_endpoint("post")
        by_window = {int(r["window_seconds"]): r for r in rows}
        self.assertAlmostEqual(float(by_window[900]["tokens"]), 0.0, places=6)
        self.assertAlmostEqual(float(by_window[900]["capacity"]), 10.0, places=3)
        self.assertAlmostEqual(float(by_window[86400]["tokens"]), 990.0, places=3)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 10)

    def test_process_reservations_at_read_boundary_never_overshoot(self):
        os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = "0.1"
        # tweet_read: app 450*0.1=45 is the tight bucket; user 900*0.1=90.
        ctx = multiprocessing.get_context("fork")
        barrier = ctx.Barrier(4)
        out = ctx.Queue()
        procs = []
        for _ in range(4):
            proc = ctx.Process(
                target=_mp_read_worker,
                args=(self.profile, ACCT, APP, "tweet_read", barrier, 15, out, T0),
            )
            proc.start()
            procs.append(proc)
        results = []
        for _ in range(4):
            try:
                results.append(out.get(timeout=60))
            except Exception as exc:  # pragma: no cover
                self.fail(f"process worker produced no result: {exc!r}")
        for proc in procs:
            proc.join(60)
            self.assertFalse(proc.is_alive(), "reservation process hung")
            self.assertEqual(proc.exitcode, 0)
        self.assertTrue(all(len(item) == 3 for item in results), results)
        for ok, denied, errors in results:
            self.assertEqual(errors, [], f"unexpected worker errors: {errors}")
        self.assertEqual(sum(item[0] for item in results), 45, results)
        self.assertEqual(sum(item[1] for item in results), 15, results)
        rows = self._rows_for_endpoint("tweet_read")
        by_scope = {str(r["scope"]): r for r in rows}
        self.assertAlmostEqual(float(by_scope["app"]["tokens"]), 0.0, places=6)
        self.assertAlmostEqual(float(by_scope["user"]["tokens"]), 45.0, places=3)
        self.assertGreaterEqual(float(by_scope["app"]["tokens"]), 0.0)
        self.assertEqual(len(self._rows("x_rate_reservations")), 45)

    def test_window_15m_and_24h_reset(self):
        os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = "0.1"
        # mention_read user ceils at 30 per 15m at 0.1 margin.
        for _ in range(30):
            self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        self._assert_rate_limit_error(
            "rate_limited",
            self.rl.reserve,
            self.profile,
            ACCT,
            APP,
            "mention_read",
            now=self.clock,
        )
        self.clock.set(T0 + 900)
        self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        # The 24h like bucket: 1000*0.1=100 shared per user over 24h.
        like_start = self.clock()
        windows = 0
        drained = False
        for i in range(40):
            self.clock.set(like_start + i * 900)
            got = 0
            for _ in range(5):
                try:
                    with self.rl.writer_lease(
                        self.profile, ACCT, "like", owner="liker", now=self.clock
                    ) as lease:
                        self._reserve_write("like", lease)
                    got += 1
                except Exception as exc:  # noqa: BLE001
                    self.assertIn(_kind(exc), ("rate_limited", "quota_paused"))
                    break
            windows += 1
            if got < 5:
                drained = True
                break
            self.assertEqual(got, 5)
        self.assertTrue(drained, "24h like bucket was never drained")
        self.assertGreaterEqual(windows, 10)
        self.assertLessEqual(windows, 35)
        # Past the 24-hour window both buckets reset and full capacity returns.
        self.clock.set(like_start + 86400 + 900)
        for _ in range(5):
            with self.rl.writer_lease(
                self.profile, ACCT, "like", owner="liker", now=self.clock
            ) as lease:
                self._reserve_write("like", lease)
        with self.rl.writer_lease(
            self.profile, ACCT, "like", owner="liker", now=self.clock
        ) as lease:
            self._assert_rate_limit_error(
                "rate_limited", self._reserve_write, "like", lease
            )

    def test_read_and_write_budgets_separate_and_dimensions_decrement(self):
        os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = "0.1"
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="poster", now=self.clock
        ) as lease:
            for _ in range(10):
                self._reserve_write("post", lease)
            self._assert_rate_limit_error(
                "rate_limited", self._reserve_write, "post", lease
            )
        post_rows = {
            (str(r["scope"]), int(r["window_seconds"])): r
            for r in self._rows_for_endpoint("post")
        }
        self.assertAlmostEqual(
            float(post_rows[("user", 900)]["tokens"]), 0.0, places=6
        )
        self.assertAlmostEqual(
            float(post_rows[("app", 86400)]["tokens"]), 990.0, places=3
        )
        # Denied 11th post did not partially decrement the app bucket.
        self.assertEqual(int(post_rows[("user", 900)]["capacity"]), 10)
        self.assertEqual(int(post_rows[("app", 86400)]["capacity"]), 1000)

        # Like uses its own 15m+24h user buckets and is unaffected by posts.
        with self.rl.writer_lease(
            self.profile, ACCT, "like", owner="liker", now=self.clock
        ) as lease:
            self._reserve_write("like", lease)
        like_rows = {
            int(r["window_seconds"]): r for r in self._rows_for_endpoint("like")
        }
        self.assertAlmostEqual(float(like_rows[900]["tokens"]), 4.0, places=3)
        self.assertAlmostEqual(float(like_rows[86400]["tokens"]), 99.0, places=3)

        # Reads use separate buckets and decrement both app and user dimensions.
        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        read_rows = {
            str(r["scope"]): r for r in self._rows_for_endpoint("tweet_read")
        }
        self.assertAlmostEqual(float(read_rows["app"]["tokens"]), 44.0, places=3)
        self.assertAlmostEqual(float(read_rows["user"]["tokens"]), 89.0, places=3)
        mention_rows = {
            str(r["scope"]): r for r in self._rows_for_endpoint("mention_read")
        }
        self.assertAlmostEqual(float(mention_rows["app"]["tokens"]), 44.0, places=3)
        self.assertAlmostEqual(float(mention_rows["user"]["tokens"]), 29.0, places=3)

        # Exhaust mention_read user budget; tweet_read remains independent.
        for _ in range(29):
            self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        self._assert_rate_limit_error(
            "rate_limited",
            self.rl.reserve,
            self.profile,
            ACCT,
            APP,
            "mention_read",
            now=self.clock,
        )
        mention_after = {
            str(r["scope"]): r for r in self._rows_for_endpoint("mention_read")
        }
        self.assertAlmostEqual(
            float(mention_after["app"]["tokens"]), 15.0, places=3
        )
        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        tweet_after = {
            str(r["scope"]): r for r in self._rows_for_endpoint("tweet_read")
        }
        self.assertAlmostEqual(float(tweet_after["app"]["tokens"]), 43.0, places=3)
        self.assertAlmostEqual(float(tweet_after["user"]["tokens"]), 88.0, places=3)

    def test_observe_500_consumes_reservation_without_refund(self):
        result = self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        rid = _res_id(result)
        rows = {str(r["scope"]): r for r in self._rows_for_endpoint("tweet_read")}
        self.assertAlmostEqual(float(rows["app"]["tokens"]), 449.0, places=3)
        self.assertAlmostEqual(float(rows["user"]["tokens"]), 899.0, places=3)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 1)
        self.assertEqual(reservations[0]["status"], "reserved")
        self.assertEqual(str(reservations[0]["reservation_id"]), rid)

        self._observe(rid, 500)
        rows_after = {str(r["scope"]): r for r in self._rows_for_endpoint("tweet_read")}
        self.assertAlmostEqual(float(rows_after["app"]["tokens"]), 449.0, places=3)
        self.assertAlmostEqual(float(rows_after["user"]["tokens"]), 899.0, places=3)
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(reservations[0]["status"] != "reserved", True)
        self.assertEqual(int(reservations[0]["observed_status"]), 500)

        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        rows_next = {str(r["scope"]): r for r in self._rows_for_endpoint("tweet_read")}
        self.assertAlmostEqual(float(rows_next["app"]["tokens"]), 448.0, places=3)
        self.assertAlmostEqual(float(rows_next["user"]["tokens"]), 898.0, places=3)


class ResponseHandlingTest(RateLimitTestBase):
    def _prepare_unaffected(self):
        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        with self.rl.writer_lease(
            self.profile, ACCT, "like", owner="liker", now=self.clock
        ) as lease:
            self._reserve_write("like", lease)

    def _post_429(self, rid, headers, body, lease):
        return self._observe(
            rid,
            429,
            headers=headers,
            body=json.dumps(body),
            owner=_lease_owner(lease),
            fencing_token=_lease_token(lease),
        )

    def test_429_retry_after_delta_pauses_matching_scope_window_only(self):
        self._prepare_unaffected()
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="poster", now=self.clock
        ) as lease:
            result = self._reserve_write("post", lease)
            rid = _res_id(result)
            body = {
                "title": "Too Many Requests",
                "limit_scope": "user",
                "limit_window": 900,
                "limit": 100,
                "remaining": 0,
                "reset": T0 + 900,
                "retry_after": 30,
            }
            outcome = self._post_429(rid, {"retry-after": "120"}, body, lease)
            self.assertEqual(_kind(outcome), "rate_limited")
            post_rows = {
                (str(r["scope"]), int(r["window_seconds"])): r
                for r in self._rows_for_endpoint("post")
            }
            user_row = post_rows[("user", 900)]
            app_row = post_rows[("app", 86400)]
            self.assertGreaterEqual(
                int(user_row["blocked_until"]), T0 + 120
            )
            self.assertEqual(int(app_row["blocked_until"]), 0)

            # Paused bucket denies immediately and at T0+30 despite token state.
            self._assert_rate_limit_error(
                ("quota_paused", "rate_limited"), self._reserve_write, "post", lease
            )
            self.clock.set(T0 + 30)
            self._assert_rate_limit_error(
                ("quota_paused", "rate_limited"), self._reserve_write, "post", lease
            )

        # Like and read buckets were unaffected by the post 429 pause.
        for row in self._rows_for_endpoint("like"):
            self.assertEqual(int(row["blocked_until"]), 0)
        for row in self._rows_for_endpoint("tweet_read"):
            self.assertEqual(int(row["blocked_until"]), 0)
        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        with self.rl.writer_lease(
            self.profile, ACCT, "like", owner="liker2", now=self.clock
        ) as lease:
            self._reserve_write("like", lease)

        # Resume only after the 15m window reset.
        self.clock.set(T0 + 901)
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="poster2", now=self.clock
        ) as lease:
            self._reserve_write("post", lease)

    def test_429_http_date_retry_after_parsed(self):
        result = self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        rid = _res_id(result)
        retry_at = T0 + 300
        header_value = email.utils.formatdate(retry_at, usegmt=True)
        outcome = self._observe(
            rid,
            429,
            headers={"Retry-After": header_value},
            body=json.dumps({"title": "Too Many Requests"}),
        )
        self.assertEqual(_kind(outcome), "rate_limited")
        rows = self._rows_for_endpoint("tweet_read")
        self.assertEqual(len(rows), 2)
        for row in rows:
            blocked = int(row["blocked_until"])
            self.assertGreaterEqual(blocked, retry_at - 1)
            self.assertLessEqual(blocked, retry_at + 1)
        self.clock.set(T0 + 901)
        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)

    def test_429_missing_scope_window_pauses_all_endpoint_buckets_and_resumes(self):
        self._prepare_unaffected()
        # Missing scope/window on post must conservatively pause user + app only.
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="poster", now=self.clock
        ) as lease:
            result = self._reserve_write("post", lease)
            rid = _res_id(result)
            outcome = self._post_429(
                rid, {"retry-after": "60"}, {"title": "Too Many Requests"}, lease
            )
            self.assertEqual(_kind(outcome), "rate_limited")
        post_rows = self._rows_for_endpoint("post")
        self.assertEqual(len(post_rows), 2)
        max_blocked = max(int(r["blocked_until"]) for r in post_rows)
        for row in post_rows:
            self.assertGreaterEqual(int(row["blocked_until"]), T0 + 60)
        for endpoint in ("like", "tweet_read"):
            for row in self._rows_for_endpoint(endpoint):
                self.assertEqual(int(row["blocked_until"]), 0)

        # At pause/window end the buckets can reserve again.
        self.clock.set(max(max_blocked + 1, T0 + 86401))
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="poster2", now=self.clock
        ) as lease:
            self._reserve_write("post", lease)

    def test_429_body_scope_window_matches_app_bucket_and_reset(self):
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="poster", now=self.clock
        ) as lease:
            result = self._reserve_write("post", lease)
            rid = _res_id(result)
            body = {
                "title": "Too Many Requests",
                "limit_scope": "app",
                "limit_window": 86400,
                "limit": 10000,
                "remaining": 0,
                "reset": T0 + 86400,
                "retry_after": 240,
            }
            outcome = self._post_429(rid, {}, body, lease)
            self.assertEqual(_kind(outcome), "rate_limited")
            post_rows = {
                (str(r["scope"]), int(r["window_seconds"])): r
                for r in self._rows_for_endpoint("post")
            }
            app_row = post_rows[("app", 86400)]
            user_row = post_rows[("user", 900)]
            self.assertGreaterEqual(int(app_row["blocked_until"]), T0 + 240)
            self.assertEqual(int(user_row["blocked_until"]), 0)

        self.clock.set(T0 + 86401)
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="poster2", now=self.clock
        ) as lease:
            self._reserve_write("post", lease)

    def test_429_backoff_bounded_clamped_and_counters(self):
        r1 = self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        out1 = self._observe(
            _res_id(r1),
            429,
            headers={"retry-after": "999999"},
            body=json.dumps({"title": "Too Many Requests"}),
        )
        self.assertEqual(_kind(out1), "rate_limited")
        rows = self._rows_for_endpoint("tweet_read")
        self.assertEqual(len(rows), 2)
        blocked1 = max(int(r["blocked_until"]) for r in rows)
        self.assertGreater(blocked1, T0)
        self.assertLessEqual(blocked1, T0 + 86400)
        for row in rows:
            self.assertEqual(int(row["total_429"]), 1)
            self.assertEqual(int(row["consecutive_429"]), 1)
        total_backoff_1 = sum(float(r["total_backoff_seconds"]) for r in rows)
        self.assertGreater(total_backoff_1, 0)

        self.clock.set(blocked1 + 1)
        r2 = self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        out2 = self._observe(
            _res_id(r2),
            429,
            headers={"retry-after": "1"},
            body=json.dumps({"title": "Too Many Requests"}),
        )
        self.assertEqual(_kind(out2), "rate_limited")
        rows2 = self._rows_for_endpoint("tweet_read")
        blocked2 = max(int(r["blocked_until"]) for r in rows2)
        self.assertGreater(blocked2, self.clock())
        self.assertLessEqual(blocked2, self.clock() + 86400)
        for row in rows2:
            self.assertEqual(int(row["total_429"]), 2)
            self.assertGreaterEqual(int(row["consecutive_429"]), 2)
        total_backoff_2 = sum(float(r["total_backoff_seconds"]) for r in rows2)
        self.assertGreater(total_backoff_2, total_backoff_1)

        # A successful observation resets the consecutive-429 streak.
        self.clock.set(blocked2 + 1)
        r3 = self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        self._observe(_res_id(r3), 200, headers={"x-rate-limit-remaining": "100"})
        rows3 = self._rows_for_endpoint("tweet_read")
        for row in rows3:
            self.assertEqual(int(row["consecutive_429"]), 0)
            self.assertEqual(int(row["total_429"]), 2)

    def test_usage_capped_429_and_402_are_terminal_no_timing_retry(self):
        # 429 RFC7807 usage-capped is terminal, not a timing 429.
        r1 = self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        out1 = self._observe(
            _res_id(r1),
            429,
            headers={"retry-after": "1"},
            body=json.dumps(
                {
                    "type": "https://api.x.com/2/problems/usage-capped",
                    "title": "Usage capped",
                    "detail": "credits",
                    "limit_scope": "user",
                    "limit_window": 900,
                    "remaining": 0,
                    "reset": T0 + 900,
                    "retry_after": 1,
                }
            ),
        )
        self.assertEqual(_kind(out1), "usage_capped")
        self._assert_rate_limit_error(
            "usage_capped",
            self.rl.reserve,
            self.profile,
            ACCT,
            APP,
            "mention_read",
            now=self.clock,
        )
        self.clock.set(T0 + 2)
        self._assert_rate_limit_error(
            "usage_capped",
            self.rl.reserve,
            self.profile,
            ACCT,
            APP,
            "mention_read",
            now=self.clock,
        )

        # HTTP 402 credits is also terminal and ignores Retry-After timing.
        profile2 = self._new_profile()
        r2 = self.rl.reserve(profile2, ACCT, APP, "tweet_read", now=self.clock)
        out2 = self._observe(
            _res_id(r2),
            402,
            headers={"retry-after": "3600"},
            body=json.dumps({"title": "Credits depleted", "detail": "no credits"}),
            profile_home=profile2,
        )
        self.assertEqual(_kind(out2), "usage_capped")
        for delta in (0, 7200):
            if delta:
                self.clock.advance(delta)
            self._assert_rate_limit_error(
                "usage_capped",
                self.rl.reserve,
                profile2,
                ACCT,
                APP,
                "tweet_read",
                now=self.clock,
            )

    def test_observe_200_headers_are_conservative_and_never_raise_cap(self):
        result = self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        rid = _res_id(result)
        outcome = self._observe(
            rid,
            200,
            headers={
                "x-rate-limit-remaining": "0",
                "x-rate-limit-reset": str(T0 + 900),
            },
        )
        self.assertNotEqual(_kind(outcome), "rate_limited")
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(reservations[0]["status"], "finished")
        self.assertEqual(int(reservations[0]["observed_status"]), 200)
        self.assertIsNotNone(reservations[0]["finished_at"])
        rows = self._rows_for_endpoint("mention_read")
        user_row = next(r for r in rows if r["scope"] == "user")
        self.assertLess(float(user_row["tokens"]), 1.0)
        self.assertEqual(int(user_row["last_status"]), 200)
        self.assertEqual(str(user_row["last_endpoint"]), "mention_read")
        self._assert_rate_limit_error(
            "rate_limited",
            self.rl.reserve,
            self.profile,
            ACCT,
            APP,
            "mention_read",
            now=self.clock,
        )
        self.clock.set(T0 + 901)
        self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)

        # A larger header remaining must not raise documented capacity.
        profile2 = self._new_profile()
        r2 = self.rl.reserve(profile2, ACCT, APP, "tweet_read", now=self.clock)
        self._observe(
            _res_id(r2),
            200,
            headers={
                "x-rate-limit-remaining": "99999",
                "x-app-limit-remaining": "99999",
            },
            profile_home=profile2,
        )
        rows2 = self._rows_for_endpoint("tweet_read", profile_home=profile2)
        by_scope = {str(r["scope"]): r for r in rows2}
        self.assertEqual(int(by_scope["user"]["capacity"]), 900)
        self.assertEqual(int(by_scope["app"]["capacity"]), 450)
        self.assertLessEqual(float(by_scope["user"]["tokens"]), 900.0)
        self.assertLessEqual(float(by_scope["app"]["tokens"]), 450.0)


class WriterLeaseTest(RateLimitTestBase):
    def test_writer_lease_single_winner_action_account_isolation_and_name(self):
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="worker-a", now=self.clock
        ) as lease_a:
            self.assertEqual(_lease_owner(lease_a), "worker-a")
            leases = self._rows("leases")
            matching = [
                r for r in leases if r["lease_name"] == f"x_writer:{ACCT}:post"
            ]
            self.assertEqual(len(matching), 1)
            self.assertEqual(_lease_token(lease_a), int(matching[0]["fencing_token"]))
            lease_metrics = json.dumps(
                self.rl.metrics_snapshot(self.profile, now=self.clock), default=str
            )
            self.assertIn("worker-a", lease_metrics)
            self.assertIn(str(_lease_token(lease_a)), lease_metrics)

            busy = self.rl.writer_lease(
                self.profile, ACCT, "post", owner="worker-b", now=self.clock
            )
            self._enter_error("writer_lease_busy", busy)

            # Like uses a distinct lease; another account also has its own.
            with self.rl.writer_lease(
                self.profile, ACCT, "like", owner="worker-b", now=self.clock
            ) as like_lease:
                self.assertEqual(_lease_owner(like_lease), "worker-b")
                names = {r["lease_name"] for r in self._rows("leases")}
                self.assertIn(f"x_writer:{ACCT}:like", names)
                with self.rl.writer_lease(
                    self.profile, "99", "post", owner="worker-c", now=self.clock
                ) as other_account:
                    self.assertNotEqual(
                        _lease_token(other_account), _lease_token(lease_a)
                    )

        closed = self.rl.writer_lease(
            self.profile, ACCT, "post", owner="worker-b", now=self.clock
        )
        reopened = closed.__enter__()
        try:
            self.assertGreater(_lease_token(reopened), _lease_token(lease_a))
        finally:
            closed.__exit__(None, None, None)

    def test_writer_lease_failover_fence_and_stale_owner_zero_http_no_decrement(self):
        cm_a = self.rl.writer_lease(
            self.profile, ACCT, "post", owner="worker-a", now=self.clock
        )
        lease_a = cm_a.__enter__()
        try:
            token_a = _lease_token(lease_a)
            reservation = self._reserve_write("post", lease_a)
            rid = _res_id(reservation)
            rows = self._rows_for_endpoint("post")
            user_row = next(r for r in rows if r["scope"] == "user")
            token_before = float(user_row["tokens"])

            # Advance past TTL; B takes over with a strictly higher fence.
            self.clock.set(_lease_expires(lease_a) + 1)
            cm_b = self.rl.writer_lease(
                self.profile, ACCT, "post", owner="worker-b", now=self.clock
            )
            lease_b = cm_b.__enter__()
            try:
                token_b = _lease_token(lease_b)
                self.assertGreater(token_b, token_a)
                self.assertEqual(token_b, token_a + 1)

                self._assert_rate_limit_error(
                    "writer_lease_lost",
                    self._reserve_write,
                    "post",
                    lease_a,
                )
                rows_stale = self._rows_for_endpoint("post")
                user_stale = next(
                    r for r in rows_stale if r["scope"] == "user"
                )
                self.assertEqual(
                    float(user_stale["tokens"]), token_before, "stale reserve decremented"
                )

                # Stale owner cannot observe/overwrite newer state with a 429.
                stale_outcome = self._observe(
                    rid,
                    429,
                    headers={"retry-after": "999"},
                    body=json.dumps(
                        {
                            "limit_scope": "user",
                            "limit_window": 900,
                            "remaining": 0,
                            "reset": T0 + 999999,
                            "retry_after": 999,
                        }
                    ),
                    owner=_lease_owner(lease_a),
                    fencing_token=token_a,
                )
                self.assertEqual(_kind(stale_outcome), "writer_lease_lost")
                rows_after_stale = self._rows_for_endpoint("post")
                for row in rows_after_stale:
                    self.assertEqual(int(row["blocked_until"]), 0)
                    self.assertEqual(int(row["total_429"]), 0)

                # The current lease holder can still reserve.
                self._reserve_write("post", lease_b)
                rows_b = self._rows_for_endpoint("post")
                user_b = next(r for r in rows_b if r["scope"] == "user")
                self.assertEqual(float(user_b["tokens"]), token_before - 1.0)
            finally:
                cm_b.__exit__(None, None, None)
        finally:
            try:
                cm_a.__exit__(None, None, None)
            except Exception:
                pass

    def test_writer_lease_concurrent_acquisition_race_has_one_winner(self):
        count = 8
        barrier = threading.Barrier(count)
        release = threading.Event()
        cond = threading.Condition()
        outcomes = []

        def worker(index):
            barrier.wait(10)
            cm = self.rl.writer_lease(
                self.profile, ACCT, "post", owner=f"racer-{index}", now=self.clock
            )
            try:
                handle = cm.__enter__()
            except self.rl.RateLimitError as exc:
                with cond:
                    outcomes.append(("busy", exc.kind))
                    cond.notify_all()
                return
            with cond:
                outcomes.append(("won", handle.owner, _lease_token(handle)))
                cond.notify_all()
            release.wait(10)
            cm.__exit__(None, None, None)

        threads = [
            threading.Thread(target=worker, args=(i,)) for i in range(count)
        ]
        for thread in threads:
            thread.start()
        with cond:
            ready = cond.wait_for(lambda: len(outcomes) == count, timeout=10)
        lease_row = None
        if ready:
            lease_row = next(
                (
                    r
                    for r in self._rows("leases")
                    if r["lease_name"] == f"x_writer:{ACCT}:post"
                ),
                None,
            )
        release.set()
        for thread in threads:
            thread.join(15)
        self.assertTrue(ready, outcomes)
        winners = [item for item in outcomes if item[0] == "won"]
        busy = [item for item in outcomes if item[0] == "busy"]
        self.assertEqual(len(winners), 1, outcomes)
        self.assertEqual(len(busy), count - 1, outcomes)
        self.assertTrue(all(item[1] == "writer_lease_busy" for item in busy))
        self.assertIsNotNone(lease_row)
        self.assertEqual(str(lease_row["owner"]), winners[0][1])
        self.assertEqual(int(lease_row["fencing_token"]), winners[0][2])

    def test_writer_lease_ttl_bounds(self):
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="ttl-default", now=self.clock
        ) as lease:
            self.assertEqual(_lease_expires(lease), T0 + 60)
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="ttl-max", ttl=9999, now=self.clock
        ) as lease:
            self.assertLessEqual(_lease_expires(lease), T0 + 300)
            self.assertGreater(_lease_expires(lease), T0)
        with self.rl.writer_lease(
            self.profile, ACCT, "post", owner="ttl-min", ttl=1, now=self.clock
        ) as lease:
            self.assertGreaterEqual(_lease_expires(lease) - T0, 40)
            self.assertLessEqual(_lease_expires(lease) - T0, 300)

    def test_write_reservation_requires_valid_lease_and_read_does_not(self):
        for endpoint in ("post", "like"):
            with self.subTest(endpoint=endpoint):
                self._assert_rate_limit_error(
                    ("writer_lease_lost", "writer_lease_busy"),
                    self.rl.reserve,
                    self.profile,
                    ACCT,
                    APP,
                    endpoint,
                    now=self.clock,
                )
        self.assertEqual(len(self._rows("x_rate_reservations")), 0)
        for row in self._rows("x_rate_buckets"):
            self.assertAlmostEqual(
                float(row["tokens"]), float(row["capacity"]), places=3
            )
        result = self.rl.reserve(
            self.profile, ACCT, APP, "tweet_read", now=self.clock
        )
        self.assertTrue(_res_id(result))


class StoreProfileObservabilityTest(RateLimitTestBase):
    def test_store_fail_closed_before_http_and_no_json_fallback(self):
        broken = self._new_profile()
        state_dir = os.path.join(broken, "xbot")
        os.makedirs(state_dir, exist_ok=True)
        with open(os.path.join(state_dir, "xbot.sqlite3"), "wb") as fh:
            fh.write(b"this is not a sqlite database file")
        self._oauth1_env()
        fake = FakeTransport()
        with self._patch_transport(fake):
            self._assert_rate_limit_error(
                "store_unavailable",
                self.rl.reserve,
                broken,
                ACCT,
                APP,
                "tweet_read",
                now=self.clock,
            )
            self._assert_rate_limit_error(
                "store_unavailable",
                self.rl.peek,
                broken,
                ACCT,
                APP,
                "tweet_read",
                now=self.clock,
            )
            cm = self.rl.writer_lease(
                broken, ACCT, "post", owner="w", now=self.clock
            )
            self._enter_error("store_unavailable", cm)
            os.environ["HERMES_HOME"] = broken
            self._assert_rate_limit_error(
                "store_unavailable", xbot_xapi.post_tweet, "must not send"
            )
        self.assertEqual(fake.calls, [])
        self.assertFalse(os.path.exists(os.path.join(state_dir, "state.json")))

    def test_profile_isolation_and_redaction(self):
        profile2 = self._new_profile()
        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        self.assertEqual(
            len(self._rows_for_endpoint("tweet_read", profile_home=profile2)), 0
        )
        rows1 = self._rows("x_rate_buckets", profile_home=self.profile)
        rows2 = self._rows("x_rate_buckets", profile_home=profile2)
        self.assertEqual(len(rows1), 2)
        self.assertEqual(rows2, [])
        # Profile 2 has its own full budget.
        self.rl.reserve(profile2, ACCT, APP, "tweet_read", now=self.clock)
        p1 = {str(r["scope"]): r for r in self._rows_for_endpoint("tweet_read")}
        p2 = {
            str(r["scope"]): r
            for r in self._rows_for_endpoint("tweet_read", profile_home=profile2)
        }
        self.assertAlmostEqual(float(p1["user"]["tokens"]), 899.0, places=3)
        self.assertAlmostEqual(float(p2["user"]["tokens"]), 899.0, places=3)

        secret_token = "supersecret-user-token-abc123"
        secret_detail = "SECRET-TWEET-TEXT https://private.example/p?token=leak99"
        os.environ["XBOT_USER_ACCESS_TOKEN"] = secret_token
        result = self.rl.reserve(
            self.profile, ACCT, "app-secret-xyz", "tweet_read", now=self.clock
        )
        rid = _res_id(result)
        outcome = self._observe(
            rid,
            429,
            headers={"retry-after": "120"},
            body=json.dumps(
                {
                    "title": "Too Many Requests",
                    "detail": secret_detail,
                    "limit_scope": "user",
                    "limit_window": 900,
                    "remaining": 0,
                    "reset": T0 + 900,
                    "retry_after": 120,
                }
            ),
        )
        self.assertEqual(_kind(outcome), "rate_limited")
        metrics = self.rl.metrics_snapshot(self.profile, now=self.clock)
        metrics_text = json.dumps(metrics, default=str, sort_keys=True)
        for needle in (secret_token, secret_detail, "leak99"):
            self.assertNotIn(needle, metrics_text)
            self.assertNotIn(needle, str(outcome))
            self.assertFalse(
                self._dir_contains(self.profile, needle),
                f"secret leaked to profile files: {needle}",
            )

    def test_peek_hydration_cost_error_kinds_and_metrics_schema(self):
        self.assertTrue(
            EXPECTED_ERROR_KINDS.issubset(set(getattr(self.rl, "ERROR_KINDS", ()))),
            getattr(self.rl, "ERROR_KINDS", None),
        )
        self.assertTrue(issubclass(self.rl.RateLimitError, Exception))
        # hydration_cost models missing parent/quote/root get_tweet calls only.
        self.assertEqual(_hydration_int(self.rl.hydration_cost(0, False, False)), 0)
        self.assertEqual(_hydration_int(self.rl.hydration_cost(2, False, False)), 2)
        self.assertEqual(_hydration_int(self.rl.hydration_cost(2, True, False)), 3)
        self.assertEqual(_hydration_int(self.rl.hydration_cost(2, True, True)), 4)
        self.assertEqual(_hydration_int(self.rl.hydration_cost(-3, False, True)), 1)

        # peek is non-consuming.
        self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        reservations_before = len(self._rows("x_rate_reservations"))
        row = next(
            r
            for r in self._rows_for_endpoint("mention_read")
            if r["scope"] == "user"
        )
        tokens_before = float(row["tokens"])
        for _ in range(3):
            self.assertTrue(
                _peek_allowed(
                    self.rl.peek(
                        self.profile, ACCT, APP, "mention_read", now=self.clock
                    )
                )
            )
        row_after = next(
            r
            for r in self._rows_for_endpoint("mention_read")
            if r["scope"] == "user"
        )
        self.assertEqual(float(row_after["tokens"]), tokens_before)
        self.assertEqual(
            len(self._rows("x_rate_reservations")), reservations_before
        )
        # Exhaust user budget; peek reports not allowed without consuming.
        for _ in range(299):
            self.rl.reserve(self.profile, ACCT, APP, "mention_read", now=self.clock)
        self.assertFalse(
            _peek_allowed(
                self.rl.peek(
                    self.profile, ACCT, APP, "mention_read", now=self.clock
                )
            )
        )
        row_paused = next(
            r
            for r in self._rows_for_endpoint("mention_read")
            if r["scope"] == "user"
        )
        self.assertAlmostEqual(float(row_paused["tokens"]), 0.0, places=6)

        # Metrics snapshot includes buckets/counters/queue/provider/lease surfaces.
        metrics = self.rl.metrics_snapshot(self.profile, now=self.clock)
        self.assertIsInstance(metrics, dict)
        dumped = json.dumps(metrics, default=str, sort_keys=True)
        self.assertIn("queue", dumped.lower())
        self.assertIn("provider", dumped.lower())
        # Bucket values are surfaced (scope/capacity/blocked state).
        flat = json.dumps(metrics, default=str)
        self.assertIn("capacity", flat)
        self.assertTrue(
            "blocked_until" in flat or "blocked" in flat,
            f"metrics must expose blocked bucket state: {flat[:500]}",
        )
        self.assertIn("scope", flat)
        # Snapshot itself must not consume tokens.
        self.assertFalse(
            _peek_allowed(
                self.rl.peek(
                    self.profile, ACCT, APP, "mention_read", now=self.clock
                )
            )
        )

    def test_schema_tables_reservation_fields_and_bounded_audit(self):
        self.rl.reserve(self.profile, ACCT, APP, "tweet_read", now=self.clock)
        tables = {
            r["name"]
            for r in self._query(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        self.assertTrue(
            {"x_rate_buckets", "x_rate_reservations", "x_rate_audit"}.issubset(tables)
        )
        bucket_cols = {
            r["name"] for r in self._query("PRAGMA table_info(x_rate_buckets)")
        }
        for col in (
            "profile_id",
            "app_id",
            "scope",
            "subject_id",
            "bucket_key",
            "window_seconds",
            "capacity",
            "tokens",
            "updated_at",
            "reset_at",
            "blocked_until",
            "consecutive_429",
            "total_429",
            "total_backoff_seconds",
            "last_status",
            "last_endpoint",
        ):
            self.assertIn(col, bucket_cols)
        res_cols = {
            r["name"] for r in self._query("PRAGMA table_info(x_rate_reservations)")
        }
        for col in (
            "profile_id",
            "reservation_id",
            "account_id",
            "app_id",
            "action",
            "endpoint_key",
            "status",
            "fencing_token",
            "created_at",
            "expires_at",
            "finished_at",
            "observed_status",
        ):
            self.assertIn(col, res_cols)
        state_files = os.listdir(os.path.join(self.profile, "xbot"))
        self.assertIn("xbot.sqlite3", state_files)
        self.assertNotIn("state.json", state_files)
        db_files = sorted(
            name
            for name in state_files
            if name.endswith(".sqlite3") or name.endswith(".db")
        )
        self.assertEqual(db_files, ["xbot.sqlite3"])


class XApiIntegrationTest(RateLimitTestBase):
    def _tweet_calls(self, fake):
        return [
            c
            for c in fake.calls
            if "/tweets" in c["url"] and "/users/" not in c["url"]
        ]

    def test_post_auto_lease_single_writer_zero_http_for_non_holder(self):
        self._oauth1_env()
        entered = threading.Event()
        release = threading.Event()
        state = {"calls": 0}

        def handler(info, transport):
            state["calls"] += 1
            if state["calls"] == 1:
                entered.set()
                release.wait(10)
            return FakeResponse(200, {"data": {"id": "1", "text": "ok"}})

        fake = FakeTransport(handler=handler)
        result = {}

        def worker():
            try:
                result["ok"] = xbot_xapi.post_tweet("hello")
            except BaseException as exc:  # noqa: BLE001
                result["err"] = exc

        with self._patch_transport(fake):
            thread = threading.Thread(target=worker)
            thread.start()
            self.assertTrue(entered.wait(10), "first post never reached HTTP")
            watchdog = threading.Timer(5.0, release.set)
            watchdog.daemon = True
            watchdog.start()
            try:
                rows = {
                    str(r["scope"]): r
                    for r in self._rows_for_endpoint("post")
                }
                self.assertAlmostEqual(
                    float(rows["user"]["tokens"]), 99.0, places=3
                )
                exc = self._assert_rate_limit_error(
                    "writer_lease_busy", xbot_xapi.post_tweet, "second"
                )
                self.assertEqual(_kind(exc), "writer_lease_busy")
                self.assertEqual(len(self._tweet_calls(fake)), 1)
                rows2 = {
                    str(r["scope"]): r
                    for r in self._rows_for_endpoint("post")
                }
                self.assertAlmostEqual(
                    float(rows2["user"]["tokens"]), 99.0, places=3
                )
            finally:
                watchdog.cancel()
                release.set()
                thread.join(15)
            self.assertFalse(thread.is_alive())
            self.assertIn("ok", result, f"first post failed: {result!r}")
            self.assertEqual(len(self._tweet_calls(fake)), 1)
            xbot_xapi.post_tweet("third")
            self.assertEqual(len(self._tweet_calls(fake)), 2)
        rows3 = {str(r["scope"]): r for r in self._rows_for_endpoint("post")}
        self.assertAlmostEqual(float(rows3["user"]["tokens"]), 98.0, places=3)

    def test_post_blocked_while_external_lease_held_zero_http_no_tokens(self):
        self._oauth1_env()
        fake = FakeTransport()
        with self._patch_transport(fake):
            with self.rl.writer_lease(
                self.profile, ACCT, "post", owner="holder"
            ):
                exc = self._assert_rate_limit_error(
                    "writer_lease_busy", xbot_xapi.post_tweet, "blocked"
                )
                self.assertEqual(_kind(exc), "writer_lease_busy")
        self.assertEqual(fake.calls, [])
        self.assertEqual(self._rows("x_rate_reservations"), [])
        for row in self._rows("x_rate_buckets"):
            self.assertAlmostEqual(
                float(row["tokens"]), float(row["capacity"]), places=3
            )

    def test_like_and_unlike_share_writer_lease_and_like_bucket(self):
        self._oauth1_env()
        fake = FakeTransport(default=FakeResponse(200, {"data": {}}))
        with self._patch_transport(fake):
            with self.rl.writer_lease(self.profile, ACCT, "like", owner="holder"):
                exc = self._assert_rate_limit_error(
                    "writer_lease_busy", xbot_xapi.like_tweet, ACCT, "777"
                )
                self.assertEqual(_kind(exc), "writer_lease_busy")
            self.assertEqual(fake.calls, [])
            xbot_xapi.like_tweet(ACCT, "777")
            xbot_xapi.unlike_tweet(ACCT, "777")
        self.assertEqual(len(fake.calls), 2)
        actions = {r["action"] for r in self._rows("x_rate_reservations")}
        self.assertEqual(actions, {"like"})
        rows = self._rows_for_endpoint("like")
        by_window = {int(r["window_seconds"]): r for r in rows}
        self.assertAlmostEqual(float(by_window[900]["tokens"]), 48.0, places=3)
        self.assertAlmostEqual(float(by_window[86400]["tokens"]), 998.0, places=3)

    def test_oauth2_401_refresh_reserves_both_attempts(self):
        self._oauth2_env()
        tweet_responses = deque(
            [
                FakeResponse(401, {"title": "Unauthorized"}),
                FakeResponse(200, {"data": {"id": "1", "text": "ok"}}),
            ]
        )

        def handler(info, transport):
            if "/oauth2/token" in info["url"]:
                return FakeResponse(
                    200,
                    {
                        "access_token": "tok-b",
                        "refresh_token": "refresh-2",
                        "expires_in": 7200,
                    },
                )
            if info["method"] == "POST" and "/tweets" in info["url"]:
                return tweet_responses.popleft()
            return FakeResponse(200, {"data": {}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            result = xbot_xapi.post_tweet("hello")
        self.assertEqual(result["data"]["id"], "1")
        tweet_calls = self._tweet_calls(fake)
        token_calls = [c for c in fake.calls if "/oauth2/token" in c["url"]]
        self.assertEqual(len(tweet_calls), 2)
        self.assertEqual(len(token_calls), 1)
        self.assertIn("tok-a", tweet_calls[0]["headers"].get("authorization", ""))
        self.assertIn("tok-b", tweet_calls[1]["headers"].get("authorization", ""))
        self.assertTrue(
            token_calls[0]["headers"].get("authorization", "").startswith("Basic ")
        )
        reservations = self._rows("x_rate_reservations")
        self.assertEqual(len(reservations), 2)
        self.assertEqual({r["action"] for r in reservations}, {"post"})
        self.assertEqual(
            {int(r["observed_status"]) for r in reservations if r["observed_status"]},
            {401, 200},
        )
        rows = {str(r["scope"]): r for r in self._rows_for_endpoint("post")}
        self.assertAlmostEqual(float(rows["user"]["tokens"]), 98.0, places=3)
        self.assertAlmostEqual(float(rows["app"]["tokens"]), 9998.0, places=3)

    def test_oauth1_401_single_attempt_and_quota_no_bypass(self):
        self._oauth1_env()
        os.environ["XBOT_X_RATE_LIMIT_SAFETY_MARGIN"] = "0.1"
        fake = FakeTransport(
            default=FakeResponse(401, {"title": "Unauthorized"})
        )
        with self._patch_transport(fake):
            for attempt in range(10):
                with self.assertRaises(Exception):
                    xbot_xapi.post_tweet(f"attempt-{attempt}")
            self.assertEqual(len(self._tweet_calls(fake)), 10)
            reservations = self._rows("x_rate_reservations")
            self.assertEqual(len(reservations), 10)
            self.assertEqual(len(self._tweet_calls(fake)), 10)
            rows = {
                str(r["scope"]): r
                for r in self._rows_for_endpoint("post")
            }
            self.assertAlmostEqual(float(rows["user"]["tokens"]), 0.0, places=6)
            self.assertGreaterEqual(float(rows["user"]["tokens"]), 0.0)
            # Eleventh attempt is blocked before HTTP/lease work.
            exc = self._assert_rate_limit_error(
                "rate_limited", xbot_xapi.post_tweet, "attempt-10"
            )
            self.assertEqual(_kind(exc), "rate_limited")
            self.assertEqual(len(self._tweet_calls(fake)), 10)
            self.assertEqual(len(self._rows("x_rate_reservations")), 10)

    def test_read_hydration_multiplication_and_activity_delegation(self):
        self._oauth1_env()

        def handler(info, transport):
            url = info["url"]
            if "/tweets/" in url:
                return FakeResponse(
                    200,
                    {
                        "data": {
                            "id": "100",
                            "text": "root",
                            "referenced_tweets": [
                                {"type": "replied_to", "id": "2"},
                                {"type": "quoted", "id": "3"},
                            ],
                        },
                        "includes": {
                            "tweets": [
                                {"id": "2", "text": "parent"},
                                {"id": "3", "text": "quote"},
                            ]
                        },
                    },
                )
            if "/mentions" in url:
                return FakeResponse(
                    200,
                    {"data": [{"id": "1", "author_id": ACCT}], "includes": {}},
                )
            if "/users/" in url and "/tweets" in url:
                return FakeResponse(200, {"data": [{"id": "9"}]})
            if "/activity/subscriptions" in url:
                return FakeResponse(200, {"data": []})
            return FakeResponse(200, {"data": {}})

        fake = FakeTransport(handler=handler)
        with self._patch_transport(fake):
            for _ in range(4):
                xbot_xapi.get_tweet("100")
            xbot_xapi.get_mentions(ACCT)
            xbot_xapi.get_user_tweets(ACCT)
            # Activity subscription calls delegate through the choke point using
            # the user-context token; they are explicitly exempt, not unknown.
            os.environ["XBOT_USER_ACCESS_TOKEN"] = "tok-activity"
            subs = xbot_activity.list_subscriptions()
        self.assertEqual(subs, {"data": []})
        tweet_rows = {
            str(r["scope"]): r for r in self._rows_for_endpoint("tweet_read")
        }
        self.assertAlmostEqual(float(tweet_rows["user"]["tokens"]), 896.0, places=3)
        self.assertAlmostEqual(float(tweet_rows["app"]["tokens"]), 446.0, places=3)
        mention_rows = {
            str(r["scope"]): r for r in self._rows_for_endpoint("mention_read")
        }
        self.assertAlmostEqual(float(mention_rows["user"]["tokens"]), 299.0, places=3)
        self.assertAlmostEqual(float(mention_rows["app"]["tokens"]), 449.0, places=3)
        user_tweets_rows = {
            str(r["scope"]): r
            for r in self._rows_for_endpoint("user_tweets_read")
        }
        self.assertAlmostEqual(
            float(user_tweets_rows["user"]["tokens"]), 899.0, places=3
        )
        self.assertAlmostEqual(
            float(user_tweets_rows["app"]["tokens"]), 9999.0, places=3
        )
        self.assertEqual(
            [r for r in self._rows("x_rate_reservations") if r["action"] != "read"],
            [],
        )
        activity_calls = [
            c for c in fake.calls if "/activity/subscriptions" in c["url"]
        ]
        self.assertEqual(len(activity_calls), 1)
        # Included referenced tweets cost no extra reservation (4 calls -> 4).
        tweet_http = self._tweet_calls(fake)
        self.assertEqual(len(tweet_http), 4)

    def test_transport_error_consumes_reservation_without_retry(self):
        self._oauth1_env()
        fake = FakeTransport(
            responses=[
                urllib.error.URLError("timed out"),
                FakeResponse(200, {"data": {"id": "2", "text": "ok"}}),
            ]
        )
        with self._patch_transport(fake):
            with self.assertRaises(Exception):
                xbot_xapi.post_tweet("first")
            self.assertEqual(len(self._tweet_calls(fake)), 1)
            self.assertEqual(len(self._rows("x_rate_reservations")), 1)
            xbot_xapi.post_tweet("second")
            self.assertEqual(len(self._tweet_calls(fake)), 2)
        rows = {str(r["scope"]): r for r in self._rows_for_endpoint("post")}
        self.assertAlmostEqual(float(rows["user"]["tokens"]), 98.0, places=3)
        self.assertEqual(len(self._rows("x_rate_reservations")), 2)

    def test_xapi_429_single_attempt_redaction_and_402_terminal(self):
        self._oauth1_env()
        secret_detail = "SECRET-429-DETAIL https://private.example/x?token=bad"
        fake = FakeTransport(
            responses=[
                FakeResponse(
                    429,
                    {
                        "title": "Too Many Requests",
                        "detail": secret_detail,
                        "limit_scope": "user",
                        "limit_window": 900,
                        "remaining": 0,
                        "reset": int(time.time()) + 900,
                        "retry_after": 120,
                    },
                    headers={"Retry-After": "120"},
                ),
                FakeResponse(
                    402,
                    {
                        "title": "Credits depleted",
                        "detail": "SECRET-402-DETAIL https://private.example/y",
                    },
                    headers={"Retry-After": "3600"},
                ),
            ]
        )
        with self._patch_transport(fake):
            exc = self._assert_rate_limit_error(
                "rate_limited", xbot_xapi.post_tweet, "first"
            )
            self.assertEqual(_kind(exc), "rate_limited")
            self.assertEqual(len(self._tweet_calls(fake)), 1)
            self.assertNotIn(secret_detail, str(exc))
            self.assertNotIn("SECRET-429-DETAIL", str(exc))
            resume = self._assert_rate_limit_error(
                ("quota_paused", "rate_limited"),
                xbot_xapi.post_tweet,
                "second",
            )
            self.assertIn(_kind(resume), ("quota_paused", "rate_limited"))
            self.assertEqual(len(self._tweet_calls(fake)), 1)
            self.assertEqual(len(self._rows("x_rate_reservations")), 1)

            exc402 = self._assert_rate_limit_error(
                "usage_capped", xbot_xapi.get_tweet, "100"
            )
            self.assertEqual(_kind(exc402), "usage_capped")
            self.assertEqual(len(self._tweet_calls(fake)), 2)
            again = self._assert_rate_limit_error(
                "usage_capped", xbot_xapi.get_tweet, "101"
            )
            self.assertEqual(_kind(again), "usage_capped")
            self.assertEqual(len(self._tweet_calls(fake)), 2)
        db_text = self._db_text()
        for needle in (secret_detail, "SECRET-429-DETAIL", "SECRET-402-DETAIL"):
            self.assertNotIn(needle, db_text)


class NormalizePathValidationTest(unittest.TestCase):
    def test_classify_rejects_encoded_traversal_controls_and_fragments(self):
        for bad in (
            "/tweets/123%2f..%2fusers%2fme",
            "/tweets/123%3fids=1",
            "/tweets//123",
            "/tweets/../users/me",
            "/tweets/123#frag",
            "/tweets/123\\foo",
            "/tweets/123\n",
            "/tweets/123\x85",
        ):
            with self.subTest(path=bad):
                with self.assertRaises(xbot_rate_limit.RateLimitError):
                    xbot_rate_limit.classify("GET", bad)


if __name__ == "__main__":
    unittest.main()
