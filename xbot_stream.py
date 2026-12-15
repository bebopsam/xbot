"""xbot_stream: consume the X Activity API persistent stream.

Holds an outbound GET /2/activity/stream open with the app bearer token, parses
SSE or newline-delimited JSON events, and routes post.mention.create and
post.reply.create events through xbot_events. No inbound port required.

Run: python3 xbot_stream.py [--once] [--timeout 20] [--max-events 1]
"""
from __future__ import annotations

import json
import os
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

_HERE = os.path.dirname(os.path.abspath(__file__))
if _HERE not in sys.path:
    sys.path.insert(0, _HERE)

import xbot_approval
import xbot_events
import xbot_oauth2
import xbot_settings
import xbot_worker
import xbot_xapi

STREAM_URL = os.environ.get("XBOT_STREAM_URL", "https://api.x.com/2/activity/stream")
READ_TIMEOUT = float(os.environ.get("XBOT_STREAM_READ_TIMEOUT", "90"))


def _iter_events(resp):
    """Yield JSON objects from an SSE or newline-delimited stream."""
    yield from xbot_events.iter_stream_events(resp)


def _access_token() -> str:
    token = xbot_oauth2.get_app_bearer_token()
    if not token:
        raise RuntimeError("no X app-only bearer token; set XBOT_APP_BEARER_TOKEN")
    return token


def run(max_events=0, timeout_s: float = 0):
    _access_token()  # fail fast with a clear error before opening the stream

    profile_home = xbot_settings.default_profile_home()
    settings = xbot_settings.load_profile_config_settings(profile_home)
    cfg = xbot_worker.load_config(profile_home=profile_home)
    bot = os.environ.get("XBOT_BOT_USERNAME", "").strip()
    started = time.time()
    seen = 0
    handled = 0
    backoff = 1

    while True:
        # Resolve per connection so an expired access token refreshes on reconnect.
        headers = {
            "Authorization": f"Bearer {_access_token()}",
            "Accept": "application/json",
            "User-Agent": xbot_xapi.USER_AGENT,
        }
        req = Request(STREAM_URL, headers=headers, method="GET")
        try:
            with urlopen(req, timeout=READ_TIMEOUT) as resp:
                backoff = 1
                for event in _iter_events(resp):
                    seen += 1
                    norm = xbot_events.normalize_event(event)
                    result = xbot_events.handle_event(
                        norm,
                        cfg,
                        None,
                        bot_username=bot,
                        settings=settings,
                        profile_home=profile_home,
                    )
                    if result.get("handled"):
                        handled += 1
                    print(
                        json.dumps(
                            {"event_type": norm["event_type"], "result": result},
                            ensure_ascii=False,
                        ),
                        flush=True,
                    )
                    if max_events and handled >= max_events:
                        return {"seen": seen, "handled": handled, "stopped": "max_events"}
                    if timeout_s and (time.time() - started) >= timeout_s:
                        return {"seen": seen, "handled": handled, "stopped": "timeout"}
        except (HTTPError, URLError, TimeoutError, OSError) as exc:
            error = xbot_approval.safe_error(exc)
            print(json.dumps({"stream_error": error, "backoff_s": backoff}), file=sys.stderr, flush=True)
            if timeout_s and (time.time() - started) >= timeout_s:
                return {"seen": seen, "handled": handled, "stopped": "timeout", "error": error}
            if backoff >= 30:
                return {"seen": seen, "handled": handled, "stopped": "backoff_exceeded", "error": error}
            time.sleep(backoff)
            backoff = min(backoff * 2, 30)
            continue

        if timeout_s and (time.time() - started) >= timeout_s:
            return {"seen": seen, "handled": handled, "stopped": "timeout"}
        time.sleep(min(backoff, 10))


def main(argv=None):
    argv = argv if argv is not None else sys.argv[1:]
    max_events = 0
    timeout_s = 0
    if "--max-events" in argv:
        max_events = int(argv[argv.index("--max-events") + 1])
    if "--timeout" in argv:
        timeout_s = float(argv[argv.index("--timeout") + 1])
    if "--once" in argv and not timeout_s:
        timeout_s = 20.0
    print(json.dumps(run(max_events=max_events, timeout_s=timeout_s)), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
