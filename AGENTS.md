# xbot — repository rules

Applies to agents and contributors working in this repository.

## Safety invariants (never bypass)

- Official X API only. No scraping, browser automation, reverse-engineered
  endpoints, or unofficial hosts.
- Every automatic write goes through `xbot_events.is_actionable` /
  `handle_event` and honors `XBOT_DRY_RUN`. Never add a posting path that skips
  them.
- An empty `XBOT_ALLOWLIST` means nobody is answered. Self-mentions are ignored.
  Dedupe by tweet id and `event_uuid`; keep the 5,000-id window.
- Daily and per-user ceilings apply to every trigger, including stream and
  webhook. A gate change needs a test that fails when the guard is removed.
- Webhook CRC: validate the 48-char token and X's signature over
  `crc_token=<token>&nonce=<nonce>` before signing. Never turn the endpoint into
  a signing oracle.
- Delivery signatures are compared in constant time; prefer the OAuth 2.0
  header, fall back to the legacy header.

## X API contract

- Activity envelope: the Post is `data.payload`; resolve the author from
  `includes.users` (best-effort). Never read `includes.posts`; `includes.tweets`
  holds related posts, not the event Post.
- Mentions and replies are private events: subscription management and
  user-context API calls require the OAuth 2.0 user token with `tweet.read`/
  `tweet.write`. The Activity stream endpoint (`GET /2/activity/stream`) and
  webhook registration require the app-only bearer token
  (`XBOT_APP_BEARER_TOKEN`).
- The OAuth 2.0 token endpoint uses `Authorization: Basic` for the confidential
  client; never send the client secret in the form body.
- X keeps one live grant per (app, user): running `xbot_auth.py login` again
  revokes the previous tokens.
- `POST /2/tweets` replies with `{"text", "reply": {"in_reply_to_tweet_id"}}`.
  Mentions use `max_results` 5–100 and one page per cycle.

## Credentials

- Secrets come from the environment or `XBOT_TOKEN_FILE`; never log, print, or
  commit them. The token file stays mode 600.
- `.env.example` lists names only, with empty values. Errors must redact tokens.
- Never commit `~/.hermes/xbot/state.json`, `oauth2.json`, `.env`, or
  `__pycache__`.

## Hermes plugin contract

- Keep `plugin.yaml provides_tools` in sync with `register(ctx)`; schemas stay
  bare `{name, description, parameters}`.
- `skills/operate/SKILL.md` is product surface: update it whenever a CLI, env
  var, or safety rule changes.
- Before finishing a plugin-surface change run `hermes plugins doctor .` and
  `hermes plugins validate .`.

## Dependencies and runtime

- Python 3.11+ and standard library only. A new dependency needs an explicit
  decision and a reason.
- No network in tests, no real credentials; point `XBOT_TOKEN_FILE` at a
  temporary directory.
- Tests are deterministic and isolated; run `./run_tests.sh`.

## Docs and versions

- Behavior changes update README, `.env.example`, and any relevant docs in this
  repository.
- Version lives in `plugin.yaml`; keep `hermes-xbot/<version>` user agents in
  sync and bump on behavior changes.
- README claims must be verifiable; mark untested paths under Known limits.

## Git and commit messages

- **PR-first workflow.** Never commit directly to `main`, push to `main`, or
  merge a pull request immediately. Work on a topic branch, open a pull request,
  and wait for review and approval before merging. Repository rulesets may not
  be enforced on the current GitHub plan, so this policy is the operational
  control.
- One idea per commit: rollback-sized, never a mixed bag. Docs and version bumps
  are separate commits.
- Format: `<type>(<scope>): <summary>` — Conventional Commits subset.
  - `type`: `feat`, `fix`, `docs`, `chore`, `refactor`, `test`, `perf`, `build`,
    `ci`. Prefer `feat`/`fix`/`docs`/`chore` in this repo.
  - `scope`: the area touched — `events`, `webhook`, `auth`, `activity`,
    `stream`, `worker`, `plugin`, `release`, `docs`.
  - Summary: imperative, lowercase, no trailing period, under ~72 characters.
- Stage by path. Never stage secrets, token files, state files, or caches.
- Do not commit or push credentials or generated state.

## Out of scope

- DMs, media uploads, threads, keyword/engagement replies, multi-account
  fan-out, a web UI. Mention-reply only.

## Definition of done

- [ ] `./run_tests.sh` green
- [ ] `hermes plugins doctor .` and `validate .` pass
- [ ] `.env.example` and README updated for any new setting or behavior
- [ ] No secret, token file, or state file staged; no gate bypass
