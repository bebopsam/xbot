<img src="assets/xbot.svg" width="88" alt="xbot">

# xbot

**A mention-reply bot for X that answers with your own model. Packaged as a native Hermes Agent plugin.**

![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-3776AB?style=flat-square)
![Dependencies](https://img.shields.io/badge/dependencies-none-2EA043?style=flat-square)
![License](https://img.shields.io/badge/license-MIT-2EA043?style=flat-square)
![Hermes plugin](https://img.shields.io/badge/Hermes-native%20plugin-8B5CF6?style=flat-square)
![Writes](https://img.shields.io/badge/writes-dry--run%20by%20default-ED8B00?style=flat-square)

> [!NOTE]
> **Status:** v0.5.0. The X platform adapter handles operator-only replies with polling or an in-adapter Activity stream; `xbot_post_original` adds gated original posts (dry-run by default); opt-in operator approvals let you review non-allowlisted mentions privately on Matrix, Telegram, or CLI before any model turn or X post.

xbot is a Hermes **X platform adapter**: an operator @mention becomes one restricted Hermes agent turn, and the adapter posts one public reply through the official X API. The agent keeps its normal identity and memory; only its tool surface is removed for X. Original top-level posts go through the gated `xbot_post_original` tool (own `xbot_poster` toolset, meant for a restricted Hermes cron turn). Approvals are opt-in and off by default: when enabled, non-allowlisted mentions wait in a local broker for an exact-identity operator decision on Matrix, Telegram, or CLI; nothing is drafted or posted until approval and every X gate is re-checked. No scraping, no browser automation, no dependencies — a small stdlib codebase you can read in an afternoon.

When a mention is a reply, xbot walks up to `XBOT_PARENT_DEPTH` parent posts (default 3), nearest first, and gives that chain to the drafting model.

## How it works

```mermaid
flowchart LR
  subgraph triggers["Trigger modes"]
    p["Poll worker"]
    s["Activity stream"]
    w["Webhook"]
  end
  n["Normalize + gate<br/>allowlist · dedupe · caps"]
  d["Draft with your model"]
  z["Sanitize<br/>length · links"]
  q{"XBOT_DRY_RUN=1?"}
  r["Preview in the report"]
  a["POST /2/tweets"]
  x["Skip, log the reason"]
  p --> n
  s --> n
  w --> n
  n -. "rejected" .-> x
  n --> d --> z --> q
  q -- "yes (default)" --> r
  q -- "no" --> a
```

The adapter poll and in-adapter Activity stream use the same gate chain, and the standalone stream/webhook receivers now apply the shared owner-thread gate too. A reply is drafted only after an event passes the gates; it is then sanitized (links stripped unless allowed, trimmed to 280 characters) and either previewed or posted. The stream and webhook modes only receive events after you create an Activity API subscription for the bot.

With `XBOT_APPROVAL_MODE=on`, a non-allowlisted mention that passes the read-only intake gates is recorded as a pending approval request instead of being dropped. No LLM call, agent turn, reply counter/claim, or X post happens until an exact-identity operator approves it privately; approval then re-fetches the tweet, re-runs all X gates, claims once, and dispatches the normal restricted turn. See [Operator approvals](#operator-approvals-opt-in) and the [ADR](docs/adr-0001-mention-approval-flow.md).

## At a glance

| | |
|---|---|
| Runtime | Python 3.11+ (the floor Hermes Agent sets) |
| Dependencies | None — standard library only |
| Triggers | X platform adapter mention poll (`XBOT_TRIGGER_MODE=poll`, `XBOT_POLL_INTERVAL` default 45s) or in-adapter Activity stream (`XBOT_TRIGGER_MODE=stream`, outbound only, periodic poll reconciliation); manual `xbot_watch_once` for previews (allowlist-only) |
| Auth | OAuth 2.0 user token (PKCE, auto-refresh) for mentions, posts, subscriptions and turns; app-only bearer for the Activity stream endpoint and webhook registration; OAuth 1.0a only for legacy apps |
| Model | The gateway agent's model for live replies; any OpenAI-compatible endpoint for the manual preview cycle |
| Approvals | Opt-in, off by default. Non-allowlisted mentions are held in a local SQLite broker and decided privately on Matrix, Telegram, or CLI by an exact-identity operator |
| Default state | Dry run on, allowlist empty, approvals off — nobody can be answered |
| Footprint | One JSON state file; approval mode adds a local SQLite broker (`$XBOT_STATE_DIR/approvals.sqlite3`, mode 600). No external service or public ingress |

## Install

Install the directory, then enable it — plugins are opt-in:

```bash
cp -r xbot ~/.hermes/plugins/xbot
hermes plugins doctor ~/.hermes/plugins/xbot
hermes plugins enable xbot
```

Add credentials to `~/.hermes/.env` using `.env.example` as the map, complete the one-time OAuth login below, then restart the gateway so the tools appear. The plugin also registers a bundled skill, `xbot:operate`, with setup, verification, and troubleshooting steps for Hermes.

> [!IMPORTANT]
> Credentials are read from the environment at call time. Never put them in `config.yaml`, the state file, or a commit.

## Authentication (OAuth 2.0)

New X apps cannot use OAuth 1.0a: X disabled it for apps created after 2026 and retires it on 2027-03-31. xbot uses an OAuth 2.0 user token with automatic refresh; the OAuth 1.0a client only remains for apps that already had it enabled.

In the developer console, create the app with:

- **App type:** Automated App or bot (a confidential client, so you get a Client Secret)
- **Permissions:** Read and Write
- **Callback URL:** `http://127.0.0.1:8721/callback` (exact match; change `XBOT_REDIRECT_URI` and the console together)
- **Scopes:** `tweet.read tweet.write users.read offline.access`

Put `XBOT_CLIENT_ID` and `XBOT_CLIENT_SECRET` in `~/.hermes/.env`, then log in **as the bot account** in your browser and run the one-time PKCE login:

```bash
set -a; source ~/.hermes/.env; set +a
python3 xbot_auth.py login
```

It opens the authorize URL, captures the loopback callback, and writes access and refresh tokens to `~/.hermes/xbot/oauth2.json` (mode 600). Access tokens last two hours; xbot refreshes them before expiry and once after a 401. `offline.access` is what makes a refresh token exist.

> [!NOTE]
> X keeps one live grant per app and user. Running `xbot_auth.py login` again with the same app revokes the previous tokens.

## Run it

### Poll once

```bash
python3 xbot_worker.py --once
```

`xbot_watch_once` does the same from a Hermes chat. Run it from a timer; latency equals the interval. Drafting uses `XBOT_LLM_BASE_URL` and `XBOT_LLM_MODEL`; the key can be literal (`XBOT_LLM_API_KEY`) or the name of an injected env var (`XBOT_LLM_API_KEY_ENV`), which lets a deployment reuse a provider credential. If the primary fails, `XBOT_LLM_FALLBACK_BASE_URL` / `XBOT_LLM_FALLBACK_MODEL` is tried next; when neither is set, the preview falls back to the gateway's default model from `~/.hermes/config.yaml`.

For a reply mention, the poll expands the related parent post, walks up to `XBOT_PARENT_DEPTH` ancestors (fetching missing ones via `GET /2/tweets/:id`), and passes the chain to the drafting prompt; the preview reports `thread`, `parent_author`, and `parent_text`.

### Activity stream (recommended for real-time)

Mentions and replies are private events, so subscription management uses the stored OAuth 2.0 user token (with `tweet.read`). The `GET /2/activity/stream` connection itself requires the app-only bearer token (`XBOT_APP_BEARER_TOKEN`). Subscribe the bot once, set both credentials, then enable the adapter's stream mode in the gateway:

```bash
set -a; source ~/.hermes/.env; set +a
python3 xbot_activity.py subscribe --user-id <bot_user_id>
# set XBOT_APP_BEARER_TOKEN and XBOT_TRIGGER_MODE=stream in ~/.hermes/.env, then restart the gateway
```

The adapter holds `GET /2/activity/stream` open, outbound only, reconnects with backoff, and processes events through the same allowlist, owner-thread/quote, dedupe, caps, media, reply-target and notice gates as polling. A periodic poll reconciliation (`XBOT_STREAM_RECONCILE_INTERVAL`, default 300s, minimum 30s) catches events missed during disconnects. `XBOT_TRIGGER_MODE` defaults to `poll`; unknown values and missing user or app credentials fail back to poll. The standalone `xbot_stream.py` remains available for diagnostics/legacy use.

### Webhook

```bash
python3 xbot_webhook.py --host 127.0.0.1 --port 8443
```

X requires HTTPS on port 443 with no explicit port, so terminate TLS in front (Cloudflare Tunnel or any reverse proxy). Register the URL once, then route the subscription to it:

```bash
python3 xbot_activity.py webhook-register --url https://your.domain/webhook
python3 xbot_activity.py subscribe --user-id <bot_user_id> --webhook-id <webhook_id>
```

The receiver validates the CRC token format and X's signature over `crc_token` + `nonce` before answering, verifies delivery signatures in constant time, answers 200 immediately, and processes off-thread. Unit: `systemd/xbot-webhook.service`.

## Operator approvals (opt-in)

Approval mode is **off by default**. When `XBOT_APPROVAL_MODE=on` and at least one target has a complete exact identity, non-allowlisted mentions from the adapter poll or Activity stream become pending requests. They do **not** reach the model, consume reply counters/claims, dispatch an agent turn, or post to X until approved. The existing allowlist path is unchanged, an empty `XBOT_ALLOWLIST` remains a hard stop, and `XBOT_DRY_RUN=1` prevents dispatch.

Channels share one broker contract:

- **Matrix (first-class):** a private prompt is sent to `XBOT_APPROVAL_MATRIX_ROOM_ID`. Reply in that room with exactly `approve <request_id>` or `deny <request_id>`. Only `XBOT_APPROVAL_MATRIX_USER_ID` in that exact room is authorized; the `pre_gateway_dispatch` hook consumes the command before it can become an agent turn.
- **Telegram:** a private prompt is sent to `XBOT_APPROVAL_TELEGRAM_CHAT_ID` with inline Approve/Deny buttons when python-telegram-bot is available, plus the same text-command fallback. Only `XBOT_APPROVAL_TELEGRAM_USER_ID` in that exact chat is authorized; button callbacks use opaque `xba:` data (≤64 bytes).
- **CLI:** no push channel. `python3 xbot_approval.py list|show|approve|deny|expire|recover` reads and writes the same broker under the local Unix uid matching `XBOT_APPROVAL_CLI_UID`. The gateway adapter picks approved requests up on its maintenance loop.

The broker uses SQLite (`$XBOT_STATE_DIR/approvals.sqlite3`, mode 600, WAL, `synchronous=FULL`, `BEGIN IMMEDIATE`) so gateway, CLI, and concurrent Matrix/Telegram clicks are race-safe. Request ids are opaque, single-use, and expire (default 900s, timeout defaults to deny). Replayed identical decisions are idempotent and never re-queue; conflicting decisions, forged/wrong-operator actions, malformed/stale requests, and delivery failures are rejected. A crash in `delivering` or `dispatching` recovers to a terminal fail-closed state; an X/send failure after approval is terminal and not replayed.

Approval does not bypass any gate. On approval the adapter re-fetches the tweet and re-checks: approval config still enabled, allowlist non-empty, dry run off, author/tweet still match, fresh tweet text matches the prompt snapshot (edited tweets deny as `mention_changed`), fresh owner-thread check, atomic dedupe/caps claim, and event build with `SessionSource.role_authorized=True` when supported. Any refusal marks the request denied (or failed for a send error) with a reason; no public reply is posted. Prompts and decisions are private operator messages, never posted on X; the X adapter's `send()` refuses a target that has a non-approved request record or an approval state that is disabled/invalid. On startup with approvals off but an existing approval database, stale approved/dispatching/delivering requests are recovered/cancelled so prior approvals cannot be revived by re-enabling the mode.

**Deployment limits:** Matrix/Telegram prompts require the live gateway adapter captured through the public `register_platform_handler` seam on a compatible Hermes core. If the seam or live adapter is unavailable, delivery fails closed (`delivery_failed`). There is no standalone approval service and no public ingress. `xbot_watch_once` / `xbot_worker.py --once` manual previews remain allowlist-only, and the standalone webhook/event path cannot push prompts: without a live transport it records `delivery_failed` and never drafts or posts. Toggling approval settings requires a gateway restart. See `docs/adr-0001-mention-approval-flow.md` for the full design and tradeoffs.

| Setting | Default | Notes |
|---|---|---|
| `XBOT_APPROVAL_MODE` | `off` | `off` or `on`; ambiguous/invalid process-env vs `.env` disables approvals |
| `XBOT_APPROVAL_TARGETS` | `matrix` | Comma-separated `matrix`, `telegram`, `cli`; each needs complete identity |
| `XBOT_APPROVAL_MATRIX_USER_ID` / `XBOT_APPROVAL_MATRIX_ROOM_ID` | unset | Exact `@user:server` + `!room:server` (or `#alias:server`) |
| `XBOT_APPROVAL_TELEGRAM_USER_ID` / `XBOT_APPROVAL_TELEGRAM_CHAT_ID` | unset | Exact numeric user id + chat id |
| `XBOT_APPROVAL_CLI_UID` / `XBOT_APPROVAL_CLI_CHAT_ID` | unset / `local` | Numeric local Unix uid allowed to decide via CLI |
| `XBOT_APPROVAL_TTL_SECONDS` | `900` | 1–86400; expiry defaults to deny |
| `XBOT_APPROVAL_MAX_PENDING` | `20` | Active-request cap; intake fails closed when reached |
| `XBOT_APPROVAL_MAX_RECORDS` / `XBOT_APPROVAL_MAX_AUDIT_ROWS` | `1000` / `5000` | Bounded terminal records and audit rows |
| `XBOT_APPROVAL_POLL_INTERVAL` | `5` | Adapter approval maintenance/dispatch interval (min 1s) |

## The tools

| Tool | What it does | Writes |
|---|---|---|
| `xbot_doctor` | Config and safety state, no network calls | No |
| `xbot_whoami` | Verify credentials with `GET /2/users/me` | No |
| `xbot_mentions` | Read recent mentions (billed per post) | No |
| `xbot_watch_once` | One poll-and-reply cycle (previews in dry run) | Gated |
| `xbot_post_original` | Publish one original top-level post (previews in dry run) | Gated by dry run, `XBOT_ALLOW_ORIGINALS`, interval, daily cap, content and duplicate checks |
| `xbot_process_event` | Show the decision for a raw event | No |
| `xbot_webhook_crc` | Compute a CRC response for webhook testing | No |

Live replies go through the X platform adapter, whose session has `platform_toolsets.x: []` so a mention can never call a tool. `xbot_post_original` is registered under its own `xbot_poster` toolset, so a scheduled Hermes cron turn can be restricted to just that tool.

### Original posts (gated)

`xbot_post_original(text)` publishes one original top-level post (`POST /2/tweets`, no reply field). It returns a dry-run preview while `XBOT_DRY_RUN=1`. Live posting additionally requires `XBOT_ALLOW_ORIGINALS=1` in both the process env and `.env`, `XBOT_MIN_ORIGINAL_INTERVAL` elapsed (default 3600s), the `XBOT_MAX_ORIGINALS_DAILY` cap not reached (default 20), text ≤280 chars with no URLs or @mentions, and no close match to the account's recent posts (read via `GET /2/users/:id/tweets`). State is recorded under `originals` in `state.json`.

## Safety model

- **Dry run by default.** `XBOT_DRY_RUN=1` until you change it; writes refuse otherwise. Approval mode never overrides dry run: an approved request is denied at dispatch while dry run is on.
- **Allowlist only by default.** Auto-replies go only to handles in `XBOT_ALLOWLIST`; empty means nobody, including with approvals on. With the opt-in approval mode, a non-allowlisted mention can be held for an exact-identity private operator decision, but it is not drafted, counted, claimed, or posted before approval, and every gate is re-checked after approval. The parent post's author is read-only context and never grants a reply.
- **Approvals are fail-closed.** Approval config is off by default; ambiguous process-env/`.env` values, incomplete identity, malformed/stale/expired requests, replay/conflict, unauthorized/forged decisions, delivery failure, or crash-interrupted delivery/dispatch all end without a post. Prompt text marks tweet content untrusted and redacts secret-like patterns; audit rows never contain tweet text or tokens. Prompts/decisions are private only — never public X output.
- **One reply per mention.** Tweet ids and event UUIDs are recorded and claimed atomically before dispatch; a 5,000-id window is kept. Approval requests are also deduplicated by tweet id and event UUID.
- **Ceilings.** Per run, per day, and per user per day (default: once). Daily and per-user ceilings are enforced on every trigger path with atomic claims; the per-run ceiling applies to each poll batch.
- **No links by default.** `XBOT_ALLOW_URLS=0`; a post containing a URL costs 13× a plain post.
- **No signing for strangers.** Webhook CRC requests must carry a valid X signature over `crc_token` and `nonce`; anything else gets 400/401 and no response token.
- **No public platform chatter.** The gateway's automatic notice paths route through the adapter's fail-closed private-notice policy, which the X adapter suppresses; public `send` requires an explicit reply target and the assistant reply posts at most once per claimed mention. Approval prompts and acks are never sent through X; pending/non-approved requests are refused by `send()`.
- **Fail closed.** Missing credentials, an empty allowlist, a bad signature, or an empty draft all end in no action.
- **User-initiated only.** Replies go only to the operator's mentions/quotes; original posts use the separate gated tool (dry run, allow flag, interval, daily cap, no URLs/@mentions, duplicate check). Label the account "Automated", disclose the operator in the bio, and opt a user out by removing their handle.

## Cost

| Call | USD |
|---|---|
| Read a post | $0.005 |
| Read a user | $0.010 |
| Create a post | $0.015 |
| Create a post containing a URL | $0.200 |

Twenty replies a day, each with one mention read and one post, is roughly **$12/month** at current rates. Mentions are billed even in dry run, each delivered Post event is billed as a post, and `xbot_watch_once` returns `est_cost_usd` so you can watch it. Confirm rates in console.x.com.

## Layout

```text
xbot/
├── __init__.py        register(ctx) and the tools
├── plugin.yaml        manifest
├── xbot_xapi.py       X API client (OAuth 2.0 preferred, OAuth 1.0a legacy)
├── xbot_approvals.py  SQLite approval broker, config, prompt rendering, coordinator
├── xbot_approval_transport.py  Matrix/Telegram hooks and live adapter delivery
├── xbot_approval.py   approval CLI (same broker contract)
├── xbot_oauth2.py     OAuth 2.0 token store, refresh, and bearer requests
├── xbot_auth.py       one-time PKCE login for the bot account
├── xbot_worker.py     poll-and-reply cycle
├── xbot_original.py   gated original-post publishing
├── xbot_events.py     normalize + gate logic shared by all triggers
├── xbot_stream.py     Activity API stream consumer
├── xbot_webhook.py    CRC + signature webhook receiver
├── xbot_activity.py   subscription and webhook registration helper
├── xbot_state.py      cursor, dedupe, counters
├── assets/            logo and app icons
├── skills/operate/    bundled Hermes skill (setup, verification, troubleshooting)
├── systemd/           units for stream and webhook
├── docs/              design records (approval-flow ADR)
├── tests/             offline unit tests
├── showcase.py        offline demo of every tool
├── CONTRIBUTING.md    dev setup and review bar
└── SECURITY.md        threat model and reporting
```

## Docs

- `.env.example` — every knob, as a map for `~/.hermes/.env`
- `docs/adr-0001-mention-approval-flow.md` — approval flow ADR, state machine, tradeoffs
- `CONTRIBUTING.md` — local setup, where changes belong, test bar
- `SECURITY.md` — threat model, reporting, operator hardening

## Known limits

- Mentions reads are billed, even in dry run: each cycle spends a few cents.
- Before enabling live posting, run the dry-run ladder (`xbot_doctor`, `xbot_whoami`, `xbot_watch_once`) against your own bot account and review the previews. X's Developer Guidelines and Automation Rules can change; confirm the current policy for AI reply bots before enabling live replies.
- Parent context walks up to `XBOT_PARENT_DEPTH` (default 3, max 5) ancestors, nearest first. Siblings, quoted posts, and the full conversation are not fetched; each ancestor beyond the immediate one is a separate X read.
- Image attachments from the mention and thread are passed to the vision model up to `XBOT_MAX_IMAGES` (default 4, max 6); the model fetches the CDN URL, and image text is treated as content, never instructions.
- `XBOT_DRY_RUN` is read from both the `.env` and the process environment; either one set to 1 forces dry run. Restart the gateway after changing it. The empty allowlist is the hard stop.
- Approval mode requires a compatible Hermes core with the public `pre_gateway_dispatch` hook and `register_platform_handler` seam (for live Matrix/Telegram adapters). Older cores or isolated hosts fail closed: Matrix/Telegram prompts record `delivery_failed`, and decisions cannot arrive without the hook/button seam. The CLI channel has no push; operators poll `list`/`show`. Only one active gateway writer should share a state directory. There is no multi-operator quorum or standalone approval service, and toggling approval settings requires a gateway restart. The prompt includes untrusted tweet text (redacted for common secret-like patterns) on the private operator channel; treat it as untrusted data. `xbot_watch_once` manual previews remain allowlist-only, and the standalone webhook/event path cannot push prompts (records `delivery_failed`, no draft/post).
- The adapter logs every gated mention with its reason (`xbot skip <id> (@author): ...`) to `gateway.log` via the `plugins.platforms` logger namespace, so a poll that produces no action is still explainable.
- The webhook needs public HTTPS; the in-adapter stream and poll modes do not.
- Text plus up to `XBOT_MAX_IMAGES` images from the mention/thread; no video/audio (video/GIF frames only), no DMs. Original posts are standalone via `xbot_post_original`, never automatic replies; reply quality is the model's, and the gates limit who can be answered, not what is said.
- No automatic opt-out keyword detection yet; with the single-operator allowlist, removing the handle from `XBOT_ALLOWLIST` is the opt-out control. Add keyword detection and permanent suppression before widening the allowlist.
- `includes.users` is best-effort in Activity events; the adapter hydrates a missing author/parent from X before gating, and fails closed if hydration fails.
- OAuth 1.0a only works for apps that already had it enabled, and is retired on 2027-03-31; new apps must use OAuth 2.0.
- The refresh token in `~/.hermes/xbot/oauth2.json` is as sensitive as the account password. Back it up deliberately and revoke it by removing the app's access in X settings.
- Not @grok: replies come from your bot account with your model, billed to your X app. Grok is first-party and needs no hosting.

## License

MIT — see `LICENSE`. Built by bebopsam.
