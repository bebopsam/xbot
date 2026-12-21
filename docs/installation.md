# Installation and setup

## At a glance

| | |
|---|---|
| Runtime | Python 3.11+ (the floor Hermes Agent sets) |
| Dependencies | None — standard library only |
| Triggers | X platform adapter mention poll (`XBOT_TRIGGER_MODE=poll`, `XBOT_POLL_INTERVAL` default 45s) or in-adapter Activity stream (`XBOT_TRIGGER_MODE=stream`, outbound only, periodic poll reconciliation); manual `xbot_watch_once` for previews |
| Auth | OAuth 2.0 user token (PKCE, auto-refresh) for mentions, posts, subscriptions and turns; app-only bearer for the Activity stream endpoint and webhook registration; OAuth 1.0a only for existing legacy apps (disabled for newly created apps; cutoff already in effect; retires 2027-03-31) |
| Model | The gateway agent's model for live replies; any OpenAI-compatible endpoint for the manual preview cycle |
| Default state | Dry run on, allowlist empty, approvals off, read-only tool approvals off, likes off — nobody can be answered, liked, or given tools |
| Footprint | JSON state file; opt-in SQLite approval/reaction ledgers under the profile state dir |

## Prerequisites

- Python 3.11+ and Hermes Agent `>=0.23.5` (see `plugin.yaml`; older cores fail closed where native platform handlers/role provenance are unavailable).
- An X developer app of type **Automated App or bot** (confidential OAuth 2.0 client) with Read and Write permissions and a bot account you control.
- One OpenAI-compatible model endpoint (or the Hermes gateway's configured model) for previews/like evaluation, plus your gateway agent model for live replies.
- Optional but recommended for approvals: a connected Hermes Matrix or Telegram adapter with a private operator room/chat.

## Install

Install the directory, then enable it — plugins are opt-in. Add credentials to `~/.hermes/.env` using `.env.example` as the map, complete the one-time OAuth login below, then restart the gateway so the tools appear. The plugin also registers a bundled skill, `xbot:operate`, with setup, verification, and troubleshooting steps for Hermes.

> [!IMPORTANT]
> Credentials are read from the environment at call time. Never put them in `config.yaml`, the state file, or a commit.

Smallest copy-paste path:

```bash
# 1. Install the plugin directory and enable it.
cp -r xbot ~/.hermes/plugins/xbot
hermes plugins doctor ~/.hermes/plugins/xbot
hermes plugins validate ~/.hermes/plugins/xbot
hermes plugins enable xbot

# 2. Keep the X reply session tool-empty and run plugins in-process.
# Add/merge in ~/.hermes/config.yaml:
# plugins:
#   isolation: in_process
# platform_toolsets:
#   x: []
# known_plugin_toolsets:
#   x: [xbot, xbot_poster, xbot_reactor]   # every plugin toolset (`hermes tools` writes this)

# 3. Add these to ~/.hermes/.env using your own values (never commit secrets):
# XBOT_CLIENT_ID=your_client_id
# XBOT_CLIENT_SECRET=your_client_secret
# XBOT_DRY_RUN=1
# XBOT_ALLOWLIST=your_operator_handle
# XBOT_TRIGGER_MODE=poll
# XBOT_LLM_BASE_URL=https://your-model-endpoint/v1
# XBOT_LLM_MODEL=your_model
# XBOT_LLM_API_KEY_ENV=YOUR_MODEL_API_KEY
# XBOT_APPROVAL_MODE=off
# Optional designated owner metadata (exact numeric IDs; handles-only never designates an owner):
# XBOT_OWNER_USER_IDS=123456789
# XBOT_OWNER_HANDLES=your_owner_handle

# 4. Log in as the bot account in your browser (one-time PKCE flow).
cd ~/.hermes/plugins/xbot
set -a; source ~/.hermes/.env; set +a
python3 xbot_auth.py login

# 5. Verify without posting, then restart the Hermes gateway after changing .env.
python3 xbot_worker.py --once   # or use xbot_watch_once from Hermes
```

The preview cycle spends a few cents reading mentions even in dry run. Read the previews (including thread/quoted/media context and `est_cost_usd`) before setting `XBOT_DRY_RUN=0`. For live replies, keep the allowlist small and review [Safety](safety.md) and [Deployment guide](deployment.md).

## Authentication (OAuth 2.0)

New X apps cannot use OAuth 1.0a: X disabled it for newly created apps (cutoff already in effect) and retires it on 2027-03-31. xbot uses an OAuth 2.0 user token with automatic refresh; the OAuth 1.0a client remains only for apps that already had it enabled, and those legacy variables are retained until a future focused cleanup tracked in [#17](https://github.com/bebopsam/xbot/issues/17).

In the developer console, create the app with:

- **App type:** Automated App or bot (a confidential client, so you get a Client Secret)
- **Permissions:** Read and Write
- **Callback URL:** `http://127.0.0.1:8721/callback` (exact match; if you change it, update the X console, `XBOT_REDIRECT_URI`, and `XBOT_OAUTH2_PORT` together — the login server binds `XBOT_OAUTH2_PORT`, default `8721`)
- **Scopes:** `tweet.read tweet.write users.read offline.access`

Put `XBOT_CLIENT_ID` and `XBOT_CLIENT_SECRET` in `~/.hermes/.env`, then log in **as the bot account** in your browser and run the one-time PKCE login:

```bash
cd ~/.hermes/plugins/xbot
set -a; source ~/.hermes/.env; set +a
python3 xbot_auth.py login
```

It opens the authorize URL, captures the loopback callback, and writes access and refresh tokens to `~/.hermes/xbot/oauth2.json` (mode 600). Access tokens last two hours; xbot refreshes them before expiry and once after a 401. `offline.access` is what makes a refresh token exist.

Refresh is crash-safe: the profile SQLite store records a fenced claim (`uuid` + expiry) and monotonic `revision` before the token-endpoint POST, the rotated token is persisted as a pending record before commit, and startup commits an already-obtained pending token instead of exchanging again (or releases an empty claim). A crash during refresh is therefore recoverable without re-running login. `xbot_doctor` reports the OAuth state as one of `idle` (no token), `refreshing` (active claim), `ready` (usable settled token), or `error` (for example a mismatched lineage), plus the current `revision`; token material never appears in doctor output. The token record also carries a lineage fingerprint derived from `user_id`, `client_id`, and the optional `XBOT_OAUTH_SEED`. If that lineage changes (the app/client, bot user id, or seed is rotated), the old token file is quarantined with a bounded suffix and user-context writes fail closed until you re-run `python3 xbot_auth.py login`; that is the only case that requires manual re-login.

> [!NOTE]
> X keeps one live grant per app and user. Running `xbot_auth.py login` again with the same app revokes the previous tokens.

For Activity stream mode or webhook registration, generate an **app-only bearer token** in the X developer portal and set `XBOT_APP_BEARER_TOKEN`. For webhook deliveries, also set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret: OAuth 2.0-header deliveries (`X-Twitter-Webhooks-Signature-OAuth2`) verify with it, while legacy-header deliveries (`X-Twitter-Webhooks-Signature`) verify with `XBOT_CONSUMER_SECRET` directly, with no cross-header fallback.

## Run it

### Poll once

```bash
cd ~/.hermes/plugins/xbot
set -a; source ~/.hermes/.env; set +a
python3 xbot_worker.py --once
```

`xbot_watch_once` does the same from a Hermes chat. Run it from a timer; latency equals the interval. Drafting uses `XBOT_LLM_BASE_URL` and `XBOT_LLM_MODEL`; the key can be literal (`XBOT_LLM_API_KEY`) or the name of an injected env var (`XBOT_LLM_API_KEY_ENV`), which lets a deployment reuse a provider credential. If the primary fails, `XBOT_LLM_FALLBACK_BASE_URL` / `XBOT_LLM_FALLBACK_MODEL` is tried next; when neither is set, the preview falls back to the gateway's default model from `~/.hermes/config.yaml`.

For a reply mention, the poll expands the related parent post, walks up to `XBOT_PARENT_DEPTH` ancestors (fetching missing ones via `GET /2/tweets/:id`), and passes the chain to the drafting prompt; the preview reports `thread`, `parent_author`, and `parent_text`.

### Activity stream (recommended for real-time)

Mentions and replies are private events, so subscription management uses the stored OAuth 2.0 user token (with `tweet.read`). The `GET /2/activity/stream` connection itself requires the app-only bearer token (`XBOT_APP_BEARER_TOKEN`). Subscribe the bot once manually, or use `XBOT_TRIGGER_MODE=auto` with `XBOT_DRY_RUN=0` and numeric `XBOT_USER_ID` to reconcile only missing mention/reply subscriptions across bounded validated pagination (requires a writable profile store and acquires the `stream_leader:<account_id>` SQLite lease); set both credentials, then enable the adapter's stream/auto mode in the gateway:

```bash
set -a; source ~/.hermes/.env; set +a
python3 xbot_activity.py subscribe --user-id <bot_user_id>
# set XBOT_APP_BEARER_TOKEN and XBOT_TRIGGER_MODE=stream in ~/.hermes/.env, then restart the gateway
```

The adapter holds `GET /2/activity/stream` open, outbound only, reconnects with bounded 1s→60s backoff plus jitter and a 25s idle/read watchdog (`XBOT_STREAM_IDLE_TIMEOUT`; socket timeout `XBOT_STREAM_READ_TIMEOUT`, default 90), and processes events through the same allowlist, owner-thread/quote, dedupe, caps, media, reply-target and notice gates as polling. A periodic poll reconciliation (`XBOT_STREAM_RECONCILE_INTERVAL`, default 300s, minimum 30s) catches events missed during disconnects. HTTP 401/403 gives in-flight work a bounded drain grace before safely cancelling helpers (releasing unsent claims, preserving send_started unknown/no-replay semantics), disables stream for the run, and switches to polling with a 300s auth cooldown (subscription 401/403 does the same). `XBOT_TRIGGER_MODE=auto` reconciles only missing mention/reply subscriptions when non-dry-run with a writable store, valid auth, both tokens, and numeric `XBOT_USER_ID` (bounded pagination; fails closed on incomplete/malformed meta; `stream_leader:<account_id>` lease acquired before reconciliation); any failure falls back to poll with a canonical reason.

### Webhook

Set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret in `~/.hermes/.env` before starting the receiver. OAuth 2.0-header deliveries (`X-Twitter-Webhooks-Signature-OAuth2`) verify with `XBOT_WEBHOOK_SECRET`; legacy-header deliveries (`X-Twitter-Webhooks-Signature`) use `XBOT_CONSUMER_SECRET` directly, with no cross-header fallback. `XBOT_CONSUMER_SECRET` is not dormant after migrating X API calls to OAuth 2.0: it remains the legacy webhook-header signing secret and is still read by `xbot_doctor` and `python3 xbot_webhook.py crc`.

```bash
python3 xbot_webhook.py --host 127.0.0.1 --port 8443
```

X requires HTTPS on port 443 with no explicit port, so terminate TLS in front (Cloudflare Tunnel or any reverse proxy). Register the URL once, then route the subscription to it:

```bash
python3 xbot_activity.py webhook-register --url https://your.domain/webhook
python3 xbot_activity.py subscribe --user-id <bot_user_id> --webhook-id <webhook_id>
```

The receiver validates the CRC token format and X's signature over `crc_token` + `nonce` before answering, verifies delivery signatures in constant time, answers 200 immediately, and processes off-thread. Unit: `systemd/xbot-webhook.service`.

See the [Deployment guide](deployment.md) for full production setup, approval configuration, egress, smoke testing, and rollback/upgrade practice.
