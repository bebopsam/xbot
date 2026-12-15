# Deployment guide for self-hosters

## 1. Install the Hermes plugin

1. Copy or clone the plugin directory to `~/.hermes/plugins/xbot` (keep backups of upgrades **outside** `~/.hermes/plugins`; Hermes scans plugin directories and backup copies can shadow the live manifest).
2. Run validation before enabling:

```bash
hermes plugins doctor ~/.hermes/plugins/xbot
hermes plugins validate ~/.hermes/plugins/xbot
hermes plugins enable xbot
```

3. Run Hermes with in-process plugin isolation (`plugins: { isolation: in_process }` in `~/.hermes/config.yaml`). Keep the X platform toolset empty by default:

```yaml
plugins:
  isolation: in_process
platform_toolsets:
  x: []
```

4. Requirements: Python 3.11+, Hermes Agent `>=0.23.5`, and no third-party Python dependencies. Matrix/Telegram adapters must be connected in Hermes if you plan to use approvals. `x_search` needs xAI credentials; `web_search` and `web_extract` use Hermes' configured search/extract providers.

## 2. Create the X app and OAuth 2.0 session

1. In the X developer console, create an app of type **Automated App or bot** (confidential client), enable **Read and Write**, set callback URL `http://127.0.0.1:8721/callback` (or match `XBOT_REDIRECT_URI`), and scopes `tweet.read tweet.write users.read offline.access`.
2. Put `XBOT_CLIENT_ID` and `XBOT_CLIENT_SECRET` in `~/.hermes/.env` (mode 600). Never commit or paste them.
3. Log in **as the bot account** in your browser:

```bash
cd ~/.hermes/plugins/xbot
set -a; source ~/.hermes/.env; set +a
python3 xbot_auth.py login
```

This captures the loopback callback and writes access/refresh tokens to `~/.hermes/xbot/oauth2.json` (mode 600). Access tokens expire; xbot refreshes before expiry and once after a 401. X keeps one live grant per (app, user): logging in again revokes the previous token.

4. For Activity stream mode or webhook registration, generate an **app-only bearer token** in the X developer portal and set `XBOT_APP_BEARER_TOKEN`. For webhook deliveries also set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret (OAuth 2.0-header deliveries use `X-Twitter-Webhooks-Signature-OAuth2`; legacy-header deliveries use `XBOT_CONSUMER_SECRET` directly, with no cross-header fallback). For stream mode also subscribe the bot once:

```bash
python3 xbot_activity.py subscribe --user-id <bot_user_id>
```

Legacy OAuth 1.0a variables are only for apps that already have them enabled; OAuth 1.0a is disabled for newly created apps (cutoff already in effect) and retires on 2027-03-31. New apps must use OAuth 2.0 (`XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET` + `python3 xbot_auth.py login`). xbot selects OAuth 2.0 automatically when a user token is present, so the other legacy variables are used for X API calls only when no OAuth 2.0 user token is available; `XBOT_CONSUMER_SECRET` remains the legacy webhook-header signing secret and is still read by `xbot_doctor`/`xbot_webhook_crc` until legacy support retires ([#17](https://github.com/bebopsam/xbot/issues/17)).

## 3. Configure operator identity and approval room

For approval-gated features (non-allowlisted/third-party mention replies, like proposals, operator replies, read-only tools):

- Pick **Matrix** or **Telegram** as the private approval surface and ensure the matching Hermes adapter is connected and running in-process.
- Set exact IDs, never display names or placeholders:
  - Matrix: `XBOT_APPROVAL_MATRIX_ROOM_ID` and `XBOT_APPROVAL_MATRIX_USER_ID` (configure the bot and operator in that room/DM).
  - Telegram: `XBOT_APPROVAL_TELEGRAM_CHAT_ID` and `XBOT_APPROVAL_TELEGRAM_USER_ID`.
- Set `XBOT_APPROVAL_MODE=on` only after the target and exact identity are verified. Matrix prompts use seeded ✅/❌ reactions; Telegram uses inline buttons with a plain-text fallback.
- Optional local CLI decisions: set `XBOT_APPROVAL_CLI_UID` to your OS UID. The CLI is a decision client only: it cannot deliver prompts and cannot decide tool requests.
- Keep `XBOT_APPROVAL_CLI_UID` empty if you only want Matrix/Telegram decisions. Approval prompts, decisions, and credentials never appear on X.

## 4. Configure the trigger, model, and media egress

- Start with `XBOT_TRIGGER_MODE=poll` and `XBOT_DRY_RUN=1`. For real-time adapter stream mode set `XBOT_TRIGGER_MODE=stream` plus `XBOT_APP_BEARER_TOKEN` and the subscribed user token; poll reconciliation still runs every `XBOT_STREAM_RECONCILE_INTERVAL` seconds.
- Previews and like candidate generation use `XBOT_LLM_BASE_URL`/`XBOT_LLM_MODEL` (or the `XBOT_LLM_FALLBACK_BASE_URL`/`XBOT_LLM_FALLBACK_MODEL` chain, then the gateway default model for previews). Live mention replies use the Hermes gateway agent model.
- Allow outbound HTTPS for `api.x.com:443` (API/OAuth/stream), `pbs.twimg.com:443` and `video.twimg.com:443` (media), your model endpoint, and your approval platform. If `ffmpeg` is available it extracts video/GIF frames per `XBOT_VIDEO_FRAMES`; without it, video frames are unavailable.
- In sandboxed/egress-proxied deployments, allow the resolved Python interpreter used by Hermes and keep the media host allowlist narrow. Never broaden media hosts or disable redirect revalidation.

## 5. Smoke-test ladder

Run these in order with dry run on:

```bash
python3 xbot_worker.py --once   # or xbot_watch_once from a Hermes chat
```

Also from Hermes:

1. `xbot_doctor` — configuration, auth mode, dry run, allowlist, trigger mode, caps, and approval/reaction readiness; no network.
2. `xbot_whoami` — verifies X credentials via `GET /2/users/me`.
3. `xbot_watch_once` — reads mentions, walks parent/quoted context, previews drafts, reports `est_cost_usd`; **mentions are billed even in dry run**.
4. `xbot_post_original` dry-run preview — verify length/URL/@mention checks; live requires dual-source `XBOT_ALLOW_ORIGINALS=1`, interval, daily cap, duplicate check.
5. If enabling read-only tools: first verify a normal reply with `XBOT_TOOL_APPROVAL_MODE=off`; then set it on with `platform_toolsets.x` limited to `x_search`/`web_search`/`web_extract` and test one Matrix/Telegram approval and one denial.
6. Flip `XBOT_DRY_RUN=0` only after reviewing previews, keep a small `XBOT_ALLOWLIST`, and restart the Hermes gateway. Confirm one real reply and check the logs for gate/approval decisions and no interim/notice text on X.

## 6. Rollback and upgrade practice

1. Before replacing the plugin, back up the current `~/.hermes/plugins/xbot` directory and `~/.hermes/.env` **outside** `~/.hermes/plugins` (for example `~/.hermes/plugin-backups/xbot.bak-<version>-<timestamp>` and `env.bak-<version>-<timestamp>`).
2. Install the new directory atomically (stage outside `plugins`, verify `plugin.yaml` version and `hermes plugins doctor`, then swap).
3. If something fails, restore the previous plugin directory and `.env`, run `hermes plugins doctor`, and restart the gateway. Do not delete `oauth2.json`, `state.json`, or the SQLite ledgers unless you intend to reset state; back them up separately if needed.
4. Do not leave backup plugin directories inside `~/.hermes/plugins`; duplicate `plugin.yaml` manifests can shadow the live plugin. Keep rollback copies outside the scanned plugins tree.
5. Disabling the plugin (`hermes plugins disable xbot`) plus gateway restart stops all xbot triggers; revoke X app access/tokens in the X console if credentials are compromised.
