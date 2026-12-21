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

4. Requirements: Python 3.11+, Hermes Agent `>=0.23.5`, and no third-party Python dependencies. Matrix/Telegram adapters must be connected in Hermes if you plan to use approvals. For opt-in read-only tools, Hermes owns provider credentials and search/extract backends and your deployment owns egress; see [Provider prerequisites and egress](#provider-prerequisites-and-egress-x_search-web_search-and-web_extract).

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

Legacy OAuth 1.0a variables are only for apps that already have them enabled; OAuth 1.0a is disabled for newly created apps (cutoff already in effect) and retires on 2027-03-31. New apps must use OAuth 2.0 (`XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET` + `python3 xbot_auth.py login`). xbot selects OAuth 2.0 automatically when a user token is present, so the other legacy variables are used for X API calls only when no OAuth 2.0 user token is available; `XBOT_CONSUMER_SECRET` remains the legacy webhook-header signing secret and is still read by `xbot_doctor` and `python3 xbot_webhook.py crc` until legacy support retires ([#17](https://github.com/bebopsam/xbot/issues/17)).

## 3. Configure operator identity and approval room

For approval-gated features (non-allowlisted/third-party mention replies, like proposals, operator replies, read-only tools):

- Pick **Matrix** or **Telegram** as the private approval surface and ensure the matching Hermes adapter is connected and running in-process.
- Set exact IDs, never display names or placeholders:
  - Matrix: `XBOT_APPROVAL_MATRIX_ROOM_ID` and `XBOT_APPROVAL_MATRIX_USER_ID` (configure the bot and operator in that room/DM).
  - Telegram: `XBOT_APPROVAL_TELEGRAM_CHAT_ID` and `XBOT_APPROVAL_TELEGRAM_USER_ID`.
- Set `XBOT_APPROVAL_MODE=on` only after the target and exact identity are verified. Matrix prompts use seeded ✅/❌ reactions; Telegram uses inline buttons with a plain-text fallback.
- Optional local CLI decisions: set `XBOT_APPROVAL_CLI_UID` to your OS UID. The CLI is a decision/recovery client only: `approve|deny` decide reply/like requests, `requeue` redrives an unexpired failed pre-decision delivery with audit, and it cannot deliver prompts or decide tool requests. Expired requests reject requeue; create a fresh request instead.
- Keep `XBOT_APPROVAL_CLI_UID` empty if you only want Matrix/Telegram decisions. Approval prompts, decisions, and credentials never appear on X.
- Configure designated owner metadata only with exact numeric IDs: `XBOT_OWNER_USER_IDS` (comma-separated IDs; handles-only config fails closed and never designates an owner) plus optional `XBOT_OWNER_HANDLES` for drift/impersonation warnings. Precedence is process env > profile `.env` > Hermes settings (explicit blank at a higher layer wins and fails closed). The gateway-verified author block informs response behavior only; allowlist, owner-thread, approval, and dispatch gates still run server-side on exact IDs. For bot-rooted owner-thread classification, set the exact bot `XBOT_USER_ID` (and `XBOT_BOT_USERNAME` when verifying handles; conflicts fail closed).

## 4. Configure the trigger, model, and media egress

- Start with `XBOT_TRIGGER_MODE=poll` and `XBOT_DRY_RUN=1`. For real-time adapter stream mode set `XBOT_TRIGGER_MODE=stream` plus `XBOT_APP_BEARER_TOKEN` and the subscribed user token; poll reconciliation still runs every `XBOT_STREAM_RECONCILE_INTERVAL` seconds and falls back to bounded recent-search pages when the mentions timeline returns no new mentions. Once verified with `XBOT_DRY_RUN=0` and a numeric `XBOT_USER_ID`, `XBOT_TRIGGER_MODE=auto` can reconcile missing mention/reply subscriptions itself (acquiring the `stream_leader:<account_id>` SQLite lease; bounded validated pagination) and still falls back to poll if the store is unavailable, auth/subscription setup fails; stream or subscription 401/403 drains in-flight work and arms a 300s auth cooldown.
- Previews and like candidate generation use `XBOT_LLM_BASE_URL`/`XBOT_LLM_MODEL` (or the `XBOT_LLM_FALLBACK_BASE_URL`/`XBOT_LLM_FALLBACK_MODEL` chain, then the gateway default model for previews). Live mention replies use the Hermes gateway agent model.
- Allow outbound HTTPS for `api.x.com:443` (API/OAuth/stream), `pbs.twimg.com:443` and `video.twimg.com:443` (media), your model endpoint, and your approval platform, and — only if you enable read-only tools — `api.x.ai` plus the xAI auth/OAuth host Hermes uses for `x_search`, and the selected Hermes search/extract provider endpoint or self-hosted URL for `web_search`/`web_extract` (see [Provider prerequisites and egress](#provider-prerequisites-and-egress-x_search-web_search-and-web_extract)). If `ffmpeg` is available it extracts video/GIF frames per `XBOT_VIDEO_FRAMES`; without it, video frames are unavailable.
- In sandboxed/egress-proxied deployments, allow the resolved Python interpreter used by Hermes and keep the media host allowlist narrow. Never broaden media hosts or disable redirect revalidation.

### Provider prerequisites and egress (`x_search`, `web_search`, and `web_extract`)

xbot's boundary: xbot allowlists tools, pauses every call for approval, and contains/bounds results. Hermes owns the tool implementations, provider credentials and configuration, and execution; your deployment owns egress. xbot stores no xAI, search-provider, or extraction-provider credentials and performs no reachability preflight. `xbot_doctor` is configuration-only (no network) and does **not** verify search/extract backend reachability or provider presence.

- **`x_search`.** Configure xAI credentials in Hermes with `hermes auth add xai-oauth` (SuperGrok / X Premium+ OAuth) or `XAI_API_KEY` in Hermes' environment. The tool uses xAI's Responses API server-side `x_search` tool. Allow egress to `api.x.ai` and the xAI auth/OAuth host Hermes uses.
- **`web_search`.** Basic approved schema only: `query` ≤500 characters, `limit` 1–10. It uses whatever search backend Hermes is configured with (`web.search_backend` per-capability override, the shared `web.backend` fallback, or as seen via `hermes tools`). Depending on the deployed Hermes version and configuration, supported backends include Firecrawl cloud or self-hosted, SearXNG, Brave, DDGS, Exa, Parallel, Tavily, Perplexity, Keenable, xAI, and OpenAI Native. Allow egress to the selected provider endpoint or self-hosted URL. xbot stores no search-provider credentials.
- **`web_extract`.** Basic approved schema only: 1–5 `http`/`https` URLs (each ≤2048 characters, no credentials or local/private-address hosts) with optional `char_limit` 2000–50000. It uses whatever extraction backend Hermes is configured with (`web.extract_backend` per-capability override, the shared `web.backend` fallback, or as seen via `hermes tools`). Depending on deployment this may be a hosted service, native fetch backend, or self-hosted deployment such as Firecrawl. Allow egress to the selected extract endpoint or self-hosted URL. xbot stores no extraction-provider credentials. Self-hosted extraction is still a server-side fetch: keep Hermes URL/SSRF checks enabled and network-isolate the extractor.
- **Non-secret verification.** Verify deployment egress policy plus safe Hermes config/tool visibility checks (`hermes tools`, `hermes auth` status and provider-name checks). Never print tokens, API keys, environment dumps, or credential values.
- **Failure behavior.** If a provider or the network is unavailable after approval, Hermes returns a bounded/redacted tool error to the model; posting and approval gates are never bypassed, the request is terminal, and it is not replayed. The model answers honestly from the supplied mention context and never promises a later check. Operators should distinguish approval denial/expiry/timeout (before execution; inspect `xbot_approval.py show`, the Matrix/Telegram decision, and the gateway log) from post-approval provider failure (bounded tool error/audit log, for example `tool_executed` `status=error` or `dispatch_failed`).

Operator checklist (keep `XBOT_TOOL_APPROVAL_MODE=off` until steps 1–3 pass):

1. Configure and verify the exact Matrix or Telegram approval target and set `XBOT_APPROVAL_MODE=on` while keeping `XBOT_TOOL_APPROVAL_MODE=off` and `platform_toolsets.x: []`.
2. Verify Hermes xAI and `web_search`/`web_extract` backend configuration (`web.search_backend`, `web.extract_backend`, `web.backend`) and tool visibility non-secretly (`hermes tools`, `hermes auth` status/provider names); never dump credentials or env.
3. Verify deployment egress to `api.x.ai` and the xAI auth/OAuth host Hermes uses, plus the selected search/extract provider endpoint or self-hosted URL. For self-hosted extraction, keep Hermes URL/SSRF checks enabled and restrict the extractor's network reach.
4. Set `XBOT_TOOL_APPROVAL_MODE=on` and set `platform_toolsets.x` to the Hermes **toolset names** plus `no_mcp` — `[web]` (`web_search` + `web_extract`), `[search]` (`web_search` only), and/or `[x_search]` (`x_search`), for example `platform_toolsets: {x: [web, x_search, no_mcp]}`. Individual tool names do not expose tools, and omitting `no_mcp` merges every enabled MCP server into the public X session (keep `known_plugin_toolsets.x` listing all plugin toolsets too). Restart the gateway after `.env` changes; remember `xbot_doctor` does not test reachability.
5. Test one controlled approval and one denial on an X mention turn. Verify the approval returns a bounded result and a grounded final reply ≤280 characters. Verify the denial makes no X post and runs no tool.

## 5. Smoke-test ladder

Run these in order with dry run on:

```bash
python3 xbot_worker.py --once   # or xbot_watch_once from a Hermes chat
```

Also from Hermes:

1. `xbot_doctor` — config and safety state (no network): auth mode, dry run, allowlist, requested/effective trigger mode with static fallback reason, canonical stream idle/read/reconcile values, caps, approval/reaction readiness, tool-approval readiness (best-effort hook visibility), and safe opt-out summary. In the gateway process it also includes the live adapter `runtime` snapshot (`attached`, `mode`, `stream_state`, `stream_backoff`, `fallback_reason`, `cooldown_active`); a separate CLI process reports `attached=false`, and runtime stream state/backoff/fallback reasons are also logged by the gateway.
2. `xbot_whoami` — verifies X credentials via `GET /2/users/me`.
3. `xbot_watch_once` — reads mentions, walks parent/quoted context, previews drafts, reports `est_cost_usd`; **mentions are billed even in dry run**.
4. `xbot_post_original` dry-run preview — verify length/URL/@mention checks; live requires dual-source `XBOT_ALLOW_ORIGINALS=1`, interval, daily cap, duplicate check.
5. If enabling read-only tools: complete the [provider prerequisites and egress checklist](#provider-prerequisites-and-egress-x_search-web_search-and-web_extract) (non-secret Hermes config/tool checks and egress; `xbot_doctor` does not verify reachability), verify a normal reply with `XBOT_TOOL_APPROVAL_MODE=off`, then set it on with `platform_toolsets.x` limited to the allowed Hermes toolset names plus `no_mcp` (for example `[web, x_search, no_mcp]`) and `known_plugin_toolsets.x` listing plugin toolsets, run `xbot_doctor` and check `tool_approval.session_catalog` and `tool_approval.readiness` (today expect `unknown` with `reason=hook_introspection_unavailable`; readiness is best-effort diagnostics, not pre-execution prevention), test one Matrix/Telegram approval and verify it returns one bounded result and a grounded final reply ≤280 characters, then test one denial and verify it makes no X post and runs no tool.
6. Flip `XBOT_DRY_RUN=0` only after reviewing previews, keep a small `XBOT_ALLOWLIST`, and restart the Hermes gateway. Confirm one real reply and check the logs for gate/approval decisions and no interim/notice text on X.
7. Long-form (`note_tweet`) verification: with `XBOT_DRY_RUN=1` and an allowlisted author, publish a fresh X Premium long-form post (>280 characters) that `@`-mentions the bot past the truncation point with a trailing link, then exercise the deployed ingestion path (stream/`auto` when configured, otherwise poll) and a direct `xbot_xapi.get_tweet()` lookup. Confirm the preview/draft prompt contains the complete `note_tweet.text` plus the trailing link and mention, that mention detection sees `note_tweet.entities.mentions`, and that a normal short post still uses `text`. Without X Premium/long-form access, rely on the offline `note_tweet` unit fixtures. For a live write check, confirm a `note_tweet`-only mention is rejected before any approval request or `POST /2/tweets` with a bounded `reply_not_summoned` preflight reason (no write, claim, or cap), while a base-text mention or verified quote of a bot post still proceeds; without live credentials rely on the offline summon-preflight tests.

## 6. Rollback and upgrade practice

1. Before replacing the plugin, back up the current `~/.hermes/plugins/xbot` directory and `~/.hermes/.env` **outside** `~/.hermes/plugins` (for example `~/.hermes/plugin-backups/xbot.bak-<version>-<timestamp>` and `env.bak-<version>-<timestamp>`).
2. Install the new directory atomically (stage outside `plugins`, verify `plugin.yaml` version and `hermes plugins doctor`, then swap).
3. If something fails, restore the previous plugin directory and `.env`, run `hermes plugins doctor`, and restart the gateway. Do not delete `oauth2.json` or `<state_dir>/xbot.sqlite3` unless you intend to reset state; use `python3 xbot_store.py backup --out <dir>` and `restore --backup-dir <dir>` for verified copies. For a deliberate downgrade after new writes (stop the gateway first): run `python3 xbot_store.py export-legacy --out <outside-state-dir>` (the command refuses any destination resolving inside state_dir so frozen pre-import `state.json`/`approvals.sqlite3`/`reactions.sqlite3` snapshots are never overwritten), verify exported hashes/row counts, back up the live `xbot.sqlite3`, then copy the verified exported legacy files from that outside directory into `<state_dir>` before starting the older plugin. Legacy files in `<state_dir>` remain read-only except during this explicit operator downgrade copy.
4. Do not leave backup plugin directories inside `~/.hermes/plugins`; duplicate `plugin.yaml` manifests can shadow the live plugin. Keep rollback copies outside the scanned plugins tree.
5. Disabling the plugin (`hermes plugins disable xbot`) plus gateway restart stops all xbot triggers; revoke X app access/tokens in the X console if credentials are compromised.
