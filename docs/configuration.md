# Configuration reference

Every environment knob is shown in `.env.example`; copy names into `~/.hermes/.env` (never commit values). Opt-in approval/reaction/tool/operator-reply settings also accept Hermes profile config under `plugins.entries.xbot.settings` using the camel/snake key shown below; **environment variables win over Hermes settings**, and malformed values fall back to the safe default. Core reply safety gates are environment-driven. Changing environment variables requires a gateway restart; changing Hermes settings applies to the next load/gateway start.

## Core, auth, and model

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_CLIENT_ID` | — | required for OAuth 2.0 | X app OAuth 2.0 client ID; keep secret out of git |
| `XBOT_CLIENT_SECRET` | — | required for OAuth 2.0 | X app OAuth 2.0 client secret |
| `XBOT_SCOPES` | — | `tweet.read tweet.write users.read offline.access` | Space-separated PKCE login scopes; quote the value in `.env` so `set -a; source ~/.hermes/.env` keeps the spaces in one value |
| `XBOT_REDIRECT_URI` | — | `http://127.0.0.1:8721/callback` | Must exactly match the X app callback URL; its port must match `XBOT_OAUTH2_PORT` |
| `XBOT_OAUTH2_PORT` | — | `8721` | Loopback port the `xbot_auth.py login` callback server binds; also the default redirect URI port when `XBOT_REDIRECT_URI` is unset |
| `XBOT_TOKEN_FILE` | — | `~/.hermes/xbot/oauth2.json` | Token store path (mode 600) |
| `XBOT_USER_ACCESS_TOKEN` | — | blank | Optional env fallback instead of token file |
| `XBOT_USER_REFRESH_TOKEN` | — | blank | Optional env refresh-token fallback |
| `XBOT_APP_BEARER_TOKEN` | — | blank | App-only bearer for Activity stream and webhook registration |
| `XBOT_CONSUMER_KEY`, `XBOT_CONSUMER_SECRET`, `XBOT_ACCESS_TOKEN`, `XBOT_ACCESS_SECRET` | — | blank | Legacy OAuth 1.0a user auth for existing apps (OAuth 1.0a is disabled for newly created apps; cutoff already in effect; retires 2027-03-31). X API calls stop using them once an OAuth 2.0 user token is present, but `XBOT_CONSUMER_SECRET` remains the legacy webhook-header (`X-Twitter-Webhooks-Signature`) signing secret and is still read by `xbot_doctor`/`xbot_webhook_crc`; migrate via `XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET` + `python3 xbot_auth.py login` + `XBOT_WEBHOOK_SECRET=<OAuth 2.0 client secret>`; removal tracked in [#17](https://github.com/bebopsam/xbot/issues/17) |
| `XBOT_WEBHOOK_SECRET` | — | blank | Webhook HMAC secret for OAuth 2.0-header deliveries (`X-Twitter-Webhooks-Signature-OAuth2`): set to the OAuth 2.0 client secret. Legacy-header deliveries (`X-Twitter-Webhooks-Signature`) use `XBOT_CONSUMER_SECRET` directly; blank `XBOT_WEBHOOK_SECRET` has no cross-header fallback (`xbot_webhook_crc` does fall back to `XBOT_CONSUMER_SECRET` when blank) |
| `XBOT_USER_ID` | — | blank | Bot numeric ID; fetched via `/users/me` when blank |
| `XBOT_BOT_USERNAME` | — | blank | Bot handle; blank disables stream/webhook self-mention guard |
| `XBOT_DRY_RUN` | — | `1` | `1` refuses all writes; read from both `.env` and process env; either `1` forces dry run; restart after changing |
| `XBOT_ALLOWLIST` | — | empty (hard stop) | Comma-separated handles allowed to receive auto-replies; parent author is context only |
| `XBOT_ALLOW_URLS` | — | `0` | `0` strips URLs from replies; URLs cost more on X |
| `XBOT_STATE_DIR` | — | `<profile home>/xbot` | Profile-scoped state directory override (standalone `~/.hermes/xbot`); never share across profiles |
| `XBOT_HTTP_TIMEOUT` | — | `20` | X API HTTP timeout (seconds) |
| `XBOT_API_BASE` | — | `https://api.x.com/2` | X API base URL override for tests/advanced deployments |
| `XBOT_LLM_BASE_URL`, `XBOT_LLM_MODEL` | — | blank (gateway fallback) | OpenAI-compatible endpoint/model used by previews and like candidate generation; if unset, the gateway model is used for previews |
| `XBOT_LLM_API_KEY`, `XBOT_LLM_API_KEY_ENV` | — | blank | Literal key or name of injected env var holding the key |
| `XBOT_LLM_TIMEOUT` | — | `60` | Model request timeout (seconds) |
| `XBOT_SYSTEM_PROMPT` | — | blank | Optional persona/system prompt for preview drafts |
| `XBOT_LLM_FALLBACK_BASE_URL`, `XBOT_LLM_FALLBACK_MODEL`, `XBOT_LLM_FALLBACK_API_KEY`, `XBOT_LLM_FALLBACK_API_KEY_ENV` | — | blank | Fallback endpoint/model/key when the primary preview/reaction model fails |

## Triggers and media

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_TRIGGER_MODE` | — | `poll` | `poll` or `stream`; unknown values and missing stream credentials fall back to poll |
| `XBOT_POLL_INTERVAL` | — | `45` | Seconds between polls (minimum 15) |
| `XBOT_STREAM_RECONCILE_INTERVAL` | — | `300` | Stream reconciliation poll interval in seconds (minimum 30) |
| `XBOT_PARENT_DEPTH` | — | `3` | Parent posts walked for reply/like context (0-5 nearest first) |
| `XBOT_MAX_IMAGES` | — | `4` | Image attachments passed to the agent/vision model (0-6); video/GIF frames count toward this budget |
| `XBOT_VIDEO_FRAMES` | — | `3` | Frames extracted per video/GIF attachment with `ffmpeg` (0-6) |

## Allowlists and caps

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_MAX_REPLIES_PER_RUN` | — | `3` | Maximum replies per poll/cycle batch |
| `XBOT_MAX_DAILY_REPLIES` | — | `20` | Maximum replies per UTC day, enforced on every trigger path |
| `XBOT_MAX_REPLIES_PER_USER_DAY` | — | `1` | Maximum replies per allowlisted user per UTC day |
| `XBOT_ALLOW_ORIGINALS` | — | `0` | `1` arms `xbot_post_original` only when both process env and `.env` explicitly allow it (and `XBOT_DRY_RUN=0`) |
| `XBOT_MAX_ORIGINALS_DAILY` | — | `20` | Original posts per UTC day |
| `XBOT_MIN_ORIGINAL_INTERVAL` | — | `3600` | Minimum seconds between original posts |

## Approvals and overrides

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_APPROVAL_MODE` | `approval_mode` | `off` | `on` enables the shared approval broker for non-allowlisted/third-party mentions, likes, operator replies, and tool calls; empty allowlist remains a hard stop |
| `XBOT_APPROVAL_TTL_SECONDS` | `approval_ttl_seconds` | `3600` | Pending reply/like approval lifetime |
| `XBOT_APPROVAL_MAX_PENDING` | `approval_max_pending` | `20` | Bounded pending queue |
| `XBOT_APPROVAL_DISPATCH_TTL_SECONDS` | `approval_dispatch_ttl_seconds` | `300` | Approved-but-undispatched request lifetime before terminal expiry |
| `XBOT_APPROVAL_AUDIT_MAX` | `approval_audit_max` | `1000` | Bounded audit rows retained |
| `XBOT_APPROVAL_DELIVERY_TIMEOUT_SECONDS` | `approval_delivery_timeout_seconds` | `15` | Prompt delivery timeout per surface |
| `XBOT_APPROVAL_POLL_SECONDS` | `approval_poll_seconds` | `5` | Gateway approval runtime polling interval |
| `XBOT_APPROVAL_MATRIX_ROOM_ID` | `approval_matrix_room_id` | blank | Exact Matrix room/DM ID for prompts and decisions |
| `XBOT_APPROVAL_MATRIX_USER_ID` | `approval_matrix_user_id` | blank | Exact Matrix operator MXID; never display names |
| `XBOT_APPROVAL_TELEGRAM_CHAT_ID` | `approval_telegram_chat_id` | blank | Exact Telegram chat ID for prompts/decisions |
| `XBOT_APPROVAL_TELEGRAM_USER_ID` | `approval_telegram_user_id` | blank | Exact Telegram numeric user ID |
| `XBOT_APPROVAL_CLI_UID` | `approval_cli_uid` | blank | Optional local OS UID for `xbot_approval.py approve|deny` on reply/like requests only; cannot deliver prompts or decide tool requests |

## Reactions and likes

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_LIKE_MODE` | `like_mode` | `off` | `off`, `propose` (approval broker), or `auto` (deterministic policy; separate X policy approval required) |
| `XBOT_ALLOW_LIKES` | `allow_likes` | `0` | Must be explicitly allowed in both process env and `.env`, with `XBOT_DRY_RUN=0`, for live likes/undo |
| `XBOT_LIKE_RUBRIC_PATH` | `like_rubric_path` | blank | Optional rubric override; blank uses bundled `reaction_rubric.yaml` |
| `XBOT_LIKE_ALLOWED_AUTHORS` | `like_allowed_authors` | blank (fail closed) | Comma-separated handles eligible for likes; separate from `XBOT_ALLOWLIST` |
| `XBOT_LIKE_ALLOWED_TOPICS` | `like_allowed_topics` | blank (fail closed) | Whole-token keyword prefilter; explicit `*` skips only the keyword prefilter so rubric/SOUL + thread/media context decide |
| `XBOT_LIKE_OPTOUT_AUTHORS` | `like_optout_authors` | blank | Permanently opted-out handles |
| `XBOT_LIKE_OPTOUT_TWEET_IDS` | `like_optout_tweet_ids` | blank | Permanently opted-out tweet IDs |
| `XBOT_LIKE_CONFIDENCE_THRESHOLD` | `like_confidence_threshold` | blank (rubric) | Override confidence threshold (0..1) |
| `XBOT_LIKE_RISK_THRESHOLD` | `like_risk_threshold` | blank (rubric) | Override risk threshold (0..1) |
| `XBOT_LIKE_MAX_PER_RUN` | `like_max_per_run` | `1` | Accepted like evaluations per Hermes turn/task run (0 disables; direct calls without run context are separate runs) |
| `XBOT_LIKE_MAX_DAILY` | `like_max_daily` | `10` | Likes per UTC day (0 disables) |
| `XBOT_LIKE_MAX_PER_USER_DAY` | `like_max_per_user_day` | `1` | Likes per author per UTC day (0 disables) |
| `XBOT_LIKE_COOLDOWN_SECONDS` | `like_cooldown_seconds` | `3600` | Minimum seconds between like claims |
| `XBOT_LIKE_UNDO_WINDOW_SECONDS` | `like_undo_window_seconds` | `86400` | Window for `xbot_like(action="undo")`; undo also requires allow-likes and dry-run off |
| `XBOT_LIKE_AUDIT_MAX` | `like_audit_max` | `1000` | Bounded like audit rows |
| `XBOT_LIKE_ON_MENTION` | `like_on_mention` | `0` (off) | Opt-in mention-triggered like proposal evaluation; requires `propose` mode + approval target; never likes without approval |

## Read-only tools

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_TOOL_APPROVAL_MODE` | `tool_approval_mode` | `off` | `on` allows only `x_search`, basic `web_search`, and `web_extract` through per-call one-shot approval (plus read-only `tool_search`/`tool_describe` discovery); off blocks all X tools |
| `XBOT_TOOL_APPROVAL_TTL_SECONDS` | `tool_approval_ttl_seconds` | `300` | Pending tool approval lifetime (1-3600) |
| `XBOT_TOOL_APPROVAL_MAX_ARGS_CHARS` | `tool_approval_max_args_chars` | `1000` | Redacted argument display cap in prompts (200-2000) |
| `XBOT_TOOL_APPROVAL_MAX_CONTEXT_CHARS` | `tool_approval_max_context_chars` | `1000` | Untrusted tweet/thread context cap in prompts (200-2000) |
| `XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS` | `tool_approval_max_result_chars` | `8000` | Bounded untrusted tool output returned to model (1000-20000) |

## Operator-directed replies

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_ALLOW_OPERATOR_REPLIES` | `allow_operator_replies` | `0` (off) | `1` enables `xbot_reply` in `xbot_reactor`; requires approval mode on with exact Matrix/Telegram target |
| `XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS` | `operator_reply_cooldown_seconds` | `0` | Minimum seconds between operator-directed replies (0 disables; max 86400); checked at request creation and execution |

## State and files

The target single profile-scoped ledger and migration/backup contract are in [`ADR-0003-storage-queue-and-go-boundary.md`](ADR-0003-storage-queue-and-go-boundary.md). Current paths remain authoritative until implementation.

| Path or var | Notes |
|---|---|
| `XBOT_STATE_DIR` | Overrides default `<profile home>/xbot` (or standalone `~/.hermes/xbot`) |
| `state.json` | Cursor, replied ids, counters, originals/direct-reply state; profile-scoped |
| `approvals.sqlite3` | Shared approval broker (mode 600); bounded pending, dedupe, audit; no credentials |
| `reactions.sqlite3` | Like claims/opt-outs/audit ledger (mode 600); atomic per-tweet claims |
| `<profile home>/xbot/media/<tweet_id>/` | Adapter-downloaded media cache (profile-scoped, up to 25 MiB/item); no automatic pruning |
| `oauth2.json` (or `XBOT_TOKEN_FILE`) | OAuth 2.0 user token store (mode 600); treat like a password |
