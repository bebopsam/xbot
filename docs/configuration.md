# Configuration reference

Every environment knob is shown in `.env.example`; copy names into `~/.hermes/.env` (never commit values). Opt-in approval/reaction/tool/operator-reply settings also accept Hermes profile config under `plugins.entries.xbot.settings` using the camel/snake key shown below; **environment variables win over Hermes settings**, and malformed values fall back to the safe default. Core reply safety gates are environment-driven. `XBOT_OPTOUT_KEYWORDS` is the explicit exception: it is read only from the process environment at call time, never from `.env`, Hermes settings, state, or the ledger (an `.env` entry only works when a launcher, sandbox, or service manager such as systemd injects it into the process environment). Changing environment variables requires a gateway restart; changing Hermes settings applies to the next load/gateway start.

## Core, auth, and model

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_CLIENT_ID` | — | required for OAuth 2.0 | X app OAuth 2.0 client ID; keep secret out of git |
| `XBOT_CLIENT_SECRET` | — | required for OAuth 2.0 | X app OAuth 2.0 client secret |
| `XBOT_OAUTH_SEED` | — | blank | Optional OAuth 2.0 token lineage seed folded into the token record fingerprint; changing it (or `XBOT_CLIENT_ID`/`XBOT_USER_ID`) quarantines the old token file and requires `xbot_auth.py login` again |
| `XBOT_SCOPES` | — | `tweet.read tweet.write users.read offline.access` | Space-separated PKCE login scopes; quote the value in `.env` so `set -a; source ~/.hermes/.env` keeps the spaces in one value |
| `XBOT_REDIRECT_URI` | — | `http://127.0.0.1:8721/callback` | Must exactly match the X app callback URL; its port must match `XBOT_OAUTH2_PORT` |
| `XBOT_OAUTH2_PORT` | — | `8721` | Loopback port the `xbot_auth.py login` callback server binds; also the default redirect URI port when `XBOT_REDIRECT_URI` is unset |
| `XBOT_TOKEN_FILE` | — | `~/.hermes/xbot/oauth2.json` | Token store path (mode 600) |
| `XBOT_USER_ACCESS_TOKEN` | — | blank | Optional env fallback instead of token file |
| `XBOT_USER_REFRESH_TOKEN` | — | blank | Optional env refresh-token fallback |
| `XBOT_APP_BEARER_TOKEN` | — | blank | App-only bearer for Activity stream and webhook registration |
| `XBOT_CONSUMER_KEY`, `XBOT_CONSUMER_SECRET`, `XBOT_ACCESS_TOKEN`, `XBOT_ACCESS_SECRET` | — | blank | Legacy OAuth 1.0a user auth for existing apps (OAuth 1.0a is disabled for newly created apps; cutoff already in effect; retires 2027-03-31). X API calls stop using them once an OAuth 2.0 user token is present, but `XBOT_CONSUMER_SECRET` remains the legacy webhook-header (`X-Twitter-Webhooks-Signature`) signing secret and is still read by `xbot_doctor` and `python3 xbot_webhook.py crc`; migrate via `XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET` + `python3 xbot_auth.py login` + `XBOT_WEBHOOK_SECRET=<OAuth 2.0 client secret>`; removal tracked in [#17](https://github.com/bebopsam/xbot/issues/17) |
| `XBOT_WEBHOOK_SECRET` | — | blank | Webhook HMAC secret for OAuth 2.0-header deliveries (`X-Twitter-Webhooks-Signature-OAuth2`): set to the OAuth 2.0 client secret. Legacy-header deliveries (`X-Twitter-Webhooks-Signature`) use `XBOT_CONSUMER_SECRET` directly; blank `XBOT_WEBHOOK_SECRET` has no cross-header fallback (the local `python3 xbot_webhook.py crc` CLI does fall back to `XBOT_CONSUMER_SECRET` when blank) |
| `XBOT_USER_ID` | — | blank | Bot numeric ID; poll/stream paths fetch via `/users/me` when blank and cache the resolved id in the profile store. The reply summon preflight (write authorization) reuses that resolved/cached id, so a blank env still authorizes a base-text mention or bot-post quote; if no numeric id can be resolved, the preflight fails closed as `summon_check_failed`. Bot-rooted owner-thread classification (`xbot_reply` and mention replies) requires the exact resolved numeric ID and fails closed when it cannot be resolved |
| `XBOT_BOT_USERNAME` | — | blank | Bot handle (lowercase, no `@`); blank disables the handle-based self-mention guard (the numeric `XBOT_USER_ID` self-guard still applies when configured) and allows id-only bot-rooted verification; when set it must match the root handle for bot-rooted classification (mismatch fails closed) |
| `XBOT_DRY_RUN` | — | `1` | `1` refuses all writes; read from both `.env` and process env; either `1` forces dry run; restart after changing |
| `XBOT_ALLOWLIST` | — | empty (hard stop) | Comma-separated numeric X user IDs and/or `@handle`/`handle` entries allowed to receive auto-replies. Numeric `author_id` is the sole admission/dedupe/cap/claim/audit/approval/dispatch authority; handles are convenience input resolved at load through `GET /2/users/by/username/:username` (requires `users.read`; `$0.01` per lookup) and cached 24h in the profile store with `addedBy`, source, and resolution timestamp (immediate restarts reuse the cached ID; at most one refresh per handle/day). Unresolved/malformed/429/timeout/withheld handles fail closed and are never compared as strings; a refreshed lookup returning a different numeric ID fails closed as `identity_conflict` and requires explicit `clear_allowlist_resolution` before rebinding. Allowlist generation increments monotonically on ID-set changes/revocations and is checked inside claim transactions and immediately before POST; revocations persist as tombstones until explicitly cleared, and cached handle resolutions refresh after 24h or on observed owner-handle drift. Approved non-allowlisted mentions require a verified dispatching approval binding numeric author/tweet/conversation/generation/override scope. Parent author is context only |
| `XBOT_ALLOW_URLS` | — | `0` | `0` strips URLs/bare domains from replies; URLs weigh 23 on X |
| `XBOT_REPLY_SIGNATURE` | — | blank | Optional automated reply signature appended once to final replies; ≤60 weighted / ≤120 raw chars; rejects URLs/bare domains/@handles, control/bidi, secret-looking, and exact `NO_REPLY` values fail-safe |
| `XBOT_STATE_DIR` | — | `<profile home>/xbot` | Profile-scoped state directory override (standalone `~/.hermes/xbot`); never share across profiles; does not relocate the media cache (`<profile home>/xbot/media`) |
| `XBOT_HTTP_TIMEOUT` | — | `20` | X API HTTP timeout (seconds) |
| `XBOT_API_BASE` | — | `https://api.x.com/2` | X API base URL override for tests/advanced deployments |
| `XBOT_LLM_BASE_URL`, `XBOT_LLM_MODEL` | — | blank (gateway fallback) | OpenAI-compatible endpoint/model used by previews and like candidate generation; if unset, the gateway model is used for previews |
| `XBOT_LLM_API_KEY`, `XBOT_LLM_API_KEY_ENV` | — | blank | Literal key or name of injected env var holding the key |
| `XBOT_LLM_TIMEOUT` | — | `60` | Model request timeout (seconds) |
| `XBOT_SYSTEM_PROMPT` | — | blank | Optional persona/system prompt for preview drafts; mandatory author-safety, provenance, retrieval, no-reversal, public-setting, grounding, uncertainty/abstention, thread-consistency, and anti-sycophancy rules are appended, so it cannot remove them |
| `XBOT_LLM_FALLBACK_BASE_URL`, `XBOT_LLM_FALLBACK_MODEL`, `XBOT_LLM_FALLBACK_API_KEY`, `XBOT_LLM_FALLBACK_API_KEY_ENV` | — | blank | Fallback endpoint/model/key when the primary preview/reaction model fails |

## Triggers and media

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_TRIGGER_MODE` | — | `poll` | `poll`, `stream`, or `auto`; unknown values, missing stream credentials, an unavailable profile store, and failed auto subscription setup fall back to poll; stream/subscription 401/403 drains in-flight work and arms a 300s auth cooldown |
| `XBOT_POLL_INTERVAL` | — | `45` | Seconds between polls (minimum 15) |
| `XBOT_POLL_MAX_PAGES` | `poll_max_pages` | `5` | Maximum mention poll pages followed per poll (clamp 1..10); cap truncation reports `poll_page_cap_reached` and does not advance the cursor |
| `XBOT_POLL_PAGE_SIZE` | `poll_page_size` | `100` | Mentions requested per poll page (clamp 5..100); `max_run` still limits processed mentions per run |
| `XBOT_STREAM_RECONCILE_INTERVAL` | — | `300` | Stream reconciliation poll interval in seconds (minimum 30) |
| `XBOT_STREAM_IDLE_TIMEOUT` | — | `25` | Stream idle/read watchdog in seconds before reconnecting |
| `XBOT_STREAM_READ_TIMEOUT` | — | `90` | Stream socket read timeout in seconds (effective timeout is min of read and idle watchdog) |
| `XBOT_PARENT_DEPTH` | — | `3` | Parent posts walked for reply/like context (0-5 nearest first) |
| `XBOT_MAX_IMAGES` | — | `4` | Image attachments passed to the agent/vision model (0-6); video/GIF frames count toward this budget |
| `XBOT_VIDEO_FRAMES` | — | `3` | Frames extracted per video/GIF attachment with `ffmpeg` (0-6) |

`XBOT_TRIGGER_MODE=auto` mutates Activity subscriptions only when `XBOT_DRY_RUN=0`, the profile SQLite store is writable (`store_unavailable` otherwise), auth is valid, an OAuth 2.0 user token and app bearer exist, and `XBOT_USER_ID` is numeric. It acquires the profile-scoped `stream_leader:<account_id>` SQLite store lease before listing (a busy lease reports `stream_leader_busy` without mutating), lists across bounded pages (`max_results=1000`, `pagination_token`, at most 100 pages, validating `meta.total_subscriptions`/`next_token`), creates at most missing exact `post.mention.create`/`post.reply.create` entries for the bot user (no deletion, no unknown types), and fails closed on malformed/error-shaped/unrecognized/truncated/inconsistent/repeated-token list responses before any create. Stream or subscription 401/403 arms a 300s process-local auth cooldown for subsequent connects.

### Media cache pruning (default off)

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_MEDIA_CACHE_MAX_AGE_SECONDS` | `media_cache_max_age_seconds` | `0` | Remove cache units older than this many seconds (0 disables; max `31536000`) |
| `XBOT_MEDIA_CACHE_MAX_BYTES` | `media_cache_max_bytes` | `0` | Cap total cached bytes, removing oldest units first (0 disables; max `10737418240`, 10 GiB) |
| `XBOT_MEDIA_CACHE_MAX_ITEMS` | `media_cache_max_items` | `0` | Cap top-level cached units (tweet directories or loose files), oldest first (0 disables; max `100000`) |

Set any limit above `0` to enable adapter housekeeping via `asyncio.to_thread` after connect and at the end of each poll/reconciliation cycle. Limits are clamped to the documented ranges. Manual cleanup: `python3 xbot_media.py prune --json [--profile-home PATH] [--max-age-seconds N] [--max-bytes N] [--max-items N] [--grace-seconds N]`; `--profile-home` reads that profile's `config.yaml` settings only, process `XBOT_MEDIA_CACHE_*` env vars still take precedence over profile settings, and CLI flags win over both. Pruning respects a 300-second grace window, uses dirfd-relative no-follow traversal, and skips unsafe entries.

### Durable ingress queue

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_INGRESS_MAX_PAYLOAD_BYTES` | `ingress_max_payload_bytes` | `262144` | Maximum serialized payload bytes per event (1024..1048576) |
| `XBOT_INGRESS_MAX_ATTEMPTS` | `ingress_max_attempts` | `5` | Attempts before a retryable pre-dispatch failure dead-letters (1..100) |
| `XBOT_INGRESS_CLAIM_LEASE_SECONDS` | `ingress_claim_lease_seconds` | `120` | Queue claim lease duration; renewed through dispatch/completion |
| `XBOT_INGRESS_RETRY_BASE_SECONDS` / `XBOT_INGRESS_RETRY_MAX_SECONDS` | `ingress_retry_base_seconds` / `ingress_retry_max_seconds` | `5` / `300` | Exponential pre-dispatch retry backoff bounds |
| `XBOT_INGRESS_RETENTION_SECONDS` | `ingress_retention_seconds` | `604800` | Terminal completed/skipped row retention; pending/leased rows are never pruned |
| `XBOT_INGRESS_DEAD_LETTER_RETENTION_SECONDS` | `ingress_dead_letter_retention_seconds` | `2592000` | Dead-letter row retention |
| `XBOT_INGRESS_RETENTION_MAX_ROWS` / `XBOT_INGRESS_AUDIT_MAX` | `ingress_retention_max_rows` / `ingress_audit_max` | `1000` / `5000` | Bounded terminal ingress rows and audit rows |
| `XBOT_INGRESS_STREAM_LEASE_SECONDS` | `ingress_stream_lease_seconds` | `300` | Single stream consumer leader lease TTL; renewed at half TTL. Longer TTL tolerates slow turns but delays failover after an unclean leader exit |
| `XBOT_INGRESS_METRICS_INTERVAL_SECONDS` | `ingress_metrics_interval_seconds` | `60` | Expired-lease recovery, retention prune, and metrics interval |
| `XBOT_INGRESS_MAX_PENDING` | `ingress_max_pending` | `10000` | Maximum pending plus leased rows before queue-full rejection |

The queue lives in `ingress_events` inside `<state_dir>/xbot.sqlite3`; `python3 xbot_ingress.py metrics` reports depth/lag/counters and `prune` removes only expired terminal rows.

### Shared X rate limits and writer lease

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_X_RATE_LIMIT_SAFETY_MARGIN` | `x_rate_limit_safety_margin` | `1.0` | Multiplier applied to documented X ceilings, clamped 0.1-1.0; may only lower capacity |
| `XBOT_X_RATE_LIMIT_WRITER_TTL_SECONDS` | `x_rate_limit_writer_ttl_seconds` | `60` | Single outbound writer lease TTL (40-300s, at least 2x HTTP timeout plus grace) |
| `XBOT_X_RATE_LIMIT_MAX_BACKOFF_SECONDS` | `x_rate_limit_max_backoff_seconds` | `86400` | Maximum Retry-After/backoff pause clamp (24h) |
| `XBOT_X_RATE_LIMIT_AUDIT_MAX` | `x_rate_limit_audit_max` | `1000` | Bounded redacted rate-limit audit rows |
| `XBOT_X_RATE_LIMIT_GET_RETRIES` | `x_rate_limit_get_retries` | `0` | Optional bounded GET retries after 5xx/transport failure, max 2; writes never retry |

Every non-exempt X API call reserves/observes profile-scoped token buckets (`x_rate_buckets`, `x_rate_reservations`, bounded `x_rate_audit`) in `<state_dir>/xbot.sqlite3` (migration 4). Writes require one fenced `x_writer:<account>:<post|like>` lease. Only long-lived `GET /2/activity/stream` is exempt; subscription/webhook management endpoints use documented app buckets. Unknown endpoints, stale writer fences, and unavailable stores fail closed before HTTP; 429 headers/body/Retry-After pauses are conservative and clamped; `usage_capped`/402 are terminal.

### Documented X API ceilings vs operator preferences

Three different layers are easy to conflate; only the first is imposed by X.

**Hard X API ceilings** (enforced by X; `XBOT_X_RATE_LIMIT_SAFETY_MARGIN` can only lower local capacity within 0.1-1.0, never raise it):

| Operation | Documented ceiling |
|---|---:|
| Posts | 100 per 15 minutes per user |
| Posts (app-wide) | 10,000 per 24 hours per app |
| Likes/unlikes | 50 per 15 minutes per user |
| Like/unlike requests | 1,000 per 24 hours per user |
| Mention reads | 300 per 15 minutes per user |

**Plugin-configurable defaults** are conservative local caps shipped in this repository and can be changed with the documented env vars or Hermes settings unless a setting is marked process-env-only. Examples of defaults: `XBOT_MAX_REPLIES_PER_RUN=3`, `XBOT_MAX_DAILY_REPLIES=20`, `XBOT_MAX_REPLIES_PER_USER_DAY=1`, `XBOT_LIKE_MAX_PER_RUN=1`, `XBOT_LIKE_MAX_DAILY=10`, `XBOT_LIKE_MAX_PER_USER_DAY=1`, `XBOT_LIKE_COOLDOWN_SECONDS=3600`, `XBOT_APPROVAL_MAX_PENDING=20`, `XBOT_PARENT_DEPTH=3`, `XBOT_MAX_IMAGES=4`, and `XBOT_VIDEO_FRAMES=3`.

**Example deployment operator policy tuning** (example preferences only — **not** X API requirements and **not** baked defaults; an operator chooses and sets these explicitly): replies 1,000/day and 1,000 per user/day, 50 replies per run, likes 500/day, like cooldown 60s, 100 pending approvals, context depth 5, and 6 images/frames. These are still bounded by the hard X ceilings above and by allowlist/approval/opt-out/moderation policy; raising a local config cap never raises an X ceiling.

Two caveats when tuning for a single-operator pilot:

- **Per-user fairness is effectively disabled when the per-user daily cap equals the global daily cap** (for example both at 1,000): one author can consume the entire daily allowance. Keep the per-user cap below the global cap if you want per-author fairness.
- **Mention-read burst lag:** mention reads share the 300/15-minute per-user ceiling, so polling, pagination, and backlog bursts can hit `rate_limited` and delay ingestion even when reply caps are high. Local caps bound what xbot will do; they do not guarantee throughput or eliminate upstream burst limits.

### Durable outbound actions and reconciliation

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_OUTBOUND_RECONCILE_MAX_ACTIONS` | `outbound_reconcile_max_actions` | `5` | Maximum `unknown` outbound actions reconciled per bounded read-only sweep |
| `XBOT_OUTBOUND_RECONCILE_MAX_PAGES` | `outbound_reconcile_max_pages` | `5` | Maximum official X read pages per reconciliation proof |
| `XBOT_OUTBOUND_RECONCILE_BASE_BACKOFF_SECONDS` | `outbound_reconcile_base_backoff_seconds` | `60` | Base backoff before an unresolved `unknown` action is re-read |
| `XBOT_OUTBOUND_RECONCILE_MAX_BACKOFF_SECONDS` | `outbound_reconcile_max_backoff_seconds` | `3600` | Maximum reconciliation backoff |

Approved mentions, operator direct replies, and operator like/undo actions use profile-scoped `outbound_actions` and `outbound_action_events` rows in `<state_dir>/xbot.sqlite3` (migration 5); durable pre-send retry attempts/next-attempt time use migration 8 `approval_requests.presend_attempts`/`presend_next_attempt_at`. One action is bound per approval request (`request_id` unique) or undo claim key, with canonical scope/args hashes and dispatch/reconcile leases. `unknown` is write-terminal: dispatchers and CLI never retry it; only bounded read-only official X evidence (complete pagination, no errors/withheld data, required `like.read`/`like.write` scopes) may resolve it to `posted`/`failed`, otherwise it stays `unknown` with no public notice. Transient read-only pre-send lookup/owner-check failures while `outbound_actions.write_started_at` is null (no X write/POST attempted; the reply claim's `send_started` is not the boundary) may CAS-return the same approved request/action to `approved` for bounded retry (2 in-dispatch attempts, 3 durable dispatch attempts max independent of audit pruning, 5s→60s backoff, dispatch-TTL bound, released unsent claim/counters, dispatch lease renewed across retry backoff, `pre_send_deferred`/`dispatch_deferred` audit); exhaustion or TTL expiry is terminal `dispatch_failed`. Deterministic gate failures stay terminal `gate_rejected`; post-write failures/timeouts stay terminal/`unknown` with no replay, and `approval-deferred` suppression is derived from active approved deferred request state so terminal states cannot swallow a later direct send.

## Allowlists and caps

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_MAX_REPLIES_PER_RUN` | — | `3` | Maximum replies per poll/cycle batch |
| `XBOT_MAX_DAILY_REPLIES` | — | `20` | Maximum replies per UTC day, enforced on every trigger path |
| `XBOT_MAX_REPLIES_PER_USER_DAY` | — | `1` | Maximum replies per allowlisted user per UTC day |
| `XBOT_ALLOW_ORIGINALS` | — | `0` | `1` arms `xbot_post_original` only when both process env and `.env` explicitly allow it (and `XBOT_DRY_RUN=0`) |
| `XBOT_MAX_ORIGINALS_DAILY` | — | `20` | Original posts per UTC day |
| `XBOT_MIN_ORIGINAL_INTERVAL` | — | `3600` | Minimum seconds between original posts |

## Designated owner identity

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_OWNER_USER_IDS` | `owner_user_ids` | blank (fail closed) | Comma-separated exact numeric X user IDs of the designated owner/operator; only these IDs set `is_designated_owner: true` in trusted model context. Malformed/Unicode-digit entries are ignored; handles-only config never designates an owner |
| `XBOT_OWNER_HANDLES` | `owner_handles` | blank | Comma-separated expected owner handles for drift warnings only: a configured owner ID whose handle differs gets `owner_handle_drift`; a non-owner ID whose handle matches an expected handle gets `handle_match_without_owner_user_id`. Display names and tweet claims never affect warnings or role. Owner identity precedence is process env > profile `.env` > Hermes settings (explicit blank in process env or profile `.env` wins and fails closed) |

Gateway-supplied context carries a delimited `[Gateway-verified X author]` block with handle, numeric user ID, sanitized display name, role (`designated_owner`/`allowlisted`/`third_party`), owner-drift warnings, and approval override; gates still run server-side on exact IDs.

## Approvals and overrides

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_APPROVAL_MODE` | `approval_mode` | `off` | `on` enables the shared approval broker for non-allowlisted/third-party mentions, likes, operator replies, and tool calls; empty allowlist remains a hard stop |
| `XBOT_REPLY_OUTCOME_NOTICE` | `reply_outcome_notice` | `off` | `on` sends [best-effort confirmed mention-reply notices](features.md#confirmed-reply-outcome-notices-opt-in) to the configured Matrix target, otherwise Telegram; independent of approval mode |
| `XBOT_APPROVAL_TTL_SECONDS` | `approval_ttl_seconds` | `3600` | Pending reply/like approval lifetime |
| `XBOT_APPROVAL_MAX_PENDING` | `approval_max_pending` | `20` | Bounded pending queue |
| `XBOT_APPROVAL_DISPATCH_TTL_SECONDS` | `approval_dispatch_ttl_seconds` | `300` | Approved-but-undispatched request lifetime before terminal expiry; also bounds transient pre-send deferred retries (max 3 dispatch attempts, 5s→60s backoff) |
| `XBOT_APPROVAL_AUDIT_MAX` | `approval_audit_max` | `1000` | Bounded audit rows retained |
| `XBOT_APPROVAL_DELIVERY_TIMEOUT_SECONDS` | `approval_delivery_timeout_seconds` | `15` | Prompt delivery timeout per surface |
| `XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS` | `approval_delivery_max_attempts` | `3` | Attempts for retryable pre-decision prompt delivery (1..10); X dispatch is never replayed |
| `XBOT_APPROVAL_DELIVERY_RETRY_SECONDS` | `approval_delivery_retry_seconds` | `30` | Base backoff for retryable prompt delivery failures; exponential per attempt, cap 3600s |
| `XBOT_APPROVAL_POLL_SECONDS` | `approval_poll_seconds` | `5` | Gateway approval runtime polling interval |
| `XBOT_APPROVAL_MATRIX_ROOM_ID` | `approval_matrix_room_id` | blank | Exact Matrix room/DM ID for prompts and decisions |
| `XBOT_APPROVAL_MATRIX_USER_ID` | `approval_matrix_user_id` | blank | Exact Matrix operator MXID; never display names |
| `XBOT_APPROVAL_TELEGRAM_CHAT_ID` | `approval_telegram_chat_id` | blank | Exact Telegram chat ID for prompts/decisions |
| `XBOT_APPROVAL_TELEGRAM_USER_ID` | `approval_telegram_user_id` | blank | Exact Telegram numeric user ID |
| `XBOT_APPROVAL_CLI_UID` | `approval_cli_uid` | blank | Optional local OS UID for `xbot_approval.py approve|deny|requeue` on reply/like requests only; cannot deliver prompts or decide tool requests |
| `XBOT_APPROVAL_NOTIFY_MODE` | `approval_notify_mode` | `hybrid` | `hybrid` (lone card, stacked editable digest), `cards` (rate-limited cards), or `digest` (always coalesced) |
| `XBOT_APPROVAL_CARD_KINDS` | `approval_card_kinds` | blank | Comma-separated kinds routed as individual cards in hybrid mode |
| `XBOT_APPROVAL_CARD_PRIORITIES` | `approval_card_priorities` | blank | Comma-separated priorities routed as individual cards in hybrid mode |
| `XBOT_APPROVAL_COMMANDS` | `approval_commands` | `on` | Enables exact-operator, reply-bound `xbot list/show/approve/deny/help` inbox commands on active cards/digests with explicit bounded acknowledgement/rejection text and active-digest refresh |
| `XBOT_NOTIFY_CARD_RATE_MAX` | `notify_card_rate_max` | `60` | Card notification budget per rate window (shared configured surfaces) |
| `XBOT_NOTIFY_RATE_WINDOW_SECONDS` | `notify_rate_window_seconds` | `60` | Card rate-limit window in seconds |
| `XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS` | `notify_digest_interval_seconds` | `0` | Minimum seconds between active digest edits |
| `XBOT_DIGEST_MAX_ITEMS` | `digest_max_items` | `20` | Maximum requests listed per digest (rotation covers the rest) |
| `XBOT_DIGEST_MAX_CHARS` | `digest_max_chars` | `3500` | Digest character cap; footer/actions/binding preserved, Telegram hard `<4096` UTF-16 |

## Reactions and likes

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_LIKE_MODE` | `like_mode` | `off` | `off`, `propose` (safe approval broker path), or `auto` (mechanically available but not policy-approved under current X Automation Rules; keep `off`/`propose`) |
| `XBOT_ALLOW_LIKES` | `allow_likes` | `0` | Must be explicitly allowed in both process env and `.env`, with `XBOT_DRY_RUN=0`, for live likes/undo; `auto` + both allow sources + dry-run off makes `xbot_doctor` report live autonomous likes ARMED |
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
| `XBOT_LIKE_ON_MENTION` | `like_on_mention` | `0` (off) | Opt-in mention-triggered like evaluation; `propose` requires approval mode on + exact delivery target; `auto` requires dual-source `XBOT_ALLOW_LIKES=1` + `XBOT_DRY_RUN=0`, passes deterministic policy gates before liking, and posts an informational notice to the configured target |

`xbot_doctor` reports a read-only `reactions` summary (mode, dual-source allow-likes/dry-run state, rubric version/SHA-256/thresholds, caps, opt-out counts, and SQLite ledger counts) plus a generic policy-review warning. When `XBOT_LIKE_MODE=auto`, `XBOT_ALLOW_LIKES=1` is effective in both sources, and effective dry-run is off, `xbot_doctor` explicitly marks live autonomous likes **ARMED** in `reactions.warning` and top-level `warnings`. The doctor summary is offline and writes nothing in the state directory (it never creates state, the ledger, or SQLite `-wal`/`-shm` sidecars and never modifies existing sidecars), never returns raw rubric/exception paths, and treats a corrupt, zero-byte, foreign-schema, or permission-unreadable ledger as `ledger_unreadable`. The ledger and any existing `-wal`/`-journal` are copied to a private temporary snapshot in `TMPDIR` that is removed on close (WAL first, DB next, rollback journal last), with DB/WAL/journal metadata checked across the copy and retried fail-closed, so live WAL counts are reported even in a read-only state directory. If the summary itself fails, `reactions.error` and `counts.error` report `summary_unavailable` with unknown counts, and an auto-plus-allow-likes-plus-live configuration still surfaces the **ARMED** warning.

## Read-only tools

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_TOOL_APPROVAL_MODE` | `tool_approval_mode` | `off` | `on` allows only `x_search`, basic `web_search`, and `web_extract` through per-call one-shot approval (plus read-only `tool_search`/`tool_describe` discovery); off blocks all X tools |
| `XBOT_TOOL_APPROVAL_TTL_SECONDS` | `tool_approval_ttl_seconds` | `300` | Pending tool approval lifetime (1-3600) |
| `XBOT_TOOL_APPROVAL_MAX_ARGS_CHARS` | `tool_approval_max_args_chars` | `1000` | Redacted argument display cap in prompts (200-2000) |
| `XBOT_TOOL_APPROVAL_MAX_CONTEXT_CHARS` | `tool_approval_max_context_chars` | `1000` | Untrusted tweet/thread context cap in prompts (200-2000) |
| `XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS` | `tool_approval_max_result_chars` | `8000` | Bounded untrusted tool output returned to model (1000-20000) |

`xbot_doctor` reports `tool_approval.readiness` as best-effort hook visibility, never pre-execution prevention. Today `_hermes_pre_tool_call_hook_inventory()` returns `None` because Hermes exposes no supported hook-inventory seam, so with tool approval on expect `status=unknown`, `checked=false`, `reason=hook_introspection_unavailable`, `introspection=unavailable`; `clean` and `other_pre_tool_hooks_detected` appear only when such an inventory is available.

## Operator-directed replies

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_ALLOW_OPERATOR_REPLIES` | `allow_operator_replies` | `0` (off) | `1` enables `xbot_reply` in `xbot_reactor`; requires approval mode on with exact Matrix/Telegram target |
| `XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS` | `operator_reply_cooldown_seconds` | `0` | Minimum seconds between operator-directed replies (0 disables; max 86400); checked at request creation and execution |

Bot-rooted owner-thread replies require the thread root to match the exact configured/resolved `XBOT_USER_ID` (and `XBOT_BOT_USERNAME` when set); username-only matching fails closed to the explicit third-party override path.

## Opt-out keywords and suppression ledger

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_OPTOUT_KEYWORDS` | — (process env only) | blank (disabled) | Comma-separated literal phrases; raw control/format chars rejected before trim; trimmed/deduped, leading `#` ignored, NFKC/casefold/whitespace-collapsed, Unicode word boundaries (combining marks continue words), direct mention text only. Max 100 unique phrases (dedupe before cap), 128 chars per raw/normalized phrase, 32768 raw env chars. Malformed/oversized/`#`-only fails closed with a fixed redacted config error. Read only from `os.environ` at call time (never `.env`, Hermes settings, state, or ledger). |

A matching direct mention records a permanent author suppression (keyed by normalized handle or `id:<author_id>`, matched by key or `author_id`) plus a tweet/conversation event and `optout_keyword` audit row in `<state_dir>/optout.sqlite3` (mode 600; newly created state dir mode 700; schema version 1). Subsequent benign mentions from that author are suppressed on every reply path. Conversation suppression is keyed only by `conversation_id` and applies across authors until `remove --conversation ID`.

Bounds: 10,000 permanent author records (never auto-pruned; a new author at the cap fails closed as a ledger error), newest 10,000 events, newest 1,000 audit rows. Duplicate tweet ids do not duplicate events. Every reply path checks opt-out before draft/approval/claim/post and rechecks at dispatch (`xbot_reply` context-only calls are rejected too); non-actionable event types do not record opt-out matches. Dry-run and preview paths (worker run_once/collect_actionable, events/approval candidates, adapter poll/stream/send previews, operator-reply dry-run/context previews, `xbot_process_event`) evaluate with `record=False` and never create or mutate `optout.sqlite3`. Operator CLI (local only, no network): `python3 xbot_optout.py [--state-dir DIR] [--json] list [--limit N]`, `remove <handle-or-author-id>`, `remove --tweet ID`, `remove --conversation ID`. `list` is read-only/bounded/redacted; `remove` is transactional with audit.

## Optional moderation / SafetyGuard gate (default off; process-env-only)

`XBOT_MODERATION_MODE` defaults to `off`: no network calls, no state writes, and no behavior change. Moderation settings are read from the **process environment only** at call time (never parsed from `.env`, Hermes settings, state, or a ledger by xbot; deploying values via `~/.hermes/.env` only works when a launcher, sandbox, or service manager such as systemd injects them into the process environment). Changing them requires a gateway restart. Malformed/invalid config fails closed as `config_error`.

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_MODERATION_MODE` | - (process env only) | `off` | `off`, `local`, or `remote`; anything else/malformed fails closed as `config_error` |
| `XBOT_MODERATION_BLOCKLIST` | - (process env only) | blank | Local mode only: comma-separated literal phrases, max 100 unique, max 128 chars each, max 32768 raw env chars; empty/malformed in `local` fails closed as `config_error`. Repeated NFKC+NFD decomposition and casefold, Mn/Me/variation-selector/CGJ/ignorables and Cc/Cf/Cs stripped (ASCII tab/LF/CR deliberately map to a space; other controls are removed before whitespace mapping so they cannot split a phrase), bidi/zero-width/default-ignorables stripped, whitespace collapsed, literal substring matching with no regex. |
| `XBOT_MODERATION_URL` | - (process env only) | blank | Remote mode only: explicit operator opt-in to third-party data disclosure. Must be HTTPS, no userinfo, no explicit port (including an empty trailing colon), public DNS resolution only (no private/loopback/link-local/multicast/unspecified/reserved IPv4/IPv6); no env proxies; validated IP pinned with Host/SNI/peer check; redirects blocked; one total monotonic deadline covering DNS/connect/TLS handshake/headers/body; bounded response with parseable 2xx status and non-empty final URL; strict `{"flagged": bool}` JSON schema. |
| `XBOT_MODERATION_TIMEOUT_SECONDS` | - (process env only) | `5` | Remote total deadline in seconds (1-15; covers DNS/connect/TLS handshake/headers/body; NaN/inf/out-of-range/malformed fails closed as `config_error`) |

- **Local mode** blocks inbound mention text and live outbound draft text on literal normalized blocklist matches (`blocklist`). It also writes a bounded 100-entry SHA-256 hash history of normalized outbound text to profile-scoped `moderation_state.json` (new dir mode 0700, file mode 0600; hashes only, no raw text) and blocks duplicate outbound drafts (`duplicate`). Hashes are recorded only after a confirmed successful outbound post (never on skipped, dry-run, blocked, or failed posts); corrupt/unreadable state fails closed as `config_error`.
- **Remote mode** sends only a bounded valid-UTF-8 `{"text": text}` JSON body (no secrets, media, thread, or metadata) to `XBOT_MODERATION_URL`; `{"flagged": true}` blocks as `remote_flagged`, and any DNS/SSRF/validation/redirect/timeout/non-2xx/oversized/malformed/encodable failure fails closed as `remote_error`. Never logs raw tweet/draft text, response bodies, headers, or secrets. Remote moderation is skipped entirely in dry-run previews, so neither inbound mention text nor outbound drafts are transmitted (local mode still applies without network; malformed remote config still fails closed as `config_error`). Remote moderation requires **explicit consent** to send mention/draft text to that third-party endpoint.
- Moderation is deterministic operator policy, not a hosted safety service: it never widens allowlist/approval/opt-out/caps and never bypasses dry-run or existing gates. Inbound blocked mentions (including `xbot_reply` target tweets before context/approval and again before dispatch) skip before drafting/approval/claims; outbound blocked drafts never post and leave no stuck claims, counters, or approvals. Only canonical reason codes (`blocklist`, `duplicate`, `remote_flagged`, `remote_error`, `config_error`) and mode are logged/audited. Moderation does not classify media, thread context, or quoted posts, and has no regex rules. Windows of concurrent posts are not atomic with the duplicate-history check; it is a bounded best-effort duplicate window, not a lock.

## State and files

Runtime state uses one profile-scoped SQLite ledger (`xbot.sqlite3` via `xbot_store`), with legacy `state.json`, `approvals.sqlite3`, and `reactions.sqlite3` backed up and imported once on first open, then retained read-only; `optout.sqlite3` is the separate process-env suppression ledger. See [`ADR-0003-storage-queue-and-go-boundary.md`](ADR-0003-storage-queue-and-go-boundary.md) for the storage/ingress contract.

| Path or var | Notes |
|---|---|
| `XBOT_STATE_DIR` | Overrides default `<profile home>/xbot` (or standalone `~/.hermes/xbot`) |
| `xbot.sqlite3` | Canonical profile-scoped ledger (mode 600, directory 0700, WAL, `synchronous=FULL`): migrations/cursor/claims/counters, durable ingress queue, leases/fencing, original reservations and bounded `original_provenance`, approvals/deliveries/dedupe/audit, reaction claims/opt-outs/audit, and bounded store audit; profile-key bound and schema-checked; legacy import/export/backup/restore via `python3 xbot_store.py` |
| `migration-backup-<utc>-<pid>/` | One-time backup of legacy sources on first open, with manifest hashes/counts |
| `state.json`, `approvals.sqlite3`, `reactions.sqlite3` | Legacy inputs only: imported once with backup/manifest verification on first store open; never written at runtime |
| `optout.sqlite3` | Opt-out suppression ledger (mode 600; schema v1: permanent author suppressions capped at 10,000, bounded events/audit; CLI list/remove only) |
| `moderation_state.json` | Optional moderation duplicate history: profile-scoped 0700 dir / mode 600 file holding at most 100 SHA-256 hashes of normalized successfully posted outbound text (no raw text); corrupt/unreadable fails closed. Deferred moderation migration plan moves it into the authoritative SQLite ledger. |
| `<profile home>/xbot/media/<tweet_id>/` | Adapter-downloaded media cache (profile-scoped, up to 25 MiB/item); opt-in bounded pruning via `XBOT_MEDIA_CACHE_*` or `xbot_media.py prune`; dirfd-relative no-follow traversal, atomic temp-file/rename leaf writes, `.cache.lock` serializes fetch/prune |
| `oauth2.json` (or `XBOT_TOKEN_FILE`) | OAuth 2.0 user token store (mode 600); treat like a password |
