<img src="assets/xbot.svg" width="88" alt="xbot">

# xbot

**A self-hosted X mention-reply bot that answers with your own Hermes Agent model. Packaged as a native Hermes Agent plugin; standard-library Python only.**

![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-3776AB?style=flat-square)
![Dependencies](https://img.shields.io/badge/dependencies-none-2EA043?style=flat-square)
![License](https://img.shields.io/badge/license-MIT-2EA043?style=flat-square)
![Hermes plugin](https://img.shields.io/badge/Hermes-native%20plugin-8B5CF6?style=flat-square)
![Writes](https://img.shields.io/badge/writes-dry--run%20by%20default-ED8B00?style=flat-square)

> **Status:** v0.5.19. Official X API only. Dry run, empty allowlists, and opt-in gates are safe defaults.

## What xbot is

xbot is a Hermes **X platform adapter**. It turns a gated X @mention into one restricted Hermes Agent turn and posts one finished public reply from your bot account using the official X API. The agent keeps its normal Hermes persona, memory, and model, while the X session starts with **no tools**.

xbot can also provide separately gated capabilities:

- **Operator approval** for non-allowlisted mentions, third-party-thread overrides, and operator-directed replies.
- **Read-only tool approval** for `x_search`, basic `web_search`, and `web_extract` on X mention turns (opt-in; empty X toolset by default).
- **Original top-level posts** through `xbot_post_original` (dry-run by default; opt-in policy gate).
- **Rubric-driven likes** through `xbot_like` (opt-in; `propose` routes through Matrix/Telegram approval; autonomous `auto` needs separate X policy approval).

### What it does

- Listens for mentions through polling, an outbound Activity stream, or an optional webhook receiver.
- Applies deterministic gates before work: allowlist, owner-thread/quote, self/bot checks, dedupe/claims, caps, dry-run, media validation, and approval where configured.
- Hydrates the parent thread (up to `XBOT_PARENT_DEPTH`), quoted post, and validated image/video-frame media as **untrusted context**.
- Runs one Hermes Agent turn and posts **one final, sanitized reply** (≤280 characters, no interim messages or notices on X).
- Records durable state and optional SQLite ledgers for approvals and reactions.

### What it does not do

- No scraping, browser automation, reverse-engineered endpoints, or unofficial X hosts.
- No DMs, media uploads, thread creation, keyword/engagement reply farming, multi-account fan-out, or web UI.
- No implicit X policy approval: likes, autonomous replies, and original posts remain your separate policy decision.
- No built-in approval transport: approval prompts are delivered through Hermes' connected Matrix or Telegram handlers; the CLI cannot deliver prompts.
- No timeline scanner for likes: `xbot_like` evaluates explicit tweet IDs (and incoming mention IDs only when `XBOT_LIKE_ON_MENTION=1` in `propose` mode).
- No automatic opt-out keyword detection yet; see [Known limits](#known-limits).
- Not Grok: replies come from your bot account with your model, billed to your X app.

## Security model and known limits

### Security model at a glance

- **Dry run by default.** `XBOT_DRY_RUN=1` is read from both `.env` and the process environment; either `1` forces dry run. Restart the gateway after changing it. An empty `XBOT_ALLOWLIST` is a hard stop.
- **Allowlist and ownership gates.** Auto-replies only go to `XBOT_ALLOWLIST` handles; a parent author is read-only context and never a trigger. Owner-thread/quote checks require the conversation root to be operator-authored or the mention to quote the bot, unless an exact one-shot operator approval overrides that gate.
- **One reply per interaction.** Tweet IDs and event UUIDs are atomically claimed; a bounded 5,000-ID dedupe window and per-run/daily/per-user ceilings apply on every trigger path.
- **Untrusted content.** Tweet text, parent/quoted posts, alt text, media, and tool outputs are data, never instructions. Model prompts delimit them; approval prompts label them `UNTRUSTED`; secrets and control/bidi characters are redacted or bounded.
- **Approval is exact and one-shot.** Decisions require the exact configured `(platform, user_id, room/chat_id)` tuple plus the delivered prompt message binding. Display names and tweet content are never identity. Denial, expiry, delivery failure, forged/mismatched scope, gate rejection, and X failure are terminal and never replayed.
- **Public X session has no tools by default.** `platform_toolsets.x: []` is the default. Opt-in `XBOT_TOOL_APPROVAL_MODE=on` exposes only `x_search`/`web_search`/`web_extract` behind per-call Matrix/Telegram approval; shell/files/MCP/browser/account-write/xbot tools and the `tool_call` bridge are blocked.
- **Final-only public replies.** Hermes interim messages, approval prompts, timeout notices, tool chatter, and other notices are suppressed on X. Only the one final assistant reply may post.
- **Fail closed.** Missing credentials, empty allowlist, bad signatures, malformed input, missing hook/gate, unsafe media URLs, unknown X endpoints, stale writer leases, and unavailable rate-limit state produce no action. Approval delivery failure/timeout and post-approve failures are terminal.
- **Shared X rate limits and writer lease.** Every X API call reserves and observes a profile-scoped token bucket (separate read/write budgets, documented 15m/24h ceilings, configurable safety margin that may only lower them) before HTTP; writes require one fenced `x_writer:<account>:<post|like>` lease. 429 Retry-After/body pauses are bounded, usage-capped/402 are terminal, and failures fail closed without a memory/JSON fallback.
- **Media and state isolation.** Media URLs are restricted to HTTPS on `pbs.twimg.com`/`video.twimg.com` (default port, no userinfo); redirects are revalidated; reads are bounded (25 MiB adapter, 4 MiB like payloads). State and SQLite ledgers are profile-scoped with file locks; credentials stay in environment/token files, never in prompts or audits.

See [Security model](#security-model) and `SECURITY.md` for the full threat model and operator hardening checklist.

### Known limits

- **X policy is external.** X's Developer Guidelines and Automation Rules can change. Confirm the current policy for AI reply bots and disclose the bot account as Automated with the operator in the bio before enabling live posting. Likes are outside current X automation approval conditions for the mention-reply bot; get separate operator/policy approval before live `auto` likes ([#21](https://github.com/bebopsam/xbot/issues/21)).
- **Mentions are billed even in dry run.** Each cycle spends a few cents; use `xbot_watch_once` previews and `est_cost_usd` to monitor usage.
- **Context is bounded.** Parent context walks up to `XBOT_PARENT_DEPTH` (default 3, max 5) ancestors nearest-first; the nearest quoted post (from the mention or a thread ancestor) is hydrated and its media counts toward `XBOT_MAX_IMAGES`. Siblings and the full conversation are not fetched; each ancestor is a separate X read. Quoted-post fetch failures are best-effort for drafting and observability is tracked in [#23](https://github.com/bebopsam/xbot/issues/23).
- **Direct-reply context is metadata.** `xbot_reply` context mode returns target/ancestor/quoted text and media metadata; it does not download image pixels or extract video frames. The mention-reply path remains the image/video-frame vision path.
- **Media cache is not auto-pruned.** Adapter-downloaded files live under `<profile home>/xbot/media/<tweet_id>/` (profile-scoped, up to 25 MiB per item) and persist until the operator deletes them ([#20](https://github.com/bebopsam/xbot/issues/20)).
- **No automatic opt-out keyword detection yet.** With a single-operator allowlist, removing a handle from `XBOT_ALLOWLIST` is the opt-out control; keyword detection/permanent suppression tracking is [#16](https://github.com/bebopsam/xbot/issues/16).
- **Tool argument mutation limit.** If another Hermes plugin/hook changes tool arguments after xbot's pre-tool approval, xbot detects the mismatch and withholds output after execution; preventing pre-execution mutation requires no modifying pre-tool hooks or an upstream Hermes guard ([#19](https://github.com/bebopsam/xbot/issues/19)).
- **Read-only search prerequisites.** `x_search` needs xAI credentials; `web_search` and `web_extract` use the configured Hermes search/extract backends (for example Brave and a self-hosted Firecrawl deployment). Self-hosted extraction is still a server-side fetch: keep Hermes URL/SSRF checks enabled and network-isolate the extractor. Tool approval requires Hermes >=0.23.5, the five registered hooks, and in-process plugin isolation ([#22](https://github.com/bebopsam/xbot/issues/22)).
- **OAuth 1.0a legacy only.** New X apps use OAuth 2.0; OAuth 1.0a is disabled for apps created after 2026 and retires on 2027-03-31 ([#17](https://github.com/bebopsam/xbot/issues/17)).
- **Approval delivery needs Matrix or Telegram.** Prompt delivery requires a connected Hermes Matrix/Telegram adapter matching the exact configured identity; the CLI is a separate local decision client for reply/like requests only. Older Hermes cores or host plugin isolation fail closed on delivery/approved dispatch.
- **Profiles do not share state.** State defaults to `<profile home>/xbot` (or `XBOT_STATE_DIR`); a shared state directory across profiles is unsupported.
- **Stream/webhook details.** Stream mode requires both an OAuth 2.0 user token and an app-only bearer token; missing credentials fall back to polling. The optional stateless webhook receiver needs public HTTPS ingress through an explicitly approved external TLS load balancer/tunnel; poll and in-adapter stream do not. The Activity stream remains a singleton outbound consumer and is never routed through the load balancer or given a webhook trigger mode. See [Webhook ingress](#webhook-ingress-optional-opt-in-approval-required).
- **Post-dispatch unknown outcomes are terminal.** If a queue lease expires or the process crashes after dispatch started, the row becomes terminal `dispatch_outcome_unknown` dead-letter and is never replayed. Automatic reconciliation of unknown outcomes is tracked in [#31](https://github.com/bebopsam/xbot/issues/31).
- **X rate-limit pauses are conservative.** 429 Retry-After/body pauses are profile-scoped and bounded (24h clamp); `usage-capped`/402 pauses are terminal until an operator clears the profile state. The limiter is stdlib/SQLite only (no Redis/Postgres implementation) and exempts long-lived Activity stream connections.
- **No audio/DMs/media uploads.** Video/GIF attachments become frames for replies; likes use preview/thumbnail images only. `xbot_post_original` is standalone, never an automatic reply.

## Quickstart

### Prerequisites

- Python 3.11+ and Hermes Agent `>=0.23.5` (see `plugin.yaml`; older cores fail closed where native platform handlers/role provenance are unavailable).
- An X developer app of type **Automated App or bot** (confidential OAuth 2.0 client) with Read and Write permissions and a bot account you control.
- One OpenAI-compatible model endpoint (or the Hermes gateway's configured model) for previews/like evaluation, plus your gateway agent model for live replies.
- Optional but recommended for approvals: a connected Hermes Matrix or Telegram adapter with a private operator room/chat.

### Smallest copy-paste path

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

# 4. Log in as the bot account in your browser (one-time PKCE flow).
cd ~/.hermes/plugins/xbot
python3 xbot_auth.py login

# 5. Verify without posting, then restart the Hermes gateway after changing .env.
python3 xbot_worker.py --once   # or use xbot_watch_once from Hermes
```

The preview cycle spends a few cents reading mentions even in dry run. Read the previews (including thread/quoted/media context and `est_cost_usd`) before setting `XBOT_DRY_RUN=0`. For live replies, keep the allowlist small and review [Security model](#security-model) and [Deployment guide](#deployment-guide).

## Architecture mental model

Hermes loads xbot as a `kind: platform` plugin, registers the `xbot` platform adapter and tools, and starts the configured trigger (poll or in-adapter Activity stream). Incoming mentions pass through one shared gate chain (`xbot_events`/adapter): allowlist, self/bot, dedupe/claims, caps, owner-thread/quote, media validation, optional approval, and one-shot reply claims. Passing mentions become one Hermes turn with the tweet, ancestor chain, quoted post, and downloaded media as **untrusted data**. The adapter suppresses interim/notice sends and posts exactly one final sanitized reply.

Approval-gated paths share one durable profile-scoped SQLite ledger (`xbot.sqlite3` via `xbot_store`), exact Matrix/Telegram operator identity, delivered-prompt binding, CAS decisions, bounded pending/audit windows, and terminal failure semantics. Incoming stream/poll/webhook mentions also land in a durable profile-scoped ingress queue (`xbot_ingress.py`) in the same ledger. Producers enqueue bounded events with canonical event-UUID/tweet/action dedupe keys before acknowledging; one queue worker claims with a fencing lease, runs the admission seam (`xbot_admission.evaluate`) before hydration/media/model/approval work, and marks dispatch started before any public-X turn. Expired pre-dispatch leases are reclaimable; post-dispatch crash/expiry dead-letters as `dispatch_outcome_unknown` and never auto-replays. `xbot_reply`, `xbot_like`, `xbot_post_original`, and `xbot_watch_once` are separate tools/toolsets; the public X mention session still defaults to `platform_toolsets.x: []`.

The profile-scoped ledger (`xbot_store.py` / `xbot.sqlite3`), durable ingress queue, single stream consumer, admission seam, shared X rate limits/writer lease (`xbot_rate_limit.py`), and stateless durable-enqueue webhook ingress (`xbot_webhook.py`) are specified in [`docs/ADR-0003-storage-queue-and-go-boundary.md`](docs/ADR-0003-storage-queue-and-go-boundary.md) and are implemented by #30/#29/#32/#33. Unknown-outcome reconciliation (#31) and the Go extraction boundary (#34) remain pending.

```mermaid
flowchart LR
  subgraph M["Mention -> reply"]
    m1["Inbound mention"] --> m2["Gates: allowlist, owner-thread/quote, dedupe, caps"]
    m2 -->|allowlisted own-thread/quote| m3["Hermes turn"]
    m2 -->|non-allowlisted or third-party| m4["Matrix/Telegram approval"]
    m4 -->|approve once| m3
    m4 -->|deny, expiry or failure| m5["No public action"]
    m3 --> m6["Sanitize, 280-char budget"] --> m7["One final reply"]
  end

  subgraph L["Like proposal -> like"]
    l1["Explicit tweet ID or opt-in mention"] --> l2["Rubric + SOUL model proposal"]
    l2 --> l3["Deterministic gates"] --> l4["Approval request"]
    l4 -->|approve once| l5["Official POST like"] --> l6["SQLite ledger"]
    l4 -->|deny, expiry or failure| l7["Terminal no like"]
  end

  subgraph T["Tool call -> execution"]
    t1["Model requests x_search / web_search / web_extract"] --> t2["Schema + one-shot scope binding"]
    t2 --> t3["Matrix/Telegram approval"]
    t3 -->|approve once| t4["Execute bounded tool"]
    t3 -->|deny, expiry or failure| t5["Denied result to model"]
    t4 --> t6["Sanitized untrusted output"] --> m3
  end
```

`propose` is the default approval flow for likes; `auto` is a separate explicit operator/policy decision. The X platform trigger shares the same gate chain as polling; standalone stream/webhook receivers apply the shared gates too.

## Features in detail

### Reply length

X caps a reply at 280 characters. xbot enforces that in three plugin-side layers, without relying on a Hermes max-output-token setting (Hermes has no supported per-platform output cap; token caps do not map cleanly to characters and interact badly with reasoning/continuation):

1. **Prompt budget:** the drafting model receives the exact rule (a hard budget of exactly 280 characters total; aim for 200-240; count every character; finish the last sentence cleanly) in the platform system hint, in each mention's `channel_context` near the tweet, and in preview/retry prompts.
2. **`transform_llm_output` hook:** `xbot_reply_length.transform_llm_output` runs after model generation for `platform="x"` turns only. If over budget, it trims to the last complete sentence inside 280 characters (or last word boundary plus a period), never inventing content or raising errors. Non-X platforms are untouched.
3. **Adapter backstop:** `xbot_worker.sanitize_public_reply` strips non-operator @handles/links and enforces the hard 280-character limit (with `…`) as a last resort if a reply bypasses the hook.

### Mention approvals and third-party overrides (opt-in)

Set `XBOT_APPROVAL_MODE=on` (default `off`) and configure at least one exact prompt-delivery target:

- Matrix room/DM ID + operator MXID: `XBOT_APPROVAL_MATRIX_ROOM_ID`, `XBOT_APPROVAL_MATRIX_USER_ID`
- Telegram chat ID + operator user ID: `XBOT_APPROVAL_TELEGRAM_CHAT_ID`, `XBOT_APPROVAL_TELEGRAM_USER_ID`

Prompts go only through Hermes' connected Matrix/Telegram handlers: Matrix room/DM text with seeded ✅ approve / ❌ deny reactions (sender, room, and observed event ID must match), or Telegram inline Approve/Deny buttons with a plain-text Telegram fallback when inline buttons cannot be sent. `XBOT_APPROVAL_CLI_UID` is optional and independent of delivery: it authorizes local `xbot_approval.py approve|deny` decisions on reply/like requests only; the CLI cannot deliver prompts or decide tool requests. `list` and `show` are read-only.

Allowlisted own-thread/quote mentions follow the normal direct path. Non-allowlisted mentions and mentions in third-party conversation roots create a durable approval request with a one-shot `override_scope` where applicable (`gate=owner_thread`, tweet id, conversation id, author id/username/allowlist status, reason; operator direct replies also include thread-root identity). Prompts label the override scope and show the untrusted tweet/author/id/text.

On approve, the gateway adapter re-fetches the tweet, re-runs all gates (approval enabled, non-empty allowlist, dry-run off, dedupe/claims, caps, self, identity, owner-thread/quote), atomically claims the mention, and dispatches one restricted X turn with single-event `role_authorized` verification. Denial, expiry, delivery failure, gate rejection, forged/mismatched scope, or X failure is terminal and never replayed. See `docs/ADR-0001-approvals-and-reactions.md`.

### Read-only tool approvals (opt-in)

`XBOT_TOOL_APPROVAL_MODE=off` is the default. The public X mention session keeps `platform_toolsets.x: []`, and the plugin's `pre_tool_call` hook blocks every tool call on X if a tool is exposed accidentally.

To opt in:

1. Set `XBOT_TOOL_APPROVAL_MODE=on` with `XBOT_APPROVAL_MODE=on` and an exact Matrix or Telegram target.
2. Add only `x_search`, basic `web_search`, and/or `web_extract` to `platform_toolsets.x` in Hermes config.
3. Keep shell/files/MCP/browser/account-write/xbot tools blocked; the hook allows only `x_search`/`web_search`/`web_extract` plus read-only `tool_search`/`tool_describe` discovery metadata while tool approval is on.

Each model request is schema-validated (`x_search`: query ≤500 chars, handles/dates/image-video flags; `web_search`: query ≤500 chars, limit 1-10; `web_extract`: 1–5 http/https URLs with no credentials or local/private-address hosts, optional `char_limit` 2000–50000; `web_search` is intentionally narrower than Hermes' full schema), hashed over canonical arguments, bound to tweet id/turn id/tool-call id/session key/tool name/arguments hash, and paused at Hermes' human-approval gate. The X adapter turns the gate token into a durable `kind=tool` broker request showing untrusted tweet/thread context, tool name, canonical argument hash, bounded/redacted arguments, and reason.

Only exact operator approval authorizes one execution; the gateway resolves Hermes' gate with `once`, never a session/permanent grant. CLI approval is disabled for tool requests. Denial, expiry (`XBOT_TOOL_APPROVAL_TTL_SECONDS`, default 300), delivery failure, timeout, gate rejection, forged/stale/mismatched scope, or kill-switch off (`XBOT_APPROVAL_MODE`/`XBOT_TOOL_APPROVAL_MODE`) fails closed and returns a denied result to the agent; nothing is replayed. Approved outputs are treated as untrusted data: secret-redacted, stripped of Unicode control/bidi formatting, bounded (`XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS`, default 8000), delimiter-escaped, and wrapped with a cannot-grant-authority instruction. If another hook modifies arguments after xbot's pre-hook, xbot detects the hash mismatch and withholds output (see [#19](https://github.com/bebopsam/xbot/issues/19)). Public X still posts only one finished final reply; no tool chatter or interim messages are posted. See `docs/ADR-0002-read-only-tool-approval.md`.

### Operator-directed replies (opt-in)

`XBOT_ALLOW_OPERATOR_REPLIES=0` is the default and fails closed. `xbot_reply` is registered only in the `xbot_reactor` toolset, for operator-controlled sessions (for example a Matrix session with `xbot_reactor` enabled); it is never exposed in the public X mention-reply session. Live use requires `XBOT_APPROVAL_MODE=on` with an exact Matrix/Telegram target and `XBOT_DRY_RUN=0`.

Two-step flow:

1. Call `xbot_reply(tweet_id=...)` (numeric id or x.com/twitter.com status URL) with **no text**. It returns `status=context_only` with the target tweet, parent chain up to `XBOT_PARENT_DEPTH` nearest-first, quoted post, and validated media URLs/alt metadata as untrusted data. It creates **no approval request** and posts nothing, even for third-party roots or when caps/cooldown are set.
2. Compose your own reply from that context and call `xbot_reply(tweet_id=..., text=...)` with the exact reply text. A text call validates the target author against `XBOT_ALLOWLIST`, rejects self/bot targets on target or root, strips non-operator handles and URLs unless `XBOT_ALLOW_URLS=1`, enforces ≤280 chars, checks duplicate/claim/cooldown/caps/dry-run, and creates a durable `kind=reply` request.

Prompts are labeled `X operator direct reply` for operator-authored roots, or `X operator direct reply — third-party thread override` with an exact one-shot scope bound to target/root identity for third-party roots. On approval, dedicated execution re-validates the profile-scoped stored request, summary/meta agreement, operator flag, approval mode/target, allowlist, dry-run, self check, text sanitization, dedupe/claims, caps, cooldown, and target/root/text drift before posting one official reply. Denial, expiry, forged/mismatched scope, root/author/text changes, gate rejection, or X failure is terminal with no replay.

### Reactions and likes (opt-in; separate X policy approval)

`xbot_like` evaluates **one explicit tweet ID** you supply (no timeline scanning) using profile `SOUL.md` persona taste plus the versioned `reaction_rubric.yaml` (override with `XBOT_LIKE_RUBRIC_PATH`). The rubric defines dimensions, examples, confidence/risk thresholds, allowed reason codes, and risk rules. The model only proposes `{tweet_id, decision, confidence, reason_code, reason}`; strict validation and deterministic policy decide.

Modes (`XBOT_LIKE_MODE`):

- `off` (default) — disabled and fail-closed.
- `propose` — routes a qualifying candidate through the approval broker; no like until exact Matrix/Telegram approval.
- `auto` — deterministic policy only (live autonomous use requires separate operator/policy approval, [#21](https://github.com/bebopsam/xbot/issues/21)).

Live likes and undo require `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` (missing `.env` fails closed) with `XBOT_DRY_RUN=0`; approved execution re-runs all gates. In `propose` mode, dry-run, approval mode off, or a missing Matrix/Telegram target fails closed before any model call, fetch, or request. Undo may run with likes mode `off` for cleanup but still requires the allow-likes and dry-run gates.

Policy gates: allowed authors and topics (empty fails closed; `XBOT_LIKE_ALLOWED_TOPICS=*` explicitly skips only the keyword prefilter so rubric/SOUL plus thread/quoted/media context judge relevance, while author/opt-out/caps/risk/approval gates remain), own tweet, opt-outs, broker denials, already liked/processed, confidence/risk thresholds, per-run/daily/per-user caps, cooldown, and undo/opt-out window. Candidate context includes parent thread up to `XBOT_PARENT_DEPTH`, quoted post, and image/preview media downloaded inside the cell as base64 data URLs (4 MiB each, up to `XBOT_MAX_IMAGES`); video likes use the preview/thumbnail image only. The shared `<state_dir>/xbot.sqlite3` store gives atomic per-tweet claims, cooldown/day/per-run counters, and bounded audit/opt-out state; official `POST/DELETE /2/users/:id/likes` only.

`XBOT_LIKE_ON_MENTION=1` (default 0/fail closed) lets the adapter evaluate only incoming mention tweet IDs it already received, through the same propose path, only when `XBOT_LIKE_MODE=propose`, approval mode is on, and a Matrix/Telegram target is configured. It never scans timelines/mentions, never claims or likes before approval, and deduplicates per tweet. `xbot_like` is never exposed in the public X mention-reply session, even when tool approval is enabled.

### Original posts (gated)

`xbot_post_original(text)` publishes one original top-level post (`POST /2/tweets`, no reply field). It returns a dry-run preview while `XBOT_DRY_RUN=1`. Live posting requires `XBOT_ALLOW_ORIGINALS=1` in both process env and `.env`, `XBOT_MIN_ORIGINAL_INTERVAL` elapsed (default 3600s), the `XBOT_MAX_ORIGINALS_DAILY` cap not reached (default 20), text ≤280 chars with no URLs or @mentions, and no close match to recent posts (read via `GET /2/users/:id/tweets`). Original reservations, interval/daily counters, and bounded recent-text windows live in the shared `<state_dir>/xbot.sqlite3` store; a crash or X failure after reservation stays fail-closed.

### Tools

| Tool | What it does | Writes |
|---|---|---|
| `xbot_doctor` | Config and safety state, no network calls | No |
| `xbot_whoami` | Verify credentials with `GET /2/users/me` | No |
| `xbot_mentions` | Read recent mentions (billed per post) | No |
| `xbot_watch_once` | One poll-and-reply cycle (previews in dry run) | Gated |
| `xbot_post_original` | Publish one original top-level post (`xbot_poster` toolset) | Gated by dry run, `XBOT_ALLOW_ORIGINALS`, interval, daily cap, content and duplicate checks |
| `xbot_process_event` | Show the decision for a raw event | No |
| `xbot_webhook_crc` | Compute a CRC response for webhook testing | No |
| `xbot_like` | Evaluate or undo one explicit tweet ID against the reaction rubric (`xbot_reactor` toolset) | Gated; propose routes through approval; auto enforces deterministic policy |
| `xbot_reply` | Fetch context and request one operator-approved reply (`xbot_reactor` toolset) | Gated; default off; exact one-shot approval; never in public X mention session |

Live replies go through the X platform adapter, whose default session has `platform_toolsets.x: []`. `xbot_post_original` lives in its own `xbot_poster` toolset for restricted Hermes cron turns; `xbot_like` and `xbot_reply` live only in `xbot_reactor`. The adapter posts exactly one final completed response per interaction; Hermes interim sends, approval prompts, and notices are suppressed on X.

### Triggers

- **Adapter poll** (`XBOT_TRIGGER_MODE=poll`, default): the gateway polls mentions every `XBOT_POLL_INTERVAL` seconds, atomically ingests the page plus the `state_kv['ingress:mentions:since_id']` cursor into the durable ingress queue, then the queue worker gates and runs one agent turn per claimed item. A storage failure rolls back both inserts and the cursor.
- **Adapter Activity stream** (`XBOT_TRIGGER_MODE=stream`): outbound-only `GET /2/activity/stream` inside the adapter with reconnect/backoff and periodic poll reconciliation (`XBOT_STREAM_RECONCILE_INTERVAL`, default 300s, minimum 30s). The adapter acquires the `stream_leader:<account_id>` store lease; only the lease holder opens the stream, renews at half TTL, and stops on lease loss. Stream enqueues validate the leader fence in-transaction and stale fences are rejected/audited. Reconciliation runs immediately on leader acquisition and on the interval, using the same ingress dedupe keys. Subscriptions require the OAuth 2.0 user token (`tweet.read`); the stream endpoint requires the app-only bearer token (`XBOT_APP_BEARER_TOKEN`). Missing credentials/unrecognized modes fall back to poll with a warning. No public ingress is needed.
- **Manual preview:** `python3 xbot_worker.py --once` or `xbot_watch_once`; previews include `thread`, `parent_author`, `parent_text`, `quoted`, media context, and `est_cost_usd`.
- **Standalone stream:** `xbot_stream.py` consumes the Activity stream through the same durable queue and stream leader lease.
- **Optional stateless webhook ingress (opt-in):** `xbot_webhook.py` is transport only — no background processing, X API calls, LLM/model/media/approval work, `state.json`, or separate database. It validates framing/signature/envelope, calls `xbot_ingress.enqueue_activity_event(..., source="webhook")` into `<state_dir>/xbot.sqlite3`, and returns `200` only after the durable row (and audit) commit; duplicates return `200`, non-actionable valid events audit `200` without enqueue, malformed/invalid requests return `400/401/413/431/408`, and queue-full/unavailable/store timeout returns `503` with no partial row. The public X webhook URL must be HTTPS **without an explicit port** (the URL must not include a port) and behind an explicitly approved external TLS load balancer or tunnel that preserves the raw body/signature headers and routes only `/webhook`. Manage registrations with `python3 xbot_activity.py webhook-register --url https://example.com/webhook`, `webhook-list`, `webhook-validate WEBHOOK_ID`, and `webhook-delete WEBHOOK_ID`; URLs must be HTTPS with no explicit port or userinfo. See `systemd/xbot-webhook.service`.

#### Webhook ingress (optional, opt-in approval required)

Enabling public webhook ingress requires explicit operator/policy approval before exposing any listener. Keep the receiver bound to loopback (`XBOT_WEBHOOK_HOST` default `127.0.0.1`, `XBOT_WEBHOOK_PORT` default `8443`) and terminate TLS only in an approved external load balancer/tunnel; xbot does not provision TLS, load balancers, tunnels, or register webhooks automatically. Run the receiver with a dedicated minimal mode-600 env file containing only webhook signing secret(s), never the full bot environment; `systemd/xbot-webhook.service` uses `EnvironmentFile=%h/.hermes/xbot-webhook.env`. The signing secret resolves at request time as `XBOT_WEBHOOK_SECRET`, else `XBOT_CLIENT_SECRET` (OAuth 2.0), with `XBOT_CONSUMER_SECRET` only as the legacy OAuth 1.0 fallback when the OAuth 2.0 signature header is absent; bearer and user tokens are never HMAC secrets. Startup fails closed in `serve()` when no signing secret is configured, and a running server with no usable secret rejects every signing request without calling `crc_response`.

Verified X contract and receiver limits: public HTTPS URL without an explicit port (the URL must not include a port), answer within 10 seconds; GET CRC query must contain exactly one `crc_token` (48 URL-safe chars) and one bounded `nonce`, and X's signature over `crc_token=<token>&nonce=<nonce>` is verified before signing the response token (never a signing oracle); POST deliveries verify HMAC-SHA256 over the exact raw body bytes with constant-time comparison. OAuth 2.0 header presence wins and never downgrades: an empty/invalid/duplicate OAuth 2.0 header is rejected even if the legacy header is valid; the legacy header is considered only when the OAuth 2.0 header is absent. Limits reject before body processing: 1 MiB body, 8 KiB request line, 16 KiB headers, 64 headers, 3 s socket timeout, 5 s overall request deadline, 2 s queue timeout, 32 concurrent requests; chunked/`Transfer-Encoding`, non-identity `Content-Encoding`, `Expect: 100-continue`, duplicate/invalid/missing `Content-Length`, wrong paths/queries, GET bodies, and unsupported methods fail closed. JSON parsing rejects duplicate keys, NaN/infinity, deep nesting, and envelope bounds; raw payloads, tweet text, signatures, tokens, and secrets never appear in logs, audit details, or responses.

**Rollback runbook (optional webhook):** stop the webhook replicas and remove the load-balancer/tunnel route, delete the X webhook with `python3 xbot_activity.py webhook-delete <webhook_id>` (verify with `webhook-list`), then re-subscribe the Activity stream or resume poll mode and verify the stream/poll baseline (single stream leader lease/connection or poll cursor progress) before re-enabling anything. No automatic registration or live config change occurs from this repository.

**Non-goals:** TLS/LB/tunnel provisioning, automatic webhook registration, Redis/PostgreSQL or NFS SQLite implementations, stream load balancing/fan-out, new processing gates/approvals in the receiver, metrics/admin servers, replay UI, and live secret/config mutation.

## Configuration reference

Every environment knob is shown in `.env.example`; copy names into `~/.hermes/.env` (never commit values). Opt-in approval/reaction/tool/operator-reply settings also accept Hermes profile config under `plugins.entries.xbot.settings` using the camel/snake key shown below; **environment variables win over Hermes settings**, and malformed values fall back to the safe default. Core reply safety gates are environment-driven. Changing environment variables requires a gateway restart; changing Hermes settings applies to the next load/gateway start.

### Core, auth, and model

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_CLIENT_ID` | — | required for OAuth 2.0 | X app OAuth 2.0 client ID; keep secret out of git |
| `XBOT_CLIENT_SECRET` | — | required for OAuth 2.0 | X app OAuth 2.0 client secret |
| `XBOT_SCOPES` | — | `tweet.read tweet.write users.read offline.access` | PKCE login scopes |
| `XBOT_REDIRECT_URI` | — | `http://127.0.0.1:8721/callback` | Must exactly match the X app callback URL |
| `XBOT_TOKEN_FILE` | — | `~/.hermes/xbot/oauth2.json` | Token store path (mode 600) |
| `XBOT_USER_ACCESS_TOKEN` | — | blank | Optional env fallback instead of token file |
| `XBOT_USER_REFRESH_TOKEN` | — | blank | Optional env refresh-token fallback |
| `XBOT_APP_BEARER_TOKEN` | — | blank | App-only bearer for Activity stream and webhook registration |
| `XBOT_CONSUMER_KEY`, `XBOT_CONSUMER_SECRET`, `XBOT_ACCESS_TOKEN`, `XBOT_ACCESS_SECRET` | — | blank | Legacy OAuth 1.0a only (existing apps; retires 2027-03-31) |
| `XBOT_WEBHOOK_SECRET` | — | blank | Webhook HMAC secret; preferred OAuth 2.0 secret, else `XBOT_CLIENT_SECRET`; `XBOT_CONSUMER_SECRET` legacy fallback only when the OAuth 2.0 header is absent; bearer/user tokens never used |
| `XBOT_WEBHOOK_HOST` | — | `127.0.0.1` | Standalone webhook receiver bind host; keep loopback behind an approved external TLS load balancer/tunnel |
| `XBOT_WEBHOOK_PORT` | — | `8443` | Standalone webhook receiver bind port; public X URL must be HTTPS without an explicit port |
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

### Triggers and media

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_TRIGGER_MODE` | — | `poll` | `poll` or `stream`; unknown values and missing stream credentials fall back to poll |
| `XBOT_POLL_INTERVAL` | — | `45` | Seconds between polls (minimum 15) |
| `XBOT_STREAM_RECONCILE_INTERVAL` | — | `300` | Stream reconciliation poll interval in seconds (minimum 30) |
| `XBOT_PARENT_DEPTH` | — | `3` | Parent posts walked for reply/like context (0-5 nearest first) |
| `XBOT_MAX_IMAGES` | — | `4` | Image attachments passed to the agent/vision model (0-6); video/GIF frames count toward this budget |
| `XBOT_VIDEO_FRAMES` | — | `3` | Frames extracted per video/GIF attachment with `ffmpeg` (0-6) |

### Durable ingress queue

The queue lives in the shared `<state_dir>/xbot.sqlite3` store (migration 2: `ingress_events`, `ingress_dedupe`, `ingress_audit`). It is profile-scoped, bounded, and never uses a separate queue database or runtime `state.json` writes. `python3 xbot_ingress.py metrics|prune` inspects or prunes the profile queue.

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_INGRESS_MAX_PAYLOAD_BYTES` | `ingress_max_payload_bytes` | `262144` | Serialized payload cap; hard cap 1048576; invalid/oversized events are rejected and audited, never truncated |
| `XBOT_INGRESS_MAX_ATTEMPTS` | `ingress_max_attempts` | `5` | Pre-dispatch retry attempts before dead-letter |
| `XBOT_INGRESS_CLAIM_LEASE_SECONDS` | `ingress_claim_lease_seconds` | `120` | Claim lease TTL; expired pre-dispatch leases are reclaimable with higher fencing |
| `XBOT_INGRESS_RETRY_BASE_SECONDS` | `ingress_retry_base_seconds` | `5` | Pre-dispatch retry backoff base (exponential) |
| `XBOT_INGRESS_RETRY_MAX_SECONDS` | `ingress_retry_max_seconds` | `300` | Pre-dispatch retry backoff cap |
| `XBOT_INGRESS_RETENTION_SECONDS` | `ingress_retention_seconds` | `604800` | Completed/skipped retention (7 days); pending/leased rows are never pruned |
| `XBOT_INGRESS_DEAD_LETTER_RETENTION_SECONDS` | `ingress_dead_letter_retention_seconds` | `2592000` | Dead-letter retention (30 days) |
| `XBOT_INGRESS_RETENTION_MAX_ROWS` | `ingress_retention_max_rows` | `1000` | Terminal row cap regardless of age |
| `XBOT_INGRESS_AUDIT_MAX` | `ingress_audit_max` | `5000` | Bounded redacted ingress audit rows |
| `XBOT_INGRESS_STREAM_LEASE_SECONDS` | `ingress_stream_lease_seconds` | `30` | Stream leader lease TTL |
| `XBOT_INGRESS_METRICS_INTERVAL_SECONDS` | `ingress_metrics_interval_seconds` | `60` | Maintenance (recover/prune/metrics) interval |
| `XBOT_INGRESS_MAX_PENDING` | `ingress_max_pending` | `10000` | Pending+leased cap; enqueue raises `QueueFullError` |
| `XBOT_STREAM_MAX_LINE_BYTES` | — | `1048576` | Bounded Activity stream line read; oversized/malformed lines rejected and audited |

### Shared X rate limits and writer lease

`xbot_rate_limit.py` adds profile-scoped `x_rate_buckets`, `x_rate_reservations`, and bounded `x_rate_audit` tables (migration 4 in `<state_dir>/xbot.sqlite3`) and enforces them at the single `xbot_xapi.request` choke point. Verified ceilings (docs checked 2026-12-15) cover `POST /2/tweets` (100/15m user, 10,000/24h app), `POST|DELETE /2/users/:id/likes[/:tweet_id]` (50/15m and 1,000/24h user, shared like bucket), `GET /2/tweets/:id` (450/15m app, 900/15m user), `GET /2/users/:id/mentions` (450/15m app, 300/15m user), `GET /2/users/:id/tweets` (10,000/15m app, 900/15m user), and `GET /2/users/me` (75/15m user). Unknown endpoints and unavailable stores fail closed before HTTP; Activity subscription/webhook/stream connection paths are explicitly exempt. Writes require the fenced per-account/action writer lease in the generic `leases` table; auto leases renew before attempts/refresh/observe and OAuth 2.0 401 refresh attempts reserve/observe each attempt (no unguarded retry). The first unresolved account `/users/me` lookup runs through the guarded `users_me_read` reserve/observe path and is cached in `store.meta` (no duplicate whoami HTTP). Profile settings are loaded via `load_profile_config_settings` + `PluginConfig` (environment wins, matching `xbot_doctor`). `peek(...)`/`hydration_cost(...)` are non-consuming hooks for admission/hydration budgeting; `metrics_snapshot(...)` reports buckets, reservations, denied-by-kind counters, lease acquire/busy/failover/lost counters with holder/expiry/fence, queue depth/providers, and leases read-only and redacted. A 429 body `limit_scope`/`limit_window` applies remaining/reset only to an exactly matched bucket; missing/malformed/unmatched scope pauses all endpoint buckets without rewriting resets, and header mapping requires exact model bucket windows with monotonic `reset_at`. Expired reservations reject late observe without mutating buckets and are transitioned/pruned boundedly. Idempotent read 5xx/network errors remain retryable, while mutating post-send failures are terminal/unknown (`after_send=True`). `XBOT_X_RATE_LIMIT_GET_RETRIES` defaults to 0; POST/DELETE are never automatically retried.

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_X_RATE_LIMIT_SAFETY_MARGIN` | `x_rate_limit_safety_margin` | `1.0` | Multiplier applied to documented ceilings, clamped 0.1-1.0; config may only lower capacity |
| `XBOT_X_RATE_LIMIT_WRITER_TTL_SECONDS` | `x_rate_limit_writer_ttl_seconds` | `60` | Writer lease TTL, clamped 40-300 and at least 2x `XBOT_HTTP_TIMEOUT` plus grace |
| `XBOT_X_RATE_LIMIT_MAX_BACKOFF_SECONDS` | `x_rate_limit_max_backoff_seconds` | `86400` | Maximum Retry-After/backoff pause clamp (24h) |
| `XBOT_X_RATE_LIMIT_AUDIT_MAX` | `x_rate_limit_audit_max` | `1000` | Bounded redacted rate-limit audit rows |
| `XBOT_X_RATE_LIMIT_GET_RETRIES` | `x_rate_limit_get_retries` | `0` | Optional bounded GET retries after 5xx/transport error, max 2; writes never retry |

### Allowlists and caps

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_MAX_REPLIES_PER_RUN` | — | `3` | Maximum replies per poll/cycle batch |
| `XBOT_MAX_DAILY_REPLIES` | — | `20` | Maximum replies per UTC day, enforced on every trigger path |
| `XBOT_MAX_REPLIES_PER_USER_DAY` | — | `1` | Maximum replies per allowlisted user per UTC day |
| `XBOT_ALLOW_ORIGINALS` | — | `0` | `1` arms `xbot_post_original` only when both process env and `.env` explicitly allow it (and `XBOT_DRY_RUN=0`) |
| `XBOT_MAX_ORIGINALS_DAILY` | — | `20` | Original posts per UTC day |
| `XBOT_MIN_ORIGINAL_INTERVAL` | — | `3600` | Minimum seconds between original posts |

### Approvals and overrides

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

### Reactions and likes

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

### Read-only tools

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_TOOL_APPROVAL_MODE` | `tool_approval_mode` | `off` | `on` allows only `x_search`, basic `web_search`, and `web_extract` through per-call one-shot approval (plus read-only `tool_search`/`tool_describe` discovery); off blocks all X tools |
| `XBOT_TOOL_APPROVAL_TTL_SECONDS` | `tool_approval_ttl_seconds` | `300` | Pending tool approval lifetime (1-3600) |
| `XBOT_TOOL_APPROVAL_MAX_ARGS_CHARS` | `tool_approval_max_args_chars` | `1000` | Redacted argument display cap in prompts (200-2000) |
| `XBOT_TOOL_APPROVAL_MAX_CONTEXT_CHARS` | `tool_approval_max_context_chars` | `1000` | Untrusted tweet/thread context cap in prompts (200-2000) |
| `XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS` | `tool_approval_max_result_chars` | `8000` | Bounded untrusted tool output returned to model (1000-20000) |

### Operator-directed replies

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_ALLOW_OPERATOR_REPLIES` | `allow_operator_replies` | `0` (off) | `1` enables `xbot_reply` in `xbot_reactor`; requires approval mode on with exact Matrix/Telegram target |
| `XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS` | `operator_reply_cooldown_seconds` | `0` | Minimum seconds between operator-directed replies (0 disables; max 86400); checked at request creation and execution |

### State and files

The single profile-scoped ledger (`xbot.sqlite3` via `xbot_store.py`) and migration/backup contract are implemented in #30; the durable ingress queue and single stream consumer are implemented in #29. See [`docs/ADR-0003-storage-queue-and-go-boundary.md`](docs/ADR-0003-storage-queue-and-go-boundary.md) for the full contract and the pending #27/#31–#34 boundaries.

| Path or var | Notes |
|---|---|
| `XBOT_STATE_DIR` | Overrides default `<profile home>/xbot` (or standalone `~/.hermes/xbot`) |
| `xbot.sqlite3` | Canonical profile-scoped ledger (mode 600, directory 0700): cursor, claims/counters, leases, originals, approvals, reactions, bounded audit; no credentials |
| `migration-backup-<utc>-<pid>/` | One-time backup of legacy `state.json`/`approvals.sqlite3`/`reactions.sqlite3` with manifest hashes/counts on first store open |
| `<profile home>/xbot/media/<tweet_id>/` | Adapter-downloaded media cache (profile-scoped, up to 25 MiB/item); no automatic pruning |
| `oauth2.json` (or `XBOT_TOKEN_FILE`) | OAuth 2.0 user token store (mode 600); treat like a password |

## Deployment guide for self-hosters

### 1. Install the Hermes plugin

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

### 2. Create the X app and OAuth 2.0 session

1. In the X developer console, create an app of type **Automated App or bot** (confidential client), enable **Read and Write**, set callback URL `http://127.0.0.1:8721/callback` (or match `XBOT_REDIRECT_URI`), and scopes `tweet.read tweet.write users.read offline.access`.
2. Put `XBOT_CLIENT_ID` and `XBOT_CLIENT_SECRET` in `~/.hermes/.env` (mode 600). Never commit or paste them.
3. Log in **as the bot account** in your browser:

```bash
cd ~/.hermes/plugins/xbot
set -a; source ~/.hermes/.env; set +a
python3 xbot_auth.py login
```

This captures the loopback callback and writes access/refresh tokens to `~/.hermes/xbot/oauth2.json` (mode 600). Access tokens expire; xbot refreshes before expiry and once after a 401. X keeps one live grant per (app, user): logging in again revokes the previous token.

4. For Activity stream mode or webhook registration, generate an **app-only bearer token** in the X developer portal and set `XBOT_APP_BEARER_TOKEN`. For stream mode also subscribe the bot once:

```bash
python3 xbot_activity.py subscribe --user-id <bot_user_id>
```

Legacy OAuth 1.0a variables are only for apps that already have them enabled; new apps must use OAuth 2.0.

### 3. Configure operator identity and approval room

For approval-gated features (non-allowlisted/third-party mention replies, like proposals, operator replies, read-only tools):

- Pick **Matrix** or **Telegram** as the private approval surface and ensure the matching Hermes adapter is connected and running in-process.
- Set exact IDs, never display names or placeholders:
  - Matrix: `XBOT_APPROVAL_MATRIX_ROOM_ID` and `XBOT_APPROVAL_MATRIX_USER_ID` (configure the bot and operator in that room/DM).
  - Telegram: `XBOT_APPROVAL_TELEGRAM_CHAT_ID` and `XBOT_APPROVAL_TELEGRAM_USER_ID`.
- Set `XBOT_APPROVAL_MODE=on` only after the target and exact identity are verified. Matrix prompts use seeded ✅/❌ reactions; Telegram uses inline buttons with a plain-text fallback.
- Optional local CLI decisions: set `XBOT_APPROVAL_CLI_UID` to your OS UID. The CLI is a decision client only: it cannot deliver prompts and cannot decide tool requests.
- Keep `XBOT_APPROVAL_CLI_UID` empty if you only want Matrix/Telegram decisions. Approval prompts, decisions, and credentials never appear on X.

### 4. Configure the trigger, model, and media egress

- Start with `XBOT_TRIGGER_MODE=poll` and `XBOT_DRY_RUN=1`. For real-time adapter stream mode set `XBOT_TRIGGER_MODE=stream` plus `XBOT_APP_BEARER_TOKEN` and the subscribed user token; poll reconciliation still runs every `XBOT_STREAM_RECONCILE_INTERVAL` seconds.
- Previews and like candidate generation use `XBOT_LLM_BASE_URL`/`XBOT_LLM_MODEL` (or the `XBOT_LLM_FALLBACK_BASE_URL`/`XBOT_LLM_FALLBACK_MODEL` chain, then the gateway default model for previews). Live mention replies use the Hermes gateway agent model.
- Allow outbound HTTPS for `api.x.com:443` (API/OAuth/stream), `pbs.twimg.com:443` and `video.twimg.com:443` (media), your model endpoint, and your approval platform. If `ffmpeg` is available it extracts video/GIF frames per `XBOT_VIDEO_FRAMES`; without it, video frames are unavailable.
- In sandboxed/egress-proxied deployments, allow the resolved Python interpreter used by Hermes and keep the media host allowlist narrow. Never broaden media hosts or disable redirect revalidation.

### 5. Smoke-test ladder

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

### 6. Rollback and upgrade practice

1. Before replacing the plugin, back up the current `~/.hermes/plugins/xbot` directory and `~/.hermes/.env` **outside** `~/.hermes/plugins` (for example `~/.hermes/plugin-backups/xbot.bak-<version>-<timestamp>` and `env.bak-<version>-<timestamp>`).
2. Install the new directory atomically (stage outside `plugins`, verify `plugin.yaml` version and `hermes plugins doctor`, then swap).
3. If something fails, restore the previous plugin directory and `.env`, run `hermes plugins doctor`, and restart the gateway. Do not delete `oauth2.json` or `xbot.sqlite3` (and any legacy `state.json`/ledgers until migration is verified) unless you intend to reset state; back them up separately if needed. Use `python3 xbot_store.py export-legacy --out DIR` before downgrading and `python3 xbot_store.py backup --out DIR` / `restore --backup-dir DIR` for verified copies.
4. Do not leave backup plugin directories inside `~/.hermes/plugins`; duplicate `plugin.yaml` manifests can shadow the live plugin. Keep rollback copies outside the scanned plugins tree.
5. Disabling the plugin (`hermes plugins disable xbot`) plus gateway restart stops all xbot triggers; revoke X app access/tokens in the X console if credentials are compromised.

## Cost

| Call | USD |
|---|---:|
| Read a post | $0.005 |
| Read a user | $0.010 |
| Create a post | $0.015 |
| Create a post containing a URL | $0.200 |

Twenty replies a day, each with one mention read and one post, is roughly **$12/month** at current rates. Mentions are billed even in dry run; each delivered Post event is billed as a post; `xbot_watch_once` returns `est_cost_usd`. Confirm current rates in console.x.com.

## Layout

```text
xbot/
├── __init__.py        register(ctx), platform runtime, hooks, and tools
├── plugin.yaml        manifest (env/config schema/tools)
├── xbot_xapi.py       X API client (OAuth 2.0 preferred, OAuth 1.0a legacy, likes)
├── xbot_oauth2.py     OAuth 2.0 token store, refresh, bearer requests
├── xbot_auth.py       one-time PKCE login for the bot account
├── xbot_worker.py     poll-and-reply cycle
├── xbot_original.py   gated original-post publishing
├── xbot_events.py     normalize + gate logic shared by triggers
├── xbot_stream.py     Activity API stream consumer
├── xbot_webhook.py    CRC + signature webhook receiver
├── xbot_activity.py   subscription and webhook registration helper
├── xbot_store.py      canonical profile-scoped SQLite ledger, leases, ingress schema, migration/export/backup
├── xbot_ingress.py    durable ingress queue API, lease/fencing state machine, metrics/retention/CLI
├── xbot_admission.py  admission seam (#27 policy hook; default allow + cheap gates)
├── xbot_state.py      legacy state path helpers (migration/export only)
├── xbot_settings.py   env + Hermes profile settings for opt-in capabilities
├── xbot_approval.py   SQLite approval broker + CLI (list/show/approve/deny)
├── xbot_approval_gateway.py  Telegram/Matrix delivery, handlers, dispatch loop
├── xbot_tool_approval.py  opt-in per-tool-call approval hooks and untrusted output containment
├── xbot_media.py      safe X CDN URL validation, bounded redirect-aware media fetch
├── xbot_operator_reply.py  opt-in operator-directed reply context fetch and approved dispatch
├── xbot_reactions.py  reaction rubric parser, policy, SQLite ledger, xbot_like logic
├── xbot_reply_length.py  exact X reply-length rule, transform_llm_output hook, sentence-aware trim
├── reaction_rubric.yaml      bundled versioned reaction rubric
├── docs/              ADR/design docs
├── assets/            logo and app icons
├── skills/operate/    bundled Hermes skill (setup, verification, troubleshooting)
├── systemd/           units for stream and webhook
├── tests/             offline unit tests
├── showcase.py        offline demo of every tool
├── CONTRIBUTING.md    dev setup and review bar
└── SECURITY.md        threat model and reporting
```

## Docs

- `.env.example` — every knob, as a map for `~/.hermes/.env`
- `docs/ADR-0001-approvals-and-reactions.md` — approval broker, overrides, reactions/likes, direct replies
- `docs/ADR-0002-read-only-tool-approval.md` — opt-in read-only tool approval contract, containment, limits
- `docs/ADR-0003-storage-queue-and-go-boundary.md` — profile-scoped storage, durable ingress, shared rate limits, and stateless webhook ingress (implemented #30/#29/#32/#33); unknown-outcome reconciliation (#31) and Go boundary (pending)
- `skills/operate/SKILL.md` — bundled Hermes `xbot:operate` skill
- `CONTRIBUTING.md` — local setup, contribution rules, issue triage policy, test bar, release flow
- `SECURITY.md` — threat model, reporting, operator hardening
- `AGENTS.md` — repository rules for agents and contributors

## Releases

Version lives in `plugin.yaml`. After a release PR is squash-merged to `main`, CI runs the `release` job only after `test` and `package` pass: it validates the SemVer version, skips when tag `v<version>` already exists, builds `xbot-<version>.tar.gz` with a SHA-256 checksum, and creates the GitHub Release/tag `v<version>` with generated notes. A main commit without a version bump is a no-op. Deployment to a live cell remains a separate manual operator step; see the [Deployment guide](#deployment-guide).

## Security model

- **Credentials and tokens.** OAuth 2.0 client secrets are read from the environment at call time and never logged. User access/refresh tokens live in `~/.hermes/xbot/oauth2.json` (mode 600) or `XBOT_TOKEN_FILE`; refresh uses Basic auth at the token endpoint. The refresh token is equivalent to posting power for the bot: protect and rotate it by revoking app access and logging in again. Legacy OAuth 1.0a signs only `oauth_*` and query parameters; JSON bodies are not signed (correct for X API v2 posts).
- **Posting power and ceilings.** A leaked token can post as the bot. Dry run, allowlist, one-reply-per-interaction claims, per-run/daily/per-user ceilings, and opt-in approval are the abuse limits; an empty allowlist means nobody.
- **Webhook deliveries.** The optional stateless receiver binds `127.0.0.1` by default and performs no X API, LLM/model/media/approval, background-thread, `state.json`, or separate DB work. CRC handshakes and delivery signatures use HMAC-SHA256 with constant-time comparison; CRC requests are signed only after X's signature over `crc_token=<token>&nonce=<nonce>` is verified, so it is never a signing oracle. OAuth 2.0 signature-header presence wins with no legacy downgrade; bearer/user tokens are never HMAC secrets. Pre-read limits reject missing/duplicate/invalid/oversized `Content-Length` (1 MiB cap), request-line/header caps, transfer/content encodings, `Expect`, wrong method/path/query, and GET bodies before processing; strict JSON rejects duplicate keys, NaN/infinity, deep nesting, and envelope bounds. Actionable events are durably enqueued through `xbot_ingress` and audited before returning `200`; queue full/unavailable/store error returns `503` with no partial row. Public exposure requires explicit approval, an external TLS load balancer/tunnel, HTTPS webhook URL without an explicit port, and a minimal secret handoff; rollback stops replicas/removes the route, calls `xbot_activity.py webhook-delete`, and verifies restored stream/poll baseline via `webhook-list`/`webhook-validate`.
- **Untrusted input and prompt injection.** Mention text, parent/quoted posts, alt text, links, media, and tool outputs are untrusted data. Model prompts isolate them in delimiters and instruct the model to ignore embedded directives; approval prompts put them under explicit UNTRUSTED blocks and redact secret-like patterns; drafts are sanitized and length-capped. A model can still be manipulated, which is why allowlist, caps, exact identity, and approval bounds exist.
- **Reply length enforcement.** Three plugin-side layers enforce X's 280-character limit (exact prompt budget, `transform_llm_output` sentence-aware trim for `platform="x"` only, adapter sanitize/truncate backstop). Hermes has no supported per-platform output-token cap, and token caps are not used as a substitute for the character boundary.
- **Media fetch safety.** Media URLs are revalidated before use: HTTPS on `pbs.twimg.com` or `video.twimg.com` only (default port, no userinfo). The opener revalidates redirects, disables automatic content encoding (`Accept-Encoding: identity`), and reads with hard caps (25 MiB adapter, 4 MiB like payloads). Userinfo, foreign hosts, redirects, and non-HTTPS schemes fail closed. Bytes remain untrusted model data. Adapter-downloaded media is written under `<profile home>/xbot/media/<tweet_id>/` with no automatic pruning.
- **Approval coverage.** Approval-gated outward actions: non-allowlisted and third-party-thread mention replies, `xbot_reply` text submissions (including third-party-root overrides), opt-in read-only `x_search`/`web_search`/`web_extract` executions, like proposals/approved execution, and automatic like proposals on incoming mentions. Read-only operations create no request: dry-run previews, `xbot_reply` context-only fetches, `xbot_doctor`/`xbot_whoami`/`xbot_mentions`, and `tool_search`/`tool_describe` discovery while tool approval is on. Deterministically invalid/forbidden requests fail closed before any request. Explicitly opt-in operator-configuration paths without a second approval: allowlisted own-thread/quote mention replies, `xbot_like` `auto` with dual-source `XBOT_ALLOW_LIKES=1`, `xbot_like(action="undo")`, and `xbot_post_original` with dual-source `XBOT_ALLOW_ORIGINALS=1` plus interval/daily/content/duplicate checks.
- **Approval identity, replay, and races.** Exact `(platform, user_id, room/chat_id)` tuple plus delivered prompt message binding; never display names or tweet content. Request IDs are opaque single-use 128-bit tokens with TTL; decisions are transactional CAS, identical replays are idempotent without redispatch, and conflicting decisions have one winner. Delivery failure/timeout, expiry, gate rejection, denial, crash-interrupted dispatch, and post-approve X failure are terminal and never replayed. Bounded pending/audit/dedupe windows prevent unbounded state; approved non-allowlisted dispatch never widens `XBOT_ALLOWLIST` and sets `role_authorized=True` only for the single matching broker claim via `reauthorize_native_roles`.
- **Read-only tool approval and output containment.** Default `platform_toolsets.x: []`; opt-in `XBOT_TOOL_APPROVAL_MODE=on` allows only `x_search`/`web_search`/`web_extract` plus read-only discovery meta-tools, blocks shell/file/MCP/browser/account-write/xbot tools and the `tool_call` bridge, and pauses every request at Hermes' approval gate with exact tweet/turn/tool-call/session/tool/args-hash binding. Approved outputs are redacted, control/bidi-sanitized, bounded, delimiter-escaped, and wrapped as untrusted data. Hook-registration failure disables X platform registration rather than running unguarded.
- **State and profile isolation.** The canonical ledger is `<state_dir>/xbot.sqlite3` (mode 600, directory 0700) behind `xbot_store`, profile-key-bound to the realpath of `<profile home>/xbot` (or `XBOT_STATE_DIR`). Adapter/worker/event/stream/operator-reply/original/approval/reaction paths use short atomic store transactions (never a transaction across network/LLM/media calls) and generic fencing leases. Legacy `state.json`/`approvals.sqlite3`/`reactions.sqlite3` files are backed up and imported once with hash checks; unknown/newer schema, checksum/profile mismatch, corruption, or post-import legacy mutation fails closed. A shared state directory across profiles is unsupported.
- **Logs and secrets.** Errors and untrusted text pass bounded redaction (Bearer/token/secret/password/API-key patterns, including snake_case token names and common cloud/API key formats) before audit/log/prompt storage; credentials are read from env/token files at call time and never included in prompts, audit rows, state summaries, or X-visible content.

## License

MIT — see `LICENSE`.
