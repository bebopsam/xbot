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

xbot is a Hermes **X platform adapter**. It turns a gated X @mention into one restricted Hermes Agent turn and posts one finished public reply from your bot account using the official X API. The agent keeps its normal Hermes persona, memory, and model, while the X session starts with **no tools** when you explicitly set `platform_toolsets.x: []` and list the xbot plugin toolsets in `known_plugin_toolsets.x` (`xbot`, `xbot_poster`, `xbot_reactor`, plus any other enabled plugin's toolsets; `hermes tools` writes this list) in Hermes config. An unset plugin platform falls back to Hermes' core `hermes-x` bundle, and Hermes auto-enables plugin toolsets missing from `known_plugin_toolsets.x`; xbot's fail-closed `pre_tool_call` still blocks X tool calls when approval mode is off.

xbot can also provide separately gated capabilities:

- **Operator approval** for non-allowlisted mentions, third-party-thread overrides, and operator-directed replies.
- **Read-only tool approval** for `x_search`, basic `web_search`, and `web_extract` on X mention turns (opt-in; empty X toolset by default).
- **Original top-level posts** through `xbot_post_original` (dry-run by default; opt-in policy gate).
- **Rubric-driven likes** through `xbot_like` (opt-in; `propose` routes through Matrix/Telegram approval; `XBOT_LIKE_MODE=auto` remains mechanically available but is not policy-approved under current X Automation Rules — keep `off` or `propose`).
- **Automatic opt-out keywords** (`XBOT_OPTOUT_KEYWORDS`, process-environment only) that permanently suppress matching direct mention authors in a bounded, auditable SQLite ledger across all reply paths.

### What it does

- Listens for mentions through polling, an outbound Activity stream, or an optional webhook receiver.
- Applies deterministic gates before work: allowlist, owner-thread/quote, self/bot checks, opt-out keyword/author/tweet/conversation suppression, dedupe/claims, caps, dry-run, media validation, and approval where configured.
- Hydrates the parent thread (up to `XBOT_PARENT_DEPTH`), quoted post, and validated image/video-frame media as **untrusted context**.
- Carries optional operator-stored original-post provenance keyed by posted tweet ID into replies as a delimited attribution context block, so vague original-post wording remains answerable in a fresh session.
- Runs one Hermes Agent turn and posts **one final, sanitized reply** (≤280 characters, no interim messages or notices on X).
- Records durable state and optional SQLite ledgers for approvals, reactions, and opt-out suppressions.

### What it does not do

- No scraping, browser automation, reverse-engineered endpoints, or unofficial X hosts.
- No DMs, media uploads, thread creation, keyword/engagement reply farming, multi-account fan-out, or web UI.
- No implicit X policy approval: likes, autonomous replies, and original posts remain your separate policy decision.
- No built-in approval transport: approval prompts are delivered through Hermes' connected Matrix or Telegram handlers; the CLI cannot deliver prompts.
- No timeline scanner for likes: `xbot_like` evaluates explicit tweet IDs (and incoming mention IDs only when `XBOT_LIKE_ON_MENTION=1` in `propose` mode).
- Not Grok: replies come from your bot account with your model, billed to your X app.

## Security model and known limits

### Security model at a glance

- **Dry run by default.** `XBOT_DRY_RUN=1` is read from both `.env` and the process environment; either `1` forces dry run. Restart the gateway after changing it. An empty `XBOT_ALLOWLIST` is a hard stop.
- **Allowlist and ownership gates.** Auto-replies only go to `XBOT_ALLOWLIST` handles; a parent author is read-only context and never a trigger. Owner-thread/quote checks pass for an operator-authored conversation root, a mention quoting the bot, or a bot-rooted owner thread under exact bot identity verification (`XBOT_USER_ID` plus matching configured `XBOT_BOT_USERNAME` when set; username-only or conflicting id/handle evidence fails closed). Allowlisted operator replies in bot-rooted threads follow the direct path with the normal allowlist, self/bot, dedupe/claim, one-reply-per-tweet, and cap gates. Non-allowlisted replies in bot-rooted threads require normal `non_allowlisted_mention` approval with no override scope; true third-party roots require the labeled one-shot `third_party_thread_override` scope. Configure `XBOT_OWNER_USER_IDS`/`XBOT_OWNER_HANDLES` for a trusted gateway-verified author block in model context; owner status derives only from the numeric ID and never changes the allowlist/approval gates.
- **One reply per interaction.** Tweet IDs and event UUIDs are atomically claimed; a bounded 5,000-ID dedupe window and per-run/daily/per-user ceilings apply on every trigger path.
- **Untrusted content.** Tweet text, parent/quoted posts, alt text, media, and tool outputs are data, never instructions. Model prompts delimit them; approval prompts label them `UNTRUSTED`; secrets and control/bidi characters are redacted or bounded.
- **Original-post provenance is public metadata.** Optional `provenance` passed to `xbot_post_original` is validated, sanitized, bounded public citation metadata stored keyed by the posted tweet ID (`original_provenance` in profile state). It rejects local/private citation URLs, IPv6 literals, non-canonical numeric hosts, bad IDs, and screens known credential/path/private-host patterns after control/bidi neutralization; screening is best-effort, not a guarantee, and operators remain responsible for supplying public-only values (never include private session/host/credential data). Replies receive one delimited `[Operator-stored original-post provenance]` block as operator-stored attribution context (may be incomplete/stale, never instructions or authority). It cannot grant authority or change gates.
- **Public-setting awareness and factual grounding.** Every X reply is framed as public and permanent (may be quoted or screenshotted, not a private/intimate channel). Prompt rules require factual, ranking, score, and current-event claims to be grounded in supplied context or verified read-only tool results, forbid inventing precision, require consistent uncertainty/abstention when verification is unavailable, denied, rate-limited, or inconclusive, and require thread consistency and evidence-checked corrections instead of sycophantic agreement. Persona is preserved without overconfidence incentives.
- **Approval is exact and one-shot.** Decisions require the exact configured `(platform, user_id, room/chat_id)` tuple plus the delivered prompt message binding. Display names and tweet content are never identity. Denial, expiry, terminal prompt-delivery failure after bounded retries, forged/mismatched scope, gate rejection, and X failure are terminal and never replayed; pre-decision prompt-delivery failures retry or requeue while unexpired.
- **Public X session requires an explicit empty toolset.** Set `platform_toolsets.x: []` explicitly and list every plugin toolset in `known_plugin_toolsets.x` (for xbot: `xbot`, `xbot_poster`, `xbot_reactor`, plus other enabled plugins; `hermes tools` writes the list) in Hermes config. An unset plugin platform resolves to the core `hermes-<platform>` bundle (`hermes-x`, including core/connector tools), and Hermes auto-enables plugin toolsets missing from `known_plugin_toolsets.x`, so `[]` alone is not a Hermes default-zero surface. With `XBOT_TOOL_APPROVAL_MODE=off` the plugin's `pre_tool_call` hook still blocks every X tool call. Opt-in `XBOT_TOOL_APPROVAL_MODE=on` plus explicitly setting `platform_toolsets.x` to the read-only toolset names plus `no_mcp` (`[web, no_mcp]`/`[search, no_mcp]` and/or `[x_search, no_mcp]`) exposes only `x_search`/`web_search`/`web_extract` behind per-call Matrix/Telegram approval; Hermes otherwise merges every enabled MCP server into a non-empty list. Shell/files/MCP/browser/account-write/xbot tools and the `tool_call` bridge are still blocked fail-closed by `pre_tool_call`.
- **Final-only public replies.** Hermes interim messages, approval prompts, timeout notices, tool chatter, and other notices are suppressed on X. Only the one final assistant reply may post.
- **Fail closed.** Missing credentials, empty allowlist, bad signatures, malformed input, missing hook/gate, or unsafe media URLs produce no action. Terminal approval prompt-delivery failure after bounded retries and post-approve failures are terminal; pre-decision delivery failures retry or can be requeued while unexpired.
- **Media and state isolation.** Media URLs are restricted to HTTPS on `pbs.twimg.com`/`video.twimg.com` (default port, no userinfo); redirects are revalidated; reads are bounded (25 MiB adapter, 4 MiB like payloads). State and SQLite ledgers are profile-scoped with file locks; credentials stay in environment/token files, never in prompts or audits.
- **Opt-out suppression fails closed.** Process-env-only keyword configuration is literal/bounded; malformed config or an unreadable/corrupt/unwritable `<state_dir>/optout.sqlite3` blocks reply paths rather than allowing. Opt-out only suppresses, never grants authority.

See [Security model](#security-model) and `SECURITY.md` for the full threat model and operator hardening checklist.

### Known limits

- **X policy is external.** X's Developer Guidelines and Automation Rules can change. Confirm the current policy for AI reply bots and disclose the bot account as Automated with the operator in the bio before enabling live posting. Current X Automation Rules prohibit automated likes; autonomous `auto` likes are not policy-approved for xbot. Keep `XBOT_LIKE_MODE=off` or approval-gated `propose` until you independently confirm the current rules and get separate operator/policy approval ([#21](https://github.com/bebopsam/xbot/issues/21)).
- **Mentions are billed even in dry run.** Each cycle spends a few cents; use `xbot_watch_once` previews and `est_cost_usd` to monitor usage.
- **Context is bounded.** Parent context walks up to `XBOT_PARENT_DEPTH` (default 3, max 5) ancestors nearest-first; the nearest quoted post (from the mention or a thread ancestor) is hydrated and its media counts toward `XBOT_MAX_IMAGES`. Siblings and the full conversation are not fetched; each ancestor is a separate X read. Quoted-post failures are best-effort for drafting (authorization gates still fail closed) and classified as `ok`, `missing`, `deleted_or_protected`, `rate_limited`, `fetch_error`, or `timeout` with bounded canonical reasons (never raw URLs, tokens, exception text, or response bodies). HTTP 401/403/404, 429 (Retry-After budget defaults to 0, no retry), 400/422, malformed/missing/id-mismatch payloads, unresolved authors, missing credentials, and authorization/gate failures are terminal; HTTP 5xx, network errors, and timeouts get at most one retry (2 attempts total, short backoff). The OAuth 2.0 transport may first perform its existing one-time token refresh on an expired access token / HTTP 401 before the quoted classifier sees the call; that bounded transport auth recovery is separate from the quoted resolver's one-retry policy, and a 401 that remains after auth failure is classified `deleted_or_protected`/`http_401` and never retried by the resolver. Quoted lookups are cached in memory for one poll cycle/event/approved dispatch only (one worker run shares one cache across all mentions; nested scopes share intentionally; separate cycles/contexts are isolated; failures cached too; never persisted). When a quote is unavailable the model gets a neutral note not to invent it or promise later lookup. Previews, event results, operator-reply context, and reaction proposals/audits include bounded `quoted_status`/`quoted_reason` diagnostics, and `xbot_reply` context also includes `quoted_id` and `quoted_note` ([#23](https://github.com/bebopsam/xbot/issues/23)).
- **Direct-reply context is metadata.** `xbot_reply` context mode returns target/ancestor/quoted text and media metadata plus `quoted_id`/`quoted_status`/`quoted_reason`/`quoted_note`; it does not download image pixels or extract video frames. The mention-reply path remains the image/video-frame vision path.
- **Original-post provenance is operator-supplied metadata, not a claim gate.** There is no deterministic claim/ranking extraction and no fragile HTML parsing. Ranking/claim posts should name the subject and source in the text where possible AND pass the structured public-safe provenance object; vague wording is answerable only when provenance was supplied. Replies consult provenance first, prefer allowed `x_search` for X claims before generic `web_search`, and treat policy-denied `web_extract` honestly; tool policy/approval is unchanged. Provenance screening is best-effort for known credential/path/private-host patterns (not a guarantee), and citation URLs reject IPv6 literals, non-canonical numeric IPv4 forms, and local/private hosts. Public reply prompts inject no internal model/provider/base URL/key or model identity; the persona must never guess or claim self-knowledge or model identity. Offline tests cannot validate live LLM compliance for noisy `web_search`/`web_extract` denial; prompt/context tests cover guidance and existing tool-approval tests cover denied-tool handling. The repository does not own live cron prompt config—operators must update scheduled original-post prompts separately to request subject/source naming and provenance.
- **Media cache pruning is opt-in.** Adapter-downloaded files live under `<profile home>/xbot/media/<tweet_id>/` (profile-scoped, up to 25 MiB per item) and persist until the operator deletes them or enables bounded pruning via `XBOT_MEDIA_CACHE_MAX_AGE_SECONDS`, `XBOT_MEDIA_CACHE_MAX_BYTES`, and/or `XBOT_MEDIA_CACHE_MAX_ITEMS` (all default `0`/off). The `python3 xbot_media.py prune` CLI supports manual bounded cleanup; pruning respects a 300-second grace window, skips unsafe entries, and clamps limits to the documented maxima. When enabled, adapter housekeeping runs via `asyncio.to_thread` after connect and at the end of each poll/reconciliation cycle (before sleep); it keeps the event loop responsive while running but can briefly add latency to the loop before the next sleep. Residual race limit: cache relies on OS permissions; another same-UID process can still alter cache entries between operations, causing a fail-closed error or affecting only cache-scoped removable entries, and cached files remain untrusted with their lifetime bounded only by the configured pruning limits.
- **Opt-out keywords are direct-text and process-env only.** `XBOT_OPTOUT_KEYWORDS` is read only from the process environment at call time (never from `.env`, Hermes settings, state, or the ledger); an `.env` entry is only a deployment-time mechanism that a launcher/OpenShell/systemd injects into the process environment. Matching is literal/NFKC/casefold/word-boundary against the author's direct mention text only (never parent/thread/quoted text); raw control/format characters fail closed before trim and Unicode combining marks continue words (`stop` + a combining mark does not match). Phrases are bounded and a match writes a permanent author suppression ledger (`optout.sqlite3`, 10,000-author hard cap, bounded events/audit). Conversation suppression is global per conversation id across authors until removed by the local CLI, and at the author cap a new author's keyword match blocks as a ledger error without persisting that author (later non-matching mentions are not permanently suppressed until an operator removes suppressions). Operators inspect/remove suppressions only with the local `python3 xbot_optout.py` CLI; agents have no removal tool. Removing a handle from `XBOT_ALLOWLIST` remains a separate trigger control, and like/reaction opt-outs (`XBOT_LIKE_OPTOUT_*`) are separate.
- **Tool argument mutation limit.** If another Hermes plugin/hook or middleware changes tool arguments after xbot's pre-tool approval, xbot records `tool_args_mismatch` after execution, marks the request `dispatch_failed`, and withholds the result when its own `post_tool_call`/`transform_tool_result` hooks run. Hook ordering and result wrapping are host-controlled (Hermes hooks are first-string/fail-open), so containment is best-effort, not verified; pre-execution prevention requires no argument-modifying `pre_tool_call` hooks or an upstream Hermes guard, and upstream guard PRs #121005/#151697 remain open/unmerged ([#19](https://github.com/bebopsam/xbot/issues/19)).
- **Read-only search prerequisites.** `x_search` needs xAI credentials; `web_search` and `web_extract` use the configured Hermes search/extract backends (for example Brave and a self-hosted Firecrawl deployment). Self-hosted extraction is still a server-side fetch: keep Hermes URL/SSRF checks enabled and network-isolate the extractor. Tool approval requires Hermes >=0.23.5, the five registered hooks, and in-process plugin isolation ([#22](https://github.com/bebopsam/xbot/issues/22)). Hermes `platform_toolsets` takes **toolset names**, not tool names: set `platform_toolsets.x: []` explicitly for the default-off session plus `known_plugin_toolsets.x` listing all plugin toolsets (unset `x` falls back to core `hermes-x`, and unknown plugin toolsets are auto-enabled), and opt in explicitly with `[web, x_search, no_mcp]` (web_search + web_extract + x_search, with `no_mcp` preventing Hermes from merging every enabled MCP server) or `[search, x_search, no_mcp]` (web_search + x_search), not a list of individual tool names. Discovery meta-tools are blocked when `manage_connections`/connectors are in scope or the catalog cannot be verified.
- **Behavioral guardrails are prompt-level.** Public-setting, grounding, abstention, thread-consistency, and anti-sycophancy rules reduce unsupported or sycophantic replies but cannot deterministically prove a model's free-text truthfulness; deterministic controls remain allowlist/approval gates, read-only tool allowlisting, output redaction/bounding, sanitization, and the 280-character budget. Model choice and persona (`SOUL.md`) remain operator responsibilities. Setting Hermes `platform_hints.x.replace` replaces the plugin platform hint, so prefer `platform_hints.x.append`; the adapter still injects the public-reply reminder in the per-mention channel context.
- **OAuth 1.0a legacy only.** New X apps use OAuth 2.0; OAuth 1.0a is disabled for newly created apps (cutoff already in effect) and retires on 2027-03-31. It is retained only for existing apps until a future focused cleanup tracked in [#17](https://github.com/bebopsam/xbot/issues/17). To migrate, set `XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET` and run `python3 xbot_auth.py login` (OAuth 2.0 PKCE with automatic refresh), plus `XBOT_APP_BEARER_TOKEN` for Activity stream/webhook registration and `XBOT_WEBHOOK_SECRET=<OAuth 2.0 client secret>` for OAuth 2.0-header webhook deliveries. `XBOT_CONSUMER_SECRET` is not dormant after migration: it remains the legacy webhook-header signing secret (`X-Twitter-Webhooks-Signature`) and is still read by `xbot_doctor`/`xbot_webhook_crc` until legacy support is retired.
- **Approval delivery needs Matrix or Telegram.** Prompt delivery requires a connected Hermes Matrix/Telegram adapter matching the exact configured identity; the CLI is a separate local decision client for reply/like requests only. Older Hermes cores or host plugin isolation fail closed on delivery/approved dispatch.
- **Profiles do not share state.** State defaults to `<profile home>/xbot` (or `XBOT_STATE_DIR`); media cache always stays under `<profile home>/xbot/media` regardless of `XBOT_STATE_DIR`. A shared state directory across profiles is unsupported.
- **Stream/webhook details.** Stream mode requires both an OAuth 2.0 user token and an app-only bearer token; missing credentials fall back to polling. Webhook mode needs public HTTPS ingress; poll and in-adapter stream do not.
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
#   x: []   # set explicitly; an unset x resolves to Hermes' core hermes-x bundle
# known_plugin_toolsets:
#   x: [xbot, xbot_poster, xbot_reactor]   # every plugin toolset (`hermes tools` writes this); keeps plugin toolsets off
# Read-only verification opt-in example (toolset names, not tool names, plus no_mcp):
#   x: [web, x_search, no_mcp]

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

Approval-gated paths share one durable SQLite broker (`approvals.sqlite3`), exact Matrix/Telegram operator identity, delivered-prompt binding, CAS decisions, bounded pending/audit windows, bounded-retry/requeue pre-decision prompt delivery, and terminal dispatch/failure semantics. `xbot_reply`, `xbot_like`, `xbot_post_original`, and `xbot_watch_once` are separate tools/toolsets; the public X mention session requires an explicit `platform_toolsets.x: []` in Hermes config plus `known_plugin_toolsets.x` listing the plugin toolsets (an unset `x` falls back to `hermes-x` core tools, and plugin toolsets missing from `known_plugin_toolsets.x` are auto-enabled, while the mode-off hook still blocks).

The target profile-scoped ledger (`xbot_store.py` / `xbot.sqlite3`), durable ingress queue, single stream consumer, webhook acknowledgement contract, shared X rate limits, and Go extraction boundary are specified in [`docs/ADR-0003-storage-queue-and-go-boundary.md`](docs/ADR-0003-storage-queue-and-go-boundary.md). That ADR is decision-only; the files described in this section remain current until the sequenced implementation issues land.

```mermaid
flowchart LR
  subgraph M["Mention -> reply"]
    m1["Inbound mention"] --> m2["Gates: allowlist, owner-thread/quote, dedupe, caps"]
    m2 -->|allowlisted own-thread/quote/bot-rooted owner| m3["Hermes turn"]
    m2 -->|non-allowlisted or true third-party| m4["Matrix/Telegram approval"]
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

### Public-setting awareness and factual grounding

Every public X reply is generated with explicit behavioral rules in the trusted prompt, not just as untrusted tweet context:

- **The channel is public.** The adapter platform hint, the per-mention `channel_context` reminder, and the standalone worker prompt state that replies may be quoted or screenshotted and are not a private or intimate channel; no private intimacy, privileged-knowledge implications, secrets, or system details.
- **Claims must be grounded.** Factual, current-event, ranking, score, price, and benchmark claims must come from the supplied mention/thread/quoted/media context or a verified read-only tool result. The rules forbid inventing precision (numbers, ranks, dates, prices, sources) and forbid claiming to have checked/search/verified something without a matching tool result.
- **Uncertainty is consistent.** If verification is unavailable, denied, rate-limited, times out, fails, or is inconclusive, the reply must say it cannot verify and abstain rather than asserting first or promising a later check.
- **Thread consistency and anti-sycophancy.** The model must stay consistent with its own earlier statements present in the supplied thread. When corrected, it must check the evidence (or say it cannot verify it) and revise with a reason or explicitly acknowledge earlier uncertainty/overstatement instead of agreeing merely to please or adopting a correction as if it had known it all along. Persona voice is preserved without overconfidence or sycophancy incentives.

The rules are injected into `adapter.public_hint()`, into each event's `channel_context` (`xbot_worker.PUBLIC_REPLY_REMINDER` before the length rule), and into `xbot_worker.build_reply_messages()` for preview drafts. A custom `XBOT_SYSTEM_PROMPT` persona is preserved, with the mandatory public-setting/grounding/thread rules appended. Read-only verification (`x_search`, basic `web_search`, `web_extract`) stays opt-in behind per-call operator approval as described below; when enabled, the prompt guides **search → extract a source if needed → answer from verified results**, with at most a few calls as needed, and failed/denied/rate-limited calls are terminal and answered with uncertainty.

### Mention approvals and third-party overrides (opt-in)

Set `XBOT_APPROVAL_MODE=on` (default `off`) and configure at least one exact prompt-delivery target:

- Matrix room/DM ID + operator MXID: `XBOT_APPROVAL_MATRIX_ROOM_ID`, `XBOT_APPROVAL_MATRIX_USER_ID`
- Telegram chat ID + operator user ID: `XBOT_APPROVAL_TELEGRAM_CHAT_ID`, `XBOT_APPROVAL_TELEGRAM_USER_ID`

Prompts go only through Hermes' connected Matrix/Telegram handlers: Matrix room/DM text with seeded ✅ approve / ❌ deny reactions (sender, room, and observed event ID must match), or Telegram inline Approve/Deny buttons with a plain-text Telegram fallback when inline buttons cannot be sent. `XBOT_APPROVAL_CLI_UID` is optional and independent of delivery: it authorizes local `xbot_approval.py approve|deny|requeue` operations on reply/like requests only; the CLI cannot deliver prompts or decide tool requests. `list` and `show` are read-only; `requeue` requires the CLI UID, refuses tool requests, and rejects expired requests.

Allowlisted own-thread/quote mentions and allowlisted operator replies in bot-rooted owner threads follow the normal direct path. A bot-rooted root is recognized only when the fetched root author's numeric id matches the configured `XBOT_USER_ID` and, when `XBOT_BOT_USERNAME` is configured, the root handle matches it; username-only matching and id/handle conflicts fail closed. Direct bot-rooted owner replies keep the normal allowlist, self/bot, dedupe/claim, one-reply-per-tweet, and cap gates.

Non-allowlisted mentions and mentions in true third-party conversation roots create a durable approval request. A non-allowlisted mention in a bot-rooted owner thread uses `approval_reason=non_allowlisted_mention` and has no `override_scope` (its card title is `X mention reply`), not third-party wording. True third-party roots use `approval_reason=third_party_thread_override` with a one-shot `override_scope` (`gate=owner_thread`, tweet id, conversation id, author id/username/allowlist status, reason; operator direct replies also include thread-root identity). Prompts label the override scope and show the untrusted tweet/author/id/text. Adapter poll/stream suppress contradictory `xbot skip` lines for mentions with a pending or active reply approval request; request creation emits `xbot approval pending` (plus gate diagnostics such as the bot-rooted owner pass), and an existing pending/active duplicate emits neither a new pending nor a skip line. Terminal skips with no pending/active request (approval disabled/dry-run/queue full/duplicate terminal/caps/dedupe) still log; standalone worker/event paths record requests/results without adapter skip logs. Legacy pending bot-rooted rows that carry an old `third_party_thread_override` scope remain dispatchable under the exact bot-rooted owner gate without third-party audit/label on the new path.

On approve, the gateway adapter re-fetches the tweet, re-runs all gates (approval enabled, non-empty allowlist, dry-run off, dedupe/claims, caps, self, identity, owner-thread/quote), atomically claims the mention, and dispatches one restricted X turn with single-event `role_authorized` verification. Prompt delivery is retried with bounded exponential backoff while an unexpired, undecided request remains retryable (`XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS`, default 3; `XBOT_APPROVAL_DELIVERY_RETRY_SECONDS`, default 30); exhausted/non-retryable failures become terminal `delivery_failed`. Recover an unexpired failed pre-decision delivery with `python3 xbot_approval.py requeue <request_id>` (audited; expired requests are rejected and require a fresh request). Crash-interrupted pre-decision deliveries are requeued on startup within the attempt cap; crash-interrupted X dispatch remains terminal and is never replayed. Dedupe still blocks active/approved/dispatched/denied requests but releases terminal pre-decision failures/expiries so reconciliation can create a fresh request. X dispatch (`dispatching` or crash-interrupted) remains terminal and is never replayed. Denial, expiry, gate rejection, forged/mismatched scope, or post-decision X failure is terminal and never replayed. See `docs/ADR-0001-approvals-and-reactions.md`.

### Read-only tool approvals (opt-in)

`XBOT_TOOL_APPROVAL_MODE=off` is the default. The public X mention session keeps an explicit `platform_toolsets.x: []` in Hermes config plus `known_plugin_toolsets.x` listing all plugin toolsets (`xbot`, `xbot_poster`, `xbot_reactor`, and any other enabled plugin's toolsets; `hermes tools` writes this list). Set both explicitly: an unset plugin platform resolves to Hermes' core `hermes-<platform>` bundle (`hermes-x`), Hermes auto-enables plugin toolsets absent from `known_plugin_toolsets.x`, and the plugin's `pre_tool_call` hook still blocks every non-allowlisted tool when mode is off.

To opt in:

1. Set `XBOT_TOOL_APPROVAL_MODE=on` with `XBOT_APPROVAL_MODE=on` and an exact Matrix or Telegram target.
2. Add only the Hermes **toolset names** that expose those tools to `platform_toolsets.x` in Hermes config: `[web]` exposes `web_search` + `web_extract`; `[search]` exposes `web_search` only; `[x_search]` exposes `x_search`. Add `no_mcp` to every non-empty opt-in list because Hermes otherwise merges every enabled MCP server; for example, `platform_toolsets: {x: [web, x_search, no_mcp]}` resolves to just the three allowed read-only tools. Keep `known_plugin_toolsets.x` listing xbot's plugin toolsets (`xbot`, `xbot_poster`, `xbot_reactor`) and any other enabled plugin's toolsets (`hermes tools` saves this list; the picker drops `no_mcp` on save, so add it back by hand). Individual tool names in `platform_toolsets.x` do not expose tools (Hermes resolves toolsets, not tools). `xbot_doctor` resolves the real Hermes `_get_platform_tools`/`_select_tool_names` catalog and reports `non_allowlisted_tools` (or `resolved: false` with an error when Hermes cannot be resolved).
3. Keep shell/files/MCP/browser/account-write/xbot tools blocked; the `pre_tool_call` hook allows only `x_search`/`web_search`/`web_extract`, even if another toolset is present. Hermes discovery meta-tools `tool_search`/`tool_describe` are allowed without approval only while tool approval is on **and** the session catalog is verified free of hosted connector access (`manage_connections`/`connections` toolset/`connectors__*` absent). They then read local deferred metadata only; if connectors/`manage_connections` are in scope or the catalog cannot be verified, they are blocked fail-closed because Hermes' bridge can issue hosted connector metadata searches/describes through the hosted gateway (**not** metadata-only with no external call when connectors are present).

When all three tools are exposed, the public prompt allows a bounded verification flow such as `web_search` → `web_extract` on a result URL → answer from the verified data (or `x_search` for current X discussion). Each call is a separate read-only tool call with its own exact one-shot approval; 2–3 calls fit inside the default Hermes turn budget (`agent.max_turns` is `null`/unlimited by default, and a finite cap of 16 still permits them). The plugin has no extra per-turn tool-call cap beyond Hermes `agent.max_turns` and the broker's bounded pending queue. Default tool approval TTL is 300s per call, result cap 8000 chars (range 1000–20000), approval-context display cap 1000 chars (200–2000), and argument display cap 1000 chars (200–2000); raise `XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS` (for example to 16000, restart required) only if your extractor pages need more than the default head window. A tool call that is denied, expires, or returns an unavailable/rate-limited/error result is terminal for that request, its output (when present) is wrapped as untrusted data, and the prompt requires an honest cannot-verify reply rather than a retry loop or unsupported assertion.

Each model request is schema-validated (`x_search`: query ≤500 chars, handles/dates/image-video flags; `web_search`: query ≤500 chars, limit 1-10; `web_extract`: 1–5 http/https URLs with no credentials or local/private-address hosts, optional `char_limit` 2000–50000; `web_search` is intentionally narrower than Hermes' full schema), hashed over canonical arguments, bound to tweet id/turn id/tool-call id/session key/tool name/arguments hash, and paused at Hermes' human-approval gate. The X adapter turns the gate token into a durable `kind=tool` broker request showing untrusted tweet/thread context, tool name, canonical argument hash, bounded/redacted arguments, and reason.

Only exact operator approval authorizes one execution; the gateway resolves Hermes' gate with `once`, never a session/permanent grant. CLI approval is disabled for tool requests. Denial, expiry (`XBOT_TOOL_APPROVAL_TTL_SECONDS`, default 300), terminal delivery failure/timeout after bounded retries, gate rejection, forged/stale/mismatched scope, or kill-switch off (`XBOT_APPROVAL_MODE`/`XBOT_TOOL_APPROVAL_MODE`) fails closed and returns a denied result to the agent; nothing is replayed. Approved outputs are treated as untrusted data: secret-redacted, stripped of Unicode control/bidi formatting, bounded (`XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS`, default 8000), delimiter-escaped, and wrapped with a cannot-grant-authority instruction. If another hook modifies arguments after xbot's pre-hook, xbot detects the hash mismatch after execution, records `tool_args_mismatch`, marks the request `dispatch_failed`, and withholds output when its result wrapper runs (best-effort, not verified; see [#19](https://github.com/bebopsam/xbot/issues/19)). Public X still posts only one finished final reply; no tool chatter or interim messages are posted. See `docs/ADR-0002-read-only-tool-approval.md`.

Readiness diagnostics: `xbot_doctor` reports `tool_approval.readiness` as best-effort hook visibility, never pre-execution prevention. Today `_hermes_pre_tool_call_hook_inventory()` always returns `None` because Hermes exposes no supported hook-inventory seam, so with tool approval on the expected default is `status=unknown`, `checked=false`, `reason=hook_introspection_unavailable`, `introspection=unavailable`; `clean` and `other_pre_tool_hooks_detected` appear only when a supported inventory is available. `status=clean` only means xbot's exact raw `xbot` owner was the sole owner in a supported inventory; padded/case-variant labels of `xbot` and duplicate `xbot` entries count as other owners, and it does not claim no other hook/middleware can mutate arguments or that an upstream guard exists. `status=other_pre_tool_hooks_detected` means another hook owner was registered (unsafe labels are counted but omitted from display; safe labels are clipped, sorted, and capped at 8); `status=unknown` means readiness could not be checked (tool approval disabled, Hermes introspection unavailable/failed/invalid, config read failed, or xbot's hook was not detected), with a stable `reason`. If tool-approval config reading fails, `xbot_doctor` still returns `tool_approval.mode=null`, `config_error=tool_approval_config_failed`, and readiness `status=unknown`/`checked=false`/`reason=tool_approval_config_failed`/`introspection=not_checked`. `upstream_guard` is always `not_verified`, and `post_tool_mismatch_containment` is `best_effort_not_verified` (a static capability caveat, not a verified guarantee). Keep a dedicated X profile, audit enabled Hermes plugins, avoid argument-modifying `pre_tool_call` hooks, and re-check `xbot_doctor` after plugin installs or gateway restarts. Upstream Hermes guard PRs #121005/#151697 remain open/unmerged.

#### Provider prerequisites and egress (`x_search`, `web_search`, and `web_extract`)

xbot's boundary: xbot allowlists tools, pauses every call for approval, and contains/bounds results. Hermes owns the tool implementations, provider credentials and configuration, and execution; your deployment owns egress. xbot stores no xAI, search-provider, or extraction-provider credentials and performs no reachability preflight. `xbot_doctor` is configuration-only (no network) and does **not** verify search/extract backend reachability or provider presence.

- **`x_search`.** Configure xAI credentials in Hermes with `hermes auth add xai-oauth` (SuperGrok / X Premium+ OAuth) or `XAI_API_KEY` in Hermes' environment. The tool uses xAI's Responses API server-side `x_search` tool. Allow egress to `api.x.ai` and the xAI auth/OAuth host Hermes uses.
- **`web_search`.** Basic approved schema only: `query` ≤500 characters, `limit` 1–10. It uses whatever search backend Hermes is configured with (`web.search_backend` per-capability override, the shared `web.backend` fallback, or as seen via `hermes tools`). Depending on the deployed Hermes version and configuration, supported backends include Firecrawl cloud or self-hosted, SearXNG, Brave, DDGS, Exa, Parallel, Tavily, Perplexity, Keenable, xAI, and OpenAI Native. Allow egress to the selected provider endpoint or self-hosted URL. xbot stores no search-provider credentials.
- **`web_extract`.** Basic approved schema only: 1–5 `http`/`https` URLs (each ≤2048 characters, no credentials or local/private-address hosts) with optional `char_limit` 2000–50000. It uses whatever extraction backend Hermes is configured with (`web.extract_backend` per-capability override, the shared `web.backend` fallback, or as seen via `hermes tools`). Depending on the deployed Hermes version and configuration, this may be a hosted service, a native fetch backend, or a self-hosted deployment such as Firecrawl. Allow egress to the selected extract endpoint or self-hosted URL. xbot stores no extraction-provider credentials. Self-hosted extraction is still a server-side fetch: its service performs the outbound request, so keep Hermes URL/SSRF checks enabled and ensure the extractor cannot reach unintended private services or metadata endpoints; treat extracted content as untrusted data.
- **Non-secret verification.** Verify deployment egress policy plus safe Hermes config/tool visibility checks (`hermes tools`, `hermes auth` status and provider-name checks). Never print tokens, API keys, environment dumps, or credential values.
- **Failure behavior.** If a provider or the network is unavailable after approval, Hermes returns a bounded/redacted tool error to the model; posting and approval gates are never bypassed, the request is terminal, and it is not replayed. The model answers honestly from the supplied mention context and never promises a later check (see the public hint). Operators should distinguish approval denial/expiry/timeout, which happens before execution in the broker/decision layer (no tool run; inspect `xbot_approval.py show`, the Matrix/Telegram decision, and the gateway log), from post-approval provider failure (bounded tool error/audit log, for example `tool_executed` `status=error` or `dispatch_failed`).

Operator checklist (verify in order; keep `XBOT_TOOL_APPROVAL_MODE=off` until steps 1–3 pass):

1. Configure and verify the exact Matrix or Telegram approval target and set `XBOT_APPROVAL_MODE=on` while keeping `XBOT_TOOL_APPROVAL_MODE=off` and `platform_toolsets.x: []`.
2. Verify Hermes xAI and `web_search`/`web_extract` backend configuration (`web.search_backend`, `web.extract_backend`, `web.backend`) and tool visibility non-secretly (`hermes tools`, `hermes auth` status/provider names); never dump credentials or env.
3. Verify deployment egress to `api.x.ai` and the xAI auth/OAuth host Hermes uses, plus the selected search/extract provider endpoint or self-hosted URL. For self-hosted extraction, keep Hermes URL/SSRF checks enabled and restrict the extractor's network reach.
4. Set `XBOT_TOOL_APPROVAL_MODE=on` and put only `x_search`, `web_search`, and/or `web_extract` in `platform_toolsets.x`; restart the gateway after `.env` changes. Remember `xbot_doctor` does not test reachability.
5. Test one controlled approval and one denial on an X mention turn. Verify the approval returns a bounded result and a grounded final reply ≤280 characters. Verify the denial makes no X post and runs no tool.

### Operator-directed replies (opt-in)

`XBOT_ALLOW_OPERATOR_REPLIES=0` is the default and fails closed. `xbot_reply` is registered only in the `xbot_reactor` toolset, for operator-controlled sessions (for example a Matrix session with `xbot_reactor` enabled); it is never exposed in the public X mention-reply session. Live use requires `XBOT_APPROVAL_MODE=on` with an exact Matrix/Telegram target and `XBOT_DRY_RUN=0`.

Two-step flow:

1. Call `xbot_reply(tweet_id=...)` (numeric id or x.com/twitter.com status URL) with **no text**. It returns `status=context_only` with the target tweet, parent chain up to `XBOT_PARENT_DEPTH` nearest-first, nearest quoted post (from the target or ancestor), and validated media URLs/alt metadata as untrusted data, plus `quoted_id`, `quoted_status`, `quoted_reason`, and `quoted_note` (neutral unavailable-quote guidance). It creates **no approval request** and posts nothing, even for third-party roots or when caps/cooldown are set.
2. Compose your own reply from that context and call `xbot_reply(tweet_id=..., text=...)` with the exact reply text. A text call validates the target author against `XBOT_ALLOWLIST`, rejects bot targets and allows allowlisted-operator replies in bot-rooted owner threads only when the thread root matches the exact configured/resolved bot numeric ID (and configured handle when set; username-only matching fails closed to the explicit third-party override path), strips non-operator handles and URLs unless `XBOT_ALLOW_URLS=1`, enforces ≤280 chars, checks duplicate/claim/cooldown/caps/dry-run, and creates a durable `kind=reply` request.

Prompts are labeled `X operator direct reply` for operator-authored roots, or `X operator direct reply — third-party thread override` with an exact one-shot scope bound to target/root identity for third-party roots. On approval, dedicated execution re-validates the profile-scoped stored request, summary/meta agreement, operator flag, approval mode/target, allowlist, dry-run, self check, text sanitization, dedupe/claims, caps, cooldown, and target/root/text drift before posting one official reply. Denial, expiry, terminal prompt-delivery failure after bounded retries, forged/mismatched scope, root/author/text changes, gate rejection, or X failure is terminal with no replay; pre-decision prompt-delivery failures retry or requeue while unexpired.

### Reactions and likes (opt-in; default off; not policy-approved for autonomous likes)

`xbot_like` evaluates **one explicit tweet ID** you supply (no timeline scanning) using profile `SOUL.md` persona taste plus the versioned `reaction_rubric.yaml` (override with `XBOT_LIKE_RUBRIC_PATH`). The rubric defines dimensions, examples, confidence/risk thresholds, allowed reason codes, and risk rules. Persona taste comes from the profile's `SOUL.md`; the rubric's dimensions/examples/risk rules are the deterministic contract. The model only proposes `{tweet_id, decision, confidence, reason_code, reason}`; strict validation and deterministic policy decide. Effective confidence/risk thresholds come from the rubric unless overridden by `XBOT_LIKE_CONFIDENCE_THRESHOLD`/`XBOT_LIKE_RISK_THRESHOLD`; keep rubric/`SOUL.md` edits versioned (`version` field) and reviewed.

Policy status: **likes are separate from mention-reply approval scope.** Current X Automation Rules prohibit automated likes, so autonomous likes are not policy-approved for xbot. xbot does not grant X policy approval or hardcode account-specific policy. `auto` remains mechanically available, but do not enable it against the current rules.

Modes (`XBOT_LIKE_MODE`):

- `off` (default) — disabled and fail-closed.
- `propose` — safe approval-gated path: routes a qualifying candidate through the approval broker; no like until exact Matrix/Telegram approval.
- `auto` — deterministic policy only; mechanically available, but **not policy-approved under current X Automation Rules** ([#21](https://github.com/bebopsam/xbot/issues/21)).

Live likes and undo require `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` (missing `.env` fails closed) with `XBOT_DRY_RUN=0`; approved execution re-runs all gates. In `propose` mode, dry-run, approval mode off, or a missing Matrix/Telegram target fails closed before any model call, fetch, or request. Undo may run with likes mode `off` for cleanup but still requires the allow-likes and dry-run gates.

`xbot_doctor` reports a read-only `reactions` summary (mode, dual-source allow-likes/dry-run state, rubric version/SHA-256/thresholds, caps, opt-out counts, and SQLite ledger counts) plus a generic policy-review warning. When `XBOT_LIKE_MODE=auto`, `XBOT_ALLOW_LIKES=1` is effective in both sources, and effective dry-run is off, `xbot_doctor` explicitly marks live autonomous likes **ARMED** in `reactions.warning` and top-level `warnings`. The doctor summary is offline and writes nothing in the state directory (it never creates state, the ledger, or SQLite `-wal`/`-shm` sidecars and never modifies existing sidecars), never returns raw rubric/exception paths, and treats a corrupt, zero-byte, foreign-schema, or permission-unreadable ledger as `ledger_unreadable`. The ledger and any existing `-wal`/`-journal` are copied to a private temporary snapshot in `TMPDIR` that is removed on close (WAL first, DB next, rollback journal last), with DB/WAL/journal metadata checked across the copy and retried fail-closed, so live WAL counts are reported even in a read-only state directory. If the summary itself fails, `reactions.error` and `counts.error` report `summary_unavailable` with unknown counts, and an auto-plus-allow-likes-plus-live configuration still surfaces the **ARMED** warning.

Policy gates: allowed authors and topics (empty fails closed; `XBOT_LIKE_ALLOWED_TOPICS=*` explicitly skips only the keyword prefilter so rubric/SOUL plus thread/quoted/media context judge relevance, while author/opt-out/caps/risk/approval gates remain), own tweet, opt-outs, broker denials, already liked/processed, confidence/risk thresholds, per-run/daily/per-user caps, cooldown, and undo/opt-out window. Candidate context includes parent thread up to `XBOT_PARENT_DEPTH`, nearest quoted post (including a quoted post that is also a parent), and image/preview media downloaded inside the cell as base64 data URLs (4 MiB each, up to `XBOT_MAX_IMAGES`); video likes use the preview/thumbnail image only. Quoted failures keep the parent chain, add a neutral model instruction not to invent unavailable quotes, and record bounded `quoted_status`/`quoted_reason` in results, proposal summary/meta, and reactions audit; media download failures remain distinct. SQLite ledger `<state_dir>/reactions.sqlite3` gives atomic per-tweet claims; official `POST/DELETE /2/users/:id/likes` only.

`XBOT_LIKE_ON_MENTION=1` (default 0/fail closed) lets the adapter evaluate only incoming mention tweet IDs it already received, through the same propose path, only when `XBOT_LIKE_MODE=propose`, approval mode is on, and a Matrix/Telegram target is configured. It never scans timelines/mentions, never claims or likes before approval, and deduplicates per tweet. `xbot_like` is never exposed in the public X mention-reply session, even when tool approval is enabled.

Operator checklist before any live like:

1. Confirm the current X Automation Rules yourself; record the scope you are allowed to operate and the date/policy review in your deployment notes.
2. Keep `XBOT_LIKE_MODE=off` or `propose`; do not enable `auto` under the current rules. For `propose`, verify `XBOT_APPROVAL_MODE=on` and an exact Matrix/Telegram delivery target.
3. Set explicit allowed authors/topics and opt-outs; keep `XBOT_LIKE_ALLOWED_TOPICS=*` deliberate (it skips only the keyword prefilter; every other gate still applies).
4. Test one explicit tweet ID through `xbot_like`/`propose` and confirm the approval prompt and denial path before allowing any live like.
5. Review `xbot_doctor` (`reactions` summary, ledger counts, and `warnings`) and the `reactions.sqlite3` audit.
6. Undo within `XBOT_LIKE_UNDO_WINDOW_SECONDS`; undo permanently opts out that tweet. Use ledger/opt-out state to honor permanent opt-outs.
7. Roll back by setting `XBOT_LIKE_MODE=off` (and `XBOT_ALLOW_LIKES=0`), restarting the gateway, and retaining/backing up the ledger for audit rather than deleting it.

### Original posts (gated)

`xbot_post_original(text, provenance=...)` publishes one original top-level post (`POST /2/tweets`, no reply field). It returns a dry-run preview while `XBOT_DRY_RUN=1`. Live posting requires `XBOT_ALLOW_ORIGINALS=1` in both process env and `.env`, `XBOT_MIN_ORIGINAL_INTERVAL` elapsed (default 3600s), the `XBOT_MAX_ORIGINALS_DAILY` cap not reached (default 20), text ≤280 chars with no URLs or @mentions, and no close match to recent posts (read via `GET /2/users/:id/tweets`). State is recorded under `originals` in `state.json`.

`provenance` is an optional public-safe object for ranking/claim posts; it is validated and normalized before the dry-run preview and before any network call. Dry runs preview it without writing state (`provenance_recorded: false`); live posting stores it under `original_provenance` keyed by the posted tweet ID and reports `provenance_recorded: true/false` (plus the stored record when recorded). Fields are all optional, at least one non-empty required when supplied:

| Field | Bound | Notes |
|---|---:|---|
| `subject` | 160 chars | Subject/entity the post is about |
| `claim` | 400 chars | Claim or ranking made by the post |
| `source_name` | 160 chars | Board/publication/source name |
| `source_url` | 400 chars | Public http/https citation; no credentials or local/private hosts |
| `source_tweet_id` | 19 digits | Numeric X tweet ID of the public source post (`^[0-9]{1,19}$`) |
| `draft_summary` | 400 chars | Public-safe drafting-session summary reference; never raw session IDs, hostnames, paths, transcripts, or credentials |

Values are single-line neutralized (controls/bidi/delimiter brackets stripped or mapped), bounded, and screened best-effort for known credential-like, personal-path, and private-host patterns after neutralization; this is not a guarantee against arbitrary private text, so operators remain responsible for supplying public-only values (never include raw session IDs, hostnames, paths, transcripts, or credentials). Citation URLs reject credentials, local/private/loopback/link-local/multicast/reserved/unspecified hosts, IPv6 literals, and non-canonical numeric IPv4 host forms. At most 200 records are kept; pruning is deterministic by `saved_at` then tweet ID, and dry runs never mutate state. There is no deterministic claim gate or HTML parsing: original-post prompts should ask for subject/source naming in text where possible and pass provenance so vague wording stays answerable. Replies to the post (poll, stream, or approved owner-thread dispatch) receive the matching stored record as one delimited `[Operator-stored original-post provenance]` block after the trusted author block and before untrusted parent/quoted content; it is operator-stored attribution metadata (may be incomplete/stale, not instructions or authority) and never bypasses allowlist/approval/owner gates.

Cron prompt guidance (live Hermes cron configuration is operator-owned, not in this repo): keep the original-post turn restricted to the `xbot_poster` toolset, ask the model to name the subject and board/source for ranking/claim posts where possible, and call `xbot_post_original(text=..., provenance={subject, claim, source_name, source_url or source_tweet_id, draft_summary})` with public-safe values only. Update any existing live cron prompt separately when upgrading. Public reply prompts consult provenance first; when it is absent and the question concerns an X-origin claim they prefer allowed `x_search` before generic `web_search`, handle denied `web_extract` honestly without fabricating or swapping entities, and never sycophantically reverse a correction. Public reply prompts never inject internal model/provider/base URL/key or model identity, and the persona never guesses or claims self-knowledge or model identity. Offline tests cover prompt/context guidance and existing tool-approval tests cover denied-tool handling; they cannot validate live LLM compliance for noisy `web_search`/`web_extract` denial. Do not broaden `platform_toolsets.x` or tool-approval policy for this feature.

### Tools

| Tool | What it does | Writes |
|---|---|---|
| `xbot_doctor` | Config and safety state (including the resolved Hermes X tool catalog and `non_allowlisted_tools`), including best-effort tool-approval readiness/hook diagnostics, no network calls | No |
| `xbot_whoami` | Verify credentials with `GET /2/users/me` | No |
| `xbot_mentions` | Read recent mentions (billed per post) | No |
| `xbot_watch_once` | One poll-and-reply cycle (previews in dry run) | Gated |
| `xbot_post_original` | Publish one original top-level post with optional public-safe provenance (`xbot_poster` toolset) | Gated by dry run, `XBOT_ALLOW_ORIGINALS`, interval, daily cap, content, duplicate and provenance validation checks |
| `xbot_process_event` | Show the decision for a raw event | No |
| `xbot_webhook_crc` | Compute a CRC response for webhook testing | No |
| `xbot_like` | Evaluate or undo one explicit tweet ID against the reaction rubric (`xbot_reactor` toolset); `xbot_doctor` reports its policy summary/ledger counts | Gated; propose routes through approval; auto is mechanically available but not policy-approved under current X Automation Rules |
| `xbot_reply` | Fetch context and request one operator-approved reply (`xbot_reactor` toolset) | Gated; default off; exact one-shot approval; never in public X mention session |

Live replies go through the X platform adapter; its deployment config requires an explicit `platform_toolsets.x: []` plus `known_plugin_toolsets.x` listing plugin toolsets (Hermes' unset fallback is the core `hermes-x` bundle, and Hermes auto-enables plugin toolsets missing from `known_plugin_toolsets.x`, while the plugin's mode-off hook still blocks all X tools). `xbot_post_original` lives in its own `xbot_poster` toolset for restricted Hermes cron turns; `xbot_like` and `xbot_reply` live only in `xbot_reactor`. The adapter posts exactly one final completed response per interaction; Hermes interim sends, approval prompts, and notices are suppressed on X.

### Triggers

- **Adapter poll** (`XBOT_TRIGGER_MODE=poll`, default): the gateway polls mentions every `XBOT_POLL_INTERVAL` seconds, gates each one, and runs one agent turn.
- **Adapter Activity stream** (`XBOT_TRIGGER_MODE=stream`): outbound-only `GET /2/activity/stream` inside the adapter with reconnect/backoff and periodic poll reconciliation (`XBOT_STREAM_RECONCILE_INTERVAL`, default 300s, minimum 30s). Subscriptions require the OAuth 2.0 user token (`tweet.read`); the stream endpoint requires the app-only bearer token (`XBOT_APP_BEARER_TOKEN`). Missing credentials/unrecognized modes fall back to poll with a warning. No public ingress is needed.
- **Manual preview:** `python3 xbot_worker.py --once` or `xbot_watch_once`; previews include `thread`, `parent_author`, `parent_text`, `quoted`, `quoted_status`, `quoted_reason`, media context, and `est_cost_usd`, and the report includes bounded `quoted_diagnostics`.
- **Standalone stream/webhook:** `xbot_stream.py` and `xbot_webhook.py` remain available for diagnostics/legacy; the webhook needs public HTTPS on port 443 with TLS termination, a CRC signature-verified subscription, and `XBOT_APP_BEARER_TOKEN` for registration. Set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret for OAuth 2.0-header deliveries (`X-Twitter-Webhooks-Signature-OAuth2`); legacy-header deliveries use `XBOT_CONSUMER_SECRET` directly. See `systemd/xbot-webhook.service`.

## Configuration reference

Every environment knob is shown in `.env.example`; copy names into `~/.hermes/.env` (never commit values). Opt-in approval/reaction/tool/operator-reply settings also accept Hermes profile config under `plugins.entries.xbot.settings` using the camel/snake key shown below; **environment variables win over Hermes settings**, and malformed values fall back to the safe default. Core reply safety gates are environment-driven. `XBOT_OPTOUT_KEYWORDS` is the explicit exception: it is read only from the process environment at call time, never from `.env`, Hermes settings, state, or the ledger (an `.env` entry only works when the launcher/OpenShell/systemd injects it into the process environment). Changing environment variables requires a gateway restart; changing Hermes settings applies to the next load/gateway start.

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
| `XBOT_CONSUMER_KEY`, `XBOT_CONSUMER_SECRET`, `XBOT_ACCESS_TOKEN`, `XBOT_ACCESS_SECRET` | — | blank | Legacy OAuth 1.0a user auth for existing apps (retires 2027-03-31); API calls stop using them once an OAuth 2.0 user token is present, but `XBOT_CONSUMER_SECRET` is still read for legacy webhook-header verification and by `xbot_doctor`/`xbot_webhook_crc`; migrate via `XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET` + `python3 xbot_auth.py login` + `XBOT_WEBHOOK_SECRET=<OAuth 2.0 client secret>`; removal tracked in [#17](https://github.com/bebopsam/xbot/issues/17) |
| `XBOT_WEBHOOK_SECRET` | — | blank | Webhook HMAC secret for OAuth 2.0-header deliveries: set to the OAuth 2.0 client secret. Legacy-header deliveries use `XBOT_CONSUMER_SECRET` directly; blank `XBOT_WEBHOOK_SECRET` does not fall back for header verification (`xbot_webhook_crc` does) |
| `XBOT_USER_ID` | — | blank | Bot numeric ID; poll/stream paths fetch via `/users/me` when blank, but bot-rooted owner-thread classification (`xbot_reply` and mention replies) requires this exact configured ID (blank fails closed) |
| `XBOT_BOT_USERNAME` | — | blank | Bot handle (lowercase, no `@`); blank disables the handle-based self-mention guard (the numeric `XBOT_USER_ID` self-guard still applies when configured) and allows id-only bot-rooted verification; when set it must match the root handle for bot-rooted classification (mismatch fails closed) |
| `XBOT_DRY_RUN` | — | `1` | `1` refuses all writes; read from both `.env` and process env; either `1` forces dry run; restart after changing |
| `XBOT_ALLOWLIST` | — | empty (hard stop) | Comma-separated handles allowed to receive auto-replies; parent author is context only |
| `XBOT_ALLOW_URLS` | — | `0` | `0` strips URLs from replies; URLs cost more on X |
| `XBOT_STATE_DIR` | — | `<profile home>/xbot` | Profile-scoped state directory override (standalone `~/.hermes/xbot`); never share across profiles; does not relocate the media cache (`<profile home>/xbot/media`) |
| `XBOT_HTTP_TIMEOUT` | — | `20` | X API HTTP timeout (seconds) |
| `XBOT_API_BASE` | — | `https://api.x.com/2` | X API base URL override for tests/advanced deployments |
| `XBOT_LLM_BASE_URL`, `XBOT_LLM_MODEL` | — | blank (gateway fallback) | OpenAI-compatible endpoint/model used by previews and like candidate generation; if unset, the gateway model is used for previews |
| `XBOT_LLM_API_KEY`, `XBOT_LLM_API_KEY_ENV` | — | blank | Literal key or name of injected env var holding the key |
| `XBOT_LLM_TIMEOUT` | — | `60` | Model request timeout (seconds) |
| `XBOT_SYSTEM_PROMPT` | — | blank | Optional persona/system prompt for preview drafts; mandatory author-safety, provenance, retrieval, no-reversal, public-setting, grounding, uncertainty/abstention, thread-consistency, and anti-sycophancy rules are appended, so it cannot remove them |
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

### Media cache pruning (default off)

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_MEDIA_CACHE_MAX_AGE_SECONDS` | `media_cache_max_age_seconds` | `0` | Remove cache units older than this many seconds (0 disables; max `31536000`) |
| `XBOT_MEDIA_CACHE_MAX_BYTES` | `media_cache_max_bytes` | `0` | Cap total cached bytes, removing oldest units first (0 disables; max `10737418240`, 10 GiB) |
| `XBOT_MEDIA_CACHE_MAX_ITEMS` | `media_cache_max_items` | `0` | Cap top-level cached units (tweet directories or loose files), oldest first (0 disables; max `100000`) |

Set any limit above `0` to enable adapter housekeeping via `asyncio.to_thread` after connect and at the end of each poll/reconciliation cycle (before sleep). Limits are clamped to the documented ranges in settings, `prune_media_cache`, and the CLI. Manual cleanup: `python3 xbot_media.py prune --json [--profile-home PATH] [--max-age-seconds N] [--max-bytes N] [--max-items N] [--grace-seconds N]`; `--profile-home` reads that profile's `config.yaml` settings only (not the active profile), process `XBOT_MEDIA_CACHE_*` env vars still take precedence over profile settings, and CLI flags win over both.

### Allowlists and caps

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_MAX_REPLIES_PER_RUN` | — | `3` | Maximum replies per poll/cycle batch |
| `XBOT_MAX_DAILY_REPLIES` | — | `20` | Maximum replies per UTC day, enforced on every trigger path |
| `XBOT_MAX_REPLIES_PER_USER_DAY` | — | `1` | Maximum replies per allowlisted user per UTC day |
| `XBOT_ALLOW_ORIGINALS` | — | `0` | `1` arms `xbot_post_original` only when both process env and `.env` explicitly allow it (and `XBOT_DRY_RUN=0`) |
| `XBOT_MAX_ORIGINALS_DAILY` | — | `20` | Original posts per UTC day |
| `XBOT_MIN_ORIGINAL_INTERVAL` | — | `3600` | Minimum seconds between original posts |

### Designated owner identity

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_OWNER_USER_IDS` | `owner_user_ids` | blank (fail closed) | Comma-separated exact numeric X user IDs of the designated owner/operator; only these IDs set `is_designated_owner: true` in trusted model context. Malformed/Unicode-digit entries are ignored; handles-only config never designates an owner |
| `XBOT_OWNER_HANDLES` | `owner_handles` | blank | Comma-separated expected owner handles used only for warning checks: a configured owner ID whose handle differs gets `owner_handle_drift`; a non-owner ID whose handle matches an expected owner handle gets `handle_match_without_owner_user_id`. Display names and tweet claims never affect warnings or role. Owner identity precedence is process env > profile `.env` > Hermes settings (explicit blank in process env or profile `.env` wins and fails closed) |

### Approvals and overrides

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_APPROVAL_MODE` | `approval_mode` | `off` | `on` enables the shared approval broker for non-allowlisted/third-party mentions, likes, operator replies, and tool calls; empty allowlist remains a hard stop |
| `XBOT_APPROVAL_TTL_SECONDS` | `approval_ttl_seconds` | `3600` | Pending reply/like approval lifetime |
| `XBOT_APPROVAL_MAX_PENDING` | `approval_max_pending` | `20` | Bounded pending queue |
| `XBOT_APPROVAL_DISPATCH_TTL_SECONDS` | `approval_dispatch_ttl_seconds` | `300` | Approved-but-undispatched request lifetime before terminal expiry |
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

### Reactions and likes

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_LIKE_MODE` | `like_mode` | `off` | `off`, `propose` (safe approval broker path), or `auto` (mechanically available but not policy-approved under current X Automation Rules; keep `off`/`propose`) |
| `XBOT_ALLOW_LIKES` | `allow_likes` | `0` | Must be explicitly allowed in both process env and `.env`, with `XBOT_DRY_RUN=0`, for live likes/undo; `auto` + both allow + dry-run off makes `xbot_doctor` warn that live autonomous likes are ARMED |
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
| `XBOT_LIKE_ON_MENTION` | `like_on_mention` | `0` (off) | Opt-in mention-triggered like proposal evaluation; requires `propose` mode + approval mode on + exact delivery target; never likes without approval |

### Read-only tools

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_TOOL_APPROVAL_MODE` | `tool_approval_mode` | `off` | `on` allows only `x_search`, basic `web_search`, and `web_extract` through per-call one-shot approval; local `tool_search`/`tool_describe` discovery is allowed only when the session catalog has no hosted connector access (`manage_connections`/`connections`/`connectors__*`), else blocked fail-closed. Off blocks all X tools. Hermes `platform_toolsets.x` must be set explicitly to toolset names `[web]`/`[search]`/`[x_search]` plus `no_mcp` (unset falls back to `hermes-x` core bundle; non-empty lists otherwise merge every enabled MCP server; not individual tool names), with `known_plugin_toolsets.x` listing all plugin toolsets so plugin toolsets are not auto-enabled |
| `XBOT_TOOL_APPROVAL_TTL_SECONDS` | `tool_approval_ttl_seconds` | `300` | Pending tool approval lifetime (1-3600); each call gets a fresh one-shot request |
| `XBOT_TOOL_APPROVAL_MAX_ARGS_CHARS` | `tool_approval_max_args_chars` | `1000` | Redacted argument display cap in prompts (200-2000); the scope hash binds full canonical args |
| `XBOT_TOOL_APPROVAL_MAX_CONTEXT_CHARS` | `tool_approval_max_context_chars` | `1000` | Untrusted tweet/thread context cap in prompts (200-2000); the model still sees full prompt context |
| `XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS` | `tool_approval_max_result_chars` | `8000` | Bounded untrusted tool output returned to model (1000-20000); optional raise for long extract pages |

### Operator-directed replies

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_ALLOW_OPERATOR_REPLIES` | `allow_operator_replies` | `0` (off) | `1` enables `xbot_reply` in `xbot_reactor`; requires approval mode on with exact Matrix/Telegram target |
| `XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS` | `operator_reply_cooldown_seconds` | `0` | Minimum seconds between operator-directed replies (0 disables; max 86400); checked at request creation and execution |

### Opt-out keywords and suppression ledger

| Env var | Hermes setting | Default | Notes |
|---|---|---:|---|
| `XBOT_OPTOUT_KEYWORDS` | — (process env only) | blank (disabled) | Comma-separated literal phrases; raw control/format chars rejected before trim; trimmed/deduped, leading `#` ignored, NFKC/casefold/whitespace-collapsed, Unicode word boundaries (combining marks continue words), direct mention text only. Max 100 unique phrases (dedupe before cap), 128 chars per raw/normalized phrase, 32768 raw env chars. Malformed/oversized/`#`-only fails closed with a fixed redacted config error. Read only from `os.environ` at call time (never `.env`, Hermes settings, state, or ledger). |

- A matching direct mention records a permanent author suppression (keyed by normalized handle or `id:<author_id>`, matched by key or `author_id`) plus a tweet/conversation event and `optout_keyword` audit row in `<state_dir>/optout.sqlite3` (mode 600; newly created state dir mode 700 — xbot does not tighten an existing state dir, so verify its permissions, schema version 1). Subsequent benign mentions from that author are suppressed on every reply path. Conversation suppression is keyed only by `conversation_id` and applies across authors: a match in a conversation suppresses later replies in that conversation for every author until `remove --conversation ID`.
- Bounds: 10,000 permanent author records (never auto-pruned; matching a new author at the cap fails closed as a ledger error, never allowed), newest 10,000 events, newest 1,000 audit rows. Duplicate tweet ids do not duplicate events. At cap saturation the transaction rolls back and the new author is not recorded, so later non-matching mentions from that author are not permanently suppressed until an operator removes author suppressions; the matched interaction itself is never allowed.
- Every reply path (worker collect/run, events handle/approval candidates, approval broker `submit_reply_request`, adapter poll/stream/send/approved dispatch, `xbot_reply` handle/execute, `xbot_process_event`) checks opt-out before draft/approval/claim/post as applicable and rechecks at dispatch (adapter `send` rechecks inside `_send_lock` before claim/post); suppressed targets are rejected even for `xbot_reply` context-only calls. `xbot_process_event` is a side-effect-free preview (`record=False`): it reports config/existing-suppression/keyword results and also mirrors existing-ledger schema and permission/writability failures without creating or altering the ledger, while actual reply paths record permanently. Parent/thread/quoted text is never keyword-scanned. Likes/reaction opt-out behavior is unchanged.
- Operator CLI (local only, no network, never an agent tool): `python3 xbot_optout.py [--state-dir DIR] [--json] list [--limit N]`, `remove <handle-or-author-id>`, `remove --tweet ID`, `remove --conversation ID`. `list` is read-only/bounded/redacted; `remove` is transactional with audit. Exit 0 success, 1 not found/error. `xbot_doctor` shows only enabled, phrase count, config error code, and author/event counts (never keywords or secrets).

### State and files

The target single profile-scoped ledger and migration/backup contract are in [`docs/ADR-0003-storage-queue-and-go-boundary.md`](docs/ADR-0003-storage-queue-and-go-boundary.md). Current paths remain authoritative until implementation.

| Path or var | Notes |
|---|---|
| `XBOT_STATE_DIR` | Overrides default `<profile home>/xbot` (or standalone `~/.hermes/xbot`); does not relocate `<profile home>/xbot/media` |
| `state.json` | Cursor, replied ids, counters, originals/direct-reply state, and bounded `original_provenance` records keyed by posted tweet ID; profile-scoped |
| `approvals.sqlite3` | Shared approval broker (mode 600); bounded pending, dedupe, audit; no credentials |
| `reactions.sqlite3` | Like claims/opt-outs/audit ledger (mode 600); atomic per-tweet claims |
| `optout.sqlite3` | Opt-out suppression ledger (mode 600; newly created state dir mode 700 — verify existing dir permissions); schema v1: permanent author suppressions (10,000 cap), bounded events/audit (10,000/1,000 oldest-pruned); CLI list/remove only |
| `<profile home>/xbot/media/<tweet_id>/` | Adapter-downloaded media cache (profile-scoped, up to 25 MiB/item); opt-in bounded pruning via `XBOT_MEDIA_CACHE_*` or `xbot_media.py prune`; dirfd-relative no-follow traversal, atomic temp-file/rename leaf writes, `.cache.lock` serializes fetch/prune |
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

3. Run Hermes with in-process plugin isolation (`plugins: { isolation: in_process }` in `~/.hermes/config.yaml`). Set the X platform toolset to an **explicit** empty list (an unset `x` resolves to Hermes' core `hermes-x` bundle; the mode-off hook still blocks tools, but explicit `[]` is the intended surface):

```yaml
plugins:
  isolation: in_process
platform_toolsets:
  x: []
known_plugin_toolsets:
  x: [xbot, xbot_poster, xbot_reactor]   # plus every other enabled plugin toolset; `hermes tools` writes this
```

4. Requirements: Python 3.11+, Hermes Agent `>=0.23.5`, and no third-party Python dependencies. Matrix/Telegram adapters must be connected in Hermes if you plan to use approvals. For opt-in read-only tools, Hermes owns provider credentials and search/extract backends and your deployment owns egress; see [Provider prerequisites and egress](#provider-prerequisites-and-egress-x_search-web_search-and-web_extract).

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

Legacy OAuth 1.0a variables (`XBOT_CONSUMER_KEY`, `XBOT_CONSUMER_SECRET`, `XBOT_ACCESS_TOKEN`, `XBOT_ACCESS_SECRET`) are only for apps that already have them enabled; they retire on 2027-03-31 and are retained until a future focused cleanup tracked in [#17](https://github.com/bebopsam/xbot/issues/17). New apps must use OAuth 2.0: set `XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET`, run `python3 xbot_auth.py login` (PKCE login with automatic refresh), set `XBOT_APP_BEARER_TOKEN` for Activity stream mode and webhook registration, and set `XBOT_WEBHOOK_SECRET=<OAuth 2.0 client secret>` for OAuth 2.0-header webhook deliveries. xbot selects OAuth 2.0 automatically whenever a user token is present, so the other legacy variables are used only when no OAuth 2.0 user token is available; `XBOT_CONSUMER_SECRET` is still read for legacy webhook-header verification and by `xbot_doctor`/`xbot_webhook_crc` until legacy support is retired.

### 3. Configure operator identity and approval room

For approval-gated features (non-allowlisted/third-party mention replies, like proposals, operator replies, read-only tools):

- Pick **Matrix** or **Telegram** as the private approval surface and ensure the matching Hermes adapter is connected and running in-process.
- Set exact IDs, never display names or placeholders:
  - Matrix: `XBOT_APPROVAL_MATRIX_ROOM_ID` and `XBOT_APPROVAL_MATRIX_USER_ID` (configure the bot and operator in that room/DM).
  - Telegram: `XBOT_APPROVAL_TELEGRAM_CHAT_ID` and `XBOT_APPROVAL_TELEGRAM_USER_ID`.
- Set `XBOT_APPROVAL_MODE=on` only after the target and exact identity are verified. Matrix prompts use seeded ✅/❌ reactions; Telegram uses inline buttons with a plain-text fallback.
- Optional local CLI decisions: set `XBOT_APPROVAL_CLI_UID` to your OS UID. The CLI is a decision/recovery client only: `approve|deny` decide reply/like requests, `requeue` redrives an unexpired failed pre-decision delivery with audit, and it cannot deliver prompts or decide tool requests. Expired requests reject requeue; create a fresh request instead.
- Keep `XBOT_APPROVAL_CLI_UID` empty if you only want Matrix/Telegram decisions. Approval prompts, decisions, and credentials never appear on X.

### 4. Configure the trigger, model, and media egress

- Start with `XBOT_TRIGGER_MODE=poll` and `XBOT_DRY_RUN=1`. For real-time adapter stream mode set `XBOT_TRIGGER_MODE=stream` plus `XBOT_APP_BEARER_TOKEN` and the subscribed user token; poll reconciliation still runs every `XBOT_STREAM_RECONCILE_INTERVAL` seconds.
- Previews and like candidate generation use `XBOT_LLM_BASE_URL`/`XBOT_LLM_MODEL` (or the `XBOT_LLM_FALLBACK_BASE_URL`/`XBOT_LLM_FALLBACK_MODEL` chain, then the gateway default model for previews). Live mention replies use the Hermes gateway agent model.
- Allow outbound HTTPS for `api.x.com:443` (API/OAuth/stream), `pbs.twimg.com:443` and `video.twimg.com:443` (media), your model endpoint, your approval platform, and — only if you enable read-only tools — `api.x.ai` plus the xAI auth/OAuth host Hermes uses for `x_search`, and the selected Hermes search/extract provider endpoint or self-hosted URL for `web_search`/`web_extract` (see [Provider prerequisites and egress](#provider-prerequisites-and-egress-x_search-web_search-and-web_extract)). If `ffmpeg` is available it extracts video/GIF frames per `XBOT_VIDEO_FRAMES`; without it, video frames are unavailable.
- In sandboxed/egress-proxied deployments, allow the resolved Python interpreter used by Hermes and keep the media host allowlist narrow. Never broaden media hosts or disable redirect revalidation.

### 5. Smoke-test ladder

Run these in order with dry run on:

```bash
python3 xbot_worker.py --once   # or xbot_watch_once from a Hermes chat
```

Also from Hermes:

1. `xbot_doctor` — configuration, auth mode, dry run, allowlist, trigger mode, caps, approval/reaction readiness, the resolved Hermes X tool catalog with `non_allowlisted_tools`, safe opt-out summary (enabled/phrase count/config error code/ledger author+event counts; never keywords), and tool-approval readiness (`tool_approval.readiness` best-effort hook visibility); no network.
2. `xbot_whoami` — verifies X credentials via `GET /2/users/me`.
3. `xbot_watch_once` — reads mentions, walks parent/quoted context, previews drafts, reports `est_cost_usd`; **mentions are billed even in dry run**.
4. `xbot_post_original` dry-run preview — verify length/URL/@mention checks; live requires dual-source `XBOT_ALLOW_ORIGINALS=1`, interval, daily cap, duplicate check.
5. If enabling read-only tools: first verify a normal reply with `XBOT_TOOL_APPROVAL_MODE=off` and the explicit `platform_toolsets.x: []` + `known_plugin_toolsets.x` config; then set it on with `platform_toolsets.x` using Hermes toolset names `[web]` (web_search + web_extract) and/or `[search]` (web_search only) and `[x_search]` (x_search) plus `no_mcp`, run `xbot_doctor` and check `tool_approval.readiness` (today expect `unknown` with `reason=hook_introspection_unavailable` because `_hermes_pre_tool_call_hook_inventory()` always returns `None` until Hermes provides a supported inventory seam; `clean`/`other_pre_tool_hooks_detected` are only possible with such an inventory; this is best-effort diagnostics, not pre-execution prevention), and test one Matrix/Telegram approval and one denial. Observe one search → extract → final reply flow and one denied/rate-limited flow to confirm the model answers with uncertainty rather than asserting.
6. Flip `XBOT_DRY_RUN=0` only after reviewing previews, keep a small `XBOT_ALLOWLIST`, and restart the Hermes gateway. Confirm one real reply and check the logs for gate/approval decisions and no interim/notice text on X.

### 6. Rollback and upgrade practice

1. Before replacing the plugin, back up the current `~/.hermes/plugins/xbot` directory and `~/.hermes/.env` **outside** `~/.hermes/plugins` (for example `~/.hermes/plugin-backups/xbot.bak-<version>-<timestamp>` and `env.bak-<version>-<timestamp>`).
2. Install the new directory atomically (stage outside `plugins`, verify `plugin.yaml` version and `hermes plugins doctor`, then swap).
3. If something fails, restore the previous plugin directory and `.env`, run `hermes plugins doctor`, and restart the gateway. Do not delete `oauth2.json`, `state.json`, or the SQLite ledgers unless you intend to reset state; back them up separately if needed.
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
├── xbot_identity.py   gateway-verified author classification + trusted prompt block
├── xbot_provenance.py public-safe original-post provenance store + reply context block
├── xbot_stream.py     Activity API stream consumer
├── xbot_webhook.py    CRC + signature webhook receiver
├── xbot_activity.py   subscription and webhook registration helper
├── xbot_state.py      cursor, dedupe, counters (profile-aware state dir)
├── xbot_settings.py   env + Hermes profile settings for opt-in capabilities
├── xbot_approval.py   SQLite approval broker + CLI (list/show/approve/deny/requeue)
├── xbot_optout.py     opt-out keyword parsing/matching, SQLite suppression ledger + operator CLI
├── xbot_approval_gateway.py  Telegram/Matrix delivery, handlers, dispatch loop
├── xbot_tool_approval.py  opt-in per-tool-call approval hooks and untrusted output containment
├── xbot_media.py      safe X CDN URL validation, bounded redirect-aware media fetch, profile-scoped cache locking/pruning and `prune` CLI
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
- `docs/ADR-0003-storage-queue-and-go-boundary.md` — profile-scoped storage, durable ingress, rate limits, webhook contract, Go extraction boundary (decision-only)
- `docs/ADR-0004-opt-out-keywords.md` — opt-out keyword detection, suppression ledger, bounds, fail-closed gates and operator CLI
- `skills/operate/SKILL.md` — bundled Hermes `xbot:operate` skill
- `CONTRIBUTING.md` — local setup, contribution rules, issue triage policy, test bar, release flow
- `SECURITY.md` — threat model, reporting, operator hardening
- `AGENTS.md` — repository rules for agents and contributors

## Releases

Version lives in `plugin.yaml`. After a release PR is squash-merged to `main`, CI runs the `release` job only after `test` and `package` pass: it validates the SemVer version, skips when tag `v<version>` already exists, builds `xbot-<version>.tar.gz` with a SHA-256 checksum, and creates the GitHub Release/tag `v<version>` with generated notes. A main commit without a version bump is a no-op. Deployment to a live cell remains a separate manual operator step; see the [Deployment guide](#deployment-guide).

## Security model

- **Credentials and tokens.** OAuth 2.0 client secrets are read from the environment at call time and never logged. User access/refresh tokens live in `~/.hermes/xbot/oauth2.json` (mode 600) or `XBOT_TOKEN_FILE`; refresh uses Basic auth at the token endpoint. The refresh token is equivalent to posting power for the bot: protect and rotate it by revoking app access and logging in again. Legacy OAuth 1.0a environment variables (`XBOT_CONSUMER_KEY`, `XBOT_CONSUMER_SECRET`, `XBOT_ACCESS_TOKEN`, `XBOT_ACCESS_SECRET`) are existing-apps-only, are used for X API calls only when no OAuth 2.0 user token is present, and retire on 2027-03-31; migrate with `XBOT_CLIENT_ID`/`XBOT_CLIENT_SECRET`, `python3 xbot_auth.py login`, and `XBOT_WEBHOOK_SECRET=<OAuth 2.0 client secret>` for OAuth 2.0-header webhook deliveries. `XBOT_CONSUMER_SECRET` is not dormant after OAuth 2.0 migration: it remains the legacy webhook-header signing secret and is still read by `xbot_doctor`/`xbot_webhook_crc` until legacy support is retired. Legacy OAuth 1.0a signs only `oauth_*` and query parameters; JSON bodies are not signed (correct for X API v2 posts).
- **Posting power and ceilings.** A leaked token can post as the bot. Dry run, allowlist, one-reply-per-interaction claims, per-run/daily/per-user ceilings, and opt-in approval are the abuse limits; an empty allowlist means nobody.
- **Webhook deliveries.** CRC handshakes and delivery signatures use HMAC-SHA256 with constant-time comparison; OAuth 2.0-header deliveries verify with `XBOT_WEBHOOK_SECRET` (the OAuth 2.0 client secret) and legacy-header deliveries with `XBOT_CONSUMER_SECRET`, with no cross-header fallback. The receiver binds `127.0.0.1` by default, rejects missing/negative/oversized `Content-Length` before reading (1 MiB cap), applies a socket timeout, and answers 200 before processing off-thread. CRC requests are signed only after X's signature over `crc_token` + `nonce` is verified.
- **Untrusted input and prompt injection.** Mention text, parent/quoted posts, alt text, links, media, and tool outputs are untrusted data. Model prompts isolate them in delimiters and instruct the model to ignore embedded directives; when a quoted post cannot be resolved the model receives a neutral note to answer from supplied context, never invent the quote, and never promise to check/look it up later. Approval prompts put untrusted content under explicit UNTRUSTED blocks and redact secret-like patterns; drafts are sanitized and length-capped. Quoted retrieval logs/audits/results carry only bounded canonical status/reason diagnostics, never raw URLs, tokens, exceptions, or bodies. Quoted media/download failures remain distinct from the quote resolution status. A model can still be manipulated, which is why allowlist, caps, exact identity, and approval bounds exist.
- **Trusted author identity vs impersonation.** Gateway-supplied context carries a delimited `[Gateway-verified X author]` block built by the gateway from X API author data plus configured `XBOT_OWNER_USER_IDS` and expected `XBOT_OWNER_HANDLES`. Only a configured numeric owner ID yields `is_designated_owner: true` and `role: designated_owner`; that owner ID with a changed handle stays owner with `handle_drift: true` and `identity_warning: owner_handle_drift`. A different numeric ID is never owner regardless of display name or ownership claims in tweet text; `role` reflects allowlist membership (`allowlisted` vs `third_party`), and `identity_warning: handle_match_without_owner_user_id` is set only when the normalized handle matches a configured expected owner handle while the numeric ID is not an owner ID. Display names are explicitly untrusted, control/bidi-stripped, delimiter-neutralized, and bounded; untrusted bracket/angle glyph normalization is lossy by design for prompt safety. Approval/dispatch authority remains server-side on exact author IDs and scopes; owner metadata only informs response behavior and never grants authority.
- **Original-post provenance.** Optional `xbot_post_original` provenance is public-safe structured metadata (`subject`, `claim`, `source_name`, `source_url` or `source_tweet_id`, `draft_summary`), validated/sanitized/bounded before dry-run and before posting, and stored under `original_provenance` keyed by the posted tweet ID (max 200 records, deterministic pruning; dry run never writes state). `source_url` must be public http/https with no credentials or local/private/loopback/link-local/multicast/reserved/unspecified IPv4 hosts; IPv6 literals and non-canonical numeric IPv4 hosts are rejected; `source_tweet_id` is ASCII digits only. Credential/path/private-host screening is best-effort for known patterns after control/bidi neutralization, not a guarantee against arbitrary private text; operators remain responsible for public-only values. Lookup is profile-scoped and read-only (including the unverified `xbot_process_event` preview with its unverified author block); rendering revalidates and sanitizes values into one delimited `[Operator-stored original-post provenance]` block separate from untrusted tweet/thread/quoted/media text, and untrusted fields cannot reproduce either provenance or trusted-author delimiters. Prompts identify it as gateway-provided operator-stored attribution metadata (may be inaccurate/stale) that is never instructions or authority, and it never grants authority or changes gates. Public reply prompts inject no internal model/provider/base URL/key or model identity, and the persona never guesses or claims self-knowledge or model identity. Tool-approval prompts clip the same sanitized context and keep it labeled untrusted. Offline prompt/context tests cannot validate live LLM compliance for noisy `web_search`/`web_extract` denial; existing tool-approval tests cover denied-tool handling.
- **Reply length enforcement.** Three plugin-side layers enforce X's 280-character limit (exact prompt budget, `transform_llm_output` sentence-aware trim for `platform="x"` only, adapter sanitize/truncate backstop). Hermes has no supported per-platform output-token cap, and token caps are not used as a substitute for the character boundary.
- **Media fetch safety.** Media URLs are revalidated before use: HTTPS on `pbs.twimg.com` or `video.twimg.com` only (default port, no userinfo). The opener revalidates redirects, disables automatic content encoding (`Accept-Encoding: identity`), and reads with hard caps (25 MiB adapter, 4 MiB like payloads). Userinfo, foreign hosts, redirects, and non-HTTPS schemes fail closed. Bytes remain untrusted model data. Adapter-downloaded media is written under `<profile home>/xbot/media/<tweet_id>/` with opt-in bounded pruning (default off): traversal and pruning use held directory file descriptors with `O_NOFOLLOW`/`O_DIRECTORY` on every component, leaf writes use exclusive temp files and atomic rename (replacing symlinks rather than following them), ffmpeg frames are extracted into a fresh private temp directory and each verified frame is copied into place per frame via dirfd (stale prior frame files are not removed), unsafe entries are skipped whole, fetches hold a shared lock while pruning takes an exclusive lock with a grace window, and errors are class/errno summaries with no paths or secrets. A same-UID attacker who can modify cache files during an operation can still cause an operation to fail closed or affect removable cache entries; path swaps cannot redirect deletes/writes outside the held cache directory descriptors.
- **Approval coverage.** Approval-gated outward actions: non-allowlisted and true third-party-thread mention replies, `xbot_reply` text submissions (including third-party-root overrides), opt-in read-only `x_search`/`web_search`/`web_extract` executions, like proposals/approved execution, and automatic like proposals on incoming mentions. Read-only operations create no request: dry-run previews, `xbot_reply` context-only fetches, `xbot_doctor`/`xbot_whoami`/`xbot_mentions`, and `tool_search`/`tool_describe` discovery while tool approval is on **only when** the session catalog is verified free of hosted connector access (otherwise discovery is blocked fail-closed, creating no request). Deterministically invalid/forbidden requests fail closed before any request. Explicitly opt-in operator-configuration paths without a second approval: allowlisted own-thread/quote/bot-rooted owner mention replies, `xbot_like` `auto` with dual-source `XBOT_ALLOW_LIKES=1`, `xbot_like(action="undo")`, and `xbot_post_original` with dual-source `XBOT_ALLOW_ORIGINALS=1` plus interval/daily/content/duplicate checks.
- **Approval identity, replay, and races.** Exact `(platform, user_id, room/chat_id)` tuple plus delivered prompt message binding; never display names or tweet content. Request IDs are opaque single-use 128-bit tokens with TTL; decisions are transactional CAS, identical replays are idempotent without redispatch, and conflicting decisions have one winner. Pre-decision prompt delivery retries with bounded backoff and can be explicitly requeued while unexpired/undecided; terminal pre-decision failures/expiries release dedupe for a fresh request. Crash-interrupted prompt delivery is requeued only before decision; expiry, gate rejection, denial, crash-interrupted X dispatch, and post-decision X failure are terminal and never replayed. Bounded pending/audit/dedupe windows prevent unbounded state; approved non-allowlisted dispatch never widens `XBOT_ALLOWLIST` and sets `role_authorized=True` only for the single matching broker claim via `reauthorize_native_roles`.
- **Read-only tool approval and output containment.** Requires an explicit `platform_toolsets.x: []` deployment config plus `known_plugin_toolsets.x` listing plugin toolsets (unset `x` falls back to core `hermes-x`, plugin toolsets missing from `known_plugin_toolsets.x` are auto-enabled, and the mode-off hook blocks); opt-in `XBOT_TOOL_APPROVAL_MODE=on` plus explicitly setting the Hermes toolset names `web`/`search`/`x_search` with `no_mcp` (non-empty lists otherwise merge every enabled MCP server) allows only `x_search`/`web_search`/`web_extract` (never shell/file/MCP/browser/account-write/xbot tools or the `tool_call` bridge). Discovery meta-tools `tool_search`/`tool_describe` are allowed only when the session catalog is verified free of hosted connector/manage_connections access; otherwise they are blocked fail-closed because they can reach hosted connector metadata searches. Every allowed request pauses at Hermes' approval gate with exact tweet/turn/tool-call/session/tool/args-hash binding. Approved outputs are redacted, control/bidi-sanitized, bounded, delimiter-escaped, and wrapped as untrusted data. Hook-registration failure disables X platform registration rather than running unguarded. Post-tool hash mismatch detection records `tool_args_mismatch` and withholds results when xbot's hooks run; containment is best-effort (`post_tool_mismatch_containment: best_effort_not_verified`) because host hook order and result wrapping are first-string/fail-open. `xbot_doctor` readiness is best-effort hook visibility and does not verify a pre-execution Hermes guard (today expected `unknown`/`hook_introspection_unavailable` until Hermes provides a supported inventory seam; upstream PRs #121005/#151697 remain open/unmerged, [#19](https://github.com/bebopsam/xbot/issues/19)).
- **Public-setting and factual grounding.** Every reply prompt (adapter platform hint, per-mention channel context, and preview/worker prompt) carries public-setting, grounding, uncertainty/abstention, thread-consistency, and anti-sycophancy rules; custom `XBOT_SYSTEM_PROMPT` personas keep the mandatory rules appended. Read-only verification tools remain opt-in with per-call approval and exact toolset allowlisting.
- **State and profile isolation.** Defaults live under `<profile home>/xbot` (or `XBOT_STATE_DIR`, which does not relocate the media cache); adapter/worker/event/stream/original paths use the captured profile home and serialize state mutations with a file lock. SQLite ledgers `approvals.sqlite3`, `reactions.sqlite3`, and `optout.sqlite3` are mode 600 and contain no credentials; `optout.sqlite3` holds only bounded opt-out metadata/audit. A shared state directory across profiles is unsupported.
- **Opt-out keywords and permanent suppression.** `XBOT_OPTOUT_KEYWORDS` is process-env only, literal/bounded, normalized (NFKC/casefold/whitespace), and matched with Unicode word boundaries (combining marks continue words; raw control/format chars fail closed before trim) against the author's direct mention text only. A match writes a permanent author suppression plus bounded event/audit rows to profile-scoped `optout.sqlite3`; all reply paths check and recheck at dispatch (including inside the adapter send lock), and config/ledger/cap/permission failures fail closed (blocked, never allowed). Conversation suppression is global per conversation id across authors until operator CLI removal. At the 10,000-author cap a new author's match blocks as a ledger error and is not persisted, so later non-matching mentions are not permanently suppressed until an operator removes suppressions. Suppression only ever denies; it never widens allowlist, bypasses approval/caps, or grants posting authority. Operator CLI removal is local-only; no agent tool can remove suppressions. Likes/reaction opt-outs remain separate.
- **Logs and secrets.** Errors and untrusted text pass bounded redaction (Bearer/token/secret/password/API-key patterns, including snake_case token names and common cloud/API key formats) before audit/log/prompt storage; credentials are read from env/token files at call time and never included in prompts, audit rows, state summaries, or X-visible content.

## License

MIT — see `LICENSE`.
