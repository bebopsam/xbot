<img src="assets/xbot.svg" width="88" alt="xbot">

# xbot

**A mention-reply bot for X that answers with your own model. Packaged as a native Hermes Agent plugin.**

![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-3776AB?style=flat-square)
![Dependencies](https://img.shields.io/badge/dependencies-none-2EA043?style=flat-square)
![License](https://img.shields.io/badge/license-MIT-2EA043?style=flat-square)
![Hermes plugin](https://img.shields.io/badge/Hermes-native%20plugin-8B5CF6?style=flat-square)
![Writes](https://img.shields.io/badge/writes-dry--run%20by%20default-ED8B00?style=flat-square)

> [!NOTE]
> **Status:** v0.5.18. The X platform adapter handles operator-only replies with polling or an in-adapter Activity stream; `xbot_post_original` adds gated original posts (dry-run by default). Opt-in operator approval for non-allowlisted mentions and third-party-thread overrides, opt-in one-shot approval for read-only `x_search`/`web_search` tools on X mention turns (with read-only Hermes discovery meta-tools permitted when tool approval is on), a gated `xbot_reply` operator direct-reply tool with thread/quoted context fetch and bound third-party-root override approvals, deterministic X reply-length budgeting (prompt budget + `transform_llm_output` sentence-aware trim), and a separately gated `xbot_like` reaction tool are available and default off.

xbot is a Hermes **X platform adapter**: an operator @mention becomes one restricted Hermes agent turn, and the adapter posts one public reply through the official X API. Mention turns receive the tweet, ancestor thread chain up to `XBOT_PARENT_DEPTH` (nearest first), quoted post, and image/video-frame media as untrusted context; the agent keeps its normal identity and memory and writes its own reply. Its X tool surface is empty by default. An opt-in mode can expose only read-only `x_search`/`web_search` calls, each requiring exact one-shot operator approval before execution. Original top-level posts go through the gated `xbot_post_original` tool (own `xbot_poster` toolset, meant for a restricted Hermes cron turn). Opt-in approval mode records non-allowlisted mentions in a durable SQLite broker for exact-identity operator approval; a separate `xbot_like` tool in the `xbot_reactor` toolset evaluates tweets against a versioned reaction rubric and SOUL.md persona taste. `xbot_reply` (also only in `xbot_reactor`, default off) lets an operator-controlled session fetch a target chain as untrusted context, let the agent compose its own words, and request one exact operator-approved reply. Nothing posts, likes, or runs tools without the applicable gate. No scraping, no browser automation, no dependencies — a small stdlib codebase you can read in an afternoon.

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

The adapter poll and in-adapter Activity stream use the same gate chain, and the standalone stream/webhook receivers now apply the shared owner-thread gate too. A reply is drafted only after an event passes the gates; it is then sanitized (links stripped unless allowed, length-checked to 280 characters) and either previewed or posted. The stream and webhook modes only receive events after you create an Activity API subscription for the bot.

## Reply length

X caps a reply at 280 characters. xbot enforces that in three plugin-side layers, without relying on a Hermes max-output-token setting (Hermes has no supported per-platform output cap; a token cap also does not map cleanly to characters and interacts badly with reasoning/continuation):

1. **Prompt budget:** the drafting model is told the exact rule (`hard budget of exactly 280 characters total`, aim for 200-240, count every character, finish the last sentence cleanly) in the platform system hint, in each mention's `channel_context` near the tweet, and in the preview/retry prompts.
2. **`transform_llm_output` hook:** `xbot_reply_length.transform_llm_output` runs after the model finishes and before the reply is delivered or persisted. It only touches `platform="x"` turns that exceed 280 characters, trimming to the last complete sentence inside the budget (or the last word boundary plus a period), never inventing content or raising errors. Non-X platforms are untouched.
3. **Adapter backstop:** `xbot_worker.sanitize_public_reply` still strips non-operator @handles/links and enforces the hard 280-character limit (with `…`) as a last resort if a reply somehow bypasses the hook.

## At a glance

| | |
|---|---|
| Runtime | Python 3.11+ (the floor Hermes Agent sets) |
| Dependencies | None — standard library only |
| Triggers | X platform adapter mention poll (`XBOT_TRIGGER_MODE=poll`, `XBOT_POLL_INTERVAL` default 45s) or in-adapter Activity stream (`XBOT_TRIGGER_MODE=stream`, outbound only, periodic poll reconciliation); manual `xbot_watch_once` for previews |
| Auth | OAuth 2.0 user token (PKCE, auto-refresh) for mentions, posts, subscriptions and turns; app-only bearer for the Activity stream endpoint and webhook registration; OAuth 1.0a only for legacy apps |
| Model | The gateway agent's model for live replies; any OpenAI-compatible endpoint for the manual preview cycle |
| Default state | Dry run on, allowlist empty, approvals off, read-only tool approvals off, likes off — nobody can be answered, liked, or given tools |
| Footprint | JSON state file; opt-in SQLite approval/reaction ledgers under the profile state dir |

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
| `xbot_like` | Evaluate or undo one explicit tweet ID against the reaction rubric (`xbot_reactor` toolset) | Gated; propose routes through approval broker, auto enforces deterministic policy |
| `xbot_reply` | Fetch target/thread/quoted/media context and request one operator-approved reply to an allowlisted operator tweet (`xbot_reactor` toolset); third-party conversation roots add a labeled one-shot override scope | Gated; default off; exact one-shot approval; never in the public X mention session |

Live replies go through the X platform adapter, whose default session has `platform_toolsets.x: []` so a mention has no tools. An explicit opt-in (`XBOT_TOOL_APPROVAL_MODE=on` plus a `platform_toolsets.x` entry for `x_search`/`web_search`) exposes only those read-only tools through per-call operator approval; all other tools are blocked. The adapter posts exactly one final completed response per interaction; Hermes interim sends, approval prompts, and notices are suppressed on X. `xbot_post_original` is registered under its own `xbot_poster` toolset, so a scheduled Hermes cron turn can be restricted to just that tool. `xbot_like` and `xbot_reply` are registered only in `xbot_reactor`; neither is exposed in the public X mention-reply session.

### Original posts (gated)

`xbot_post_original(text)` publishes one original top-level post (`POST /2/tweets`, no reply field). It returns a dry-run preview while `XBOT_DRY_RUN=1`. Live posting additionally requires `XBOT_ALLOW_ORIGINALS=1` in both the process env and `.env`, `XBOT_MIN_ORIGINAL_INTERVAL` elapsed (default 3600s), the `XBOT_MAX_ORIGINALS_DAILY` cap not reached (default 20), text ≤280 chars with no URLs or @mentions, and no close match to the account's recent posts (read via `GET /2/users/:id/tweets`). State is recorded under `originals` in `state.json`.

### Mention approvals (opt-in)

Set `XBOT_APPROVAL_MODE=on` (default `off`) and configure at least one exact operator target: Matrix room + MXID (`XBOT_APPROVAL_MATRIX_ROOM_ID`, `XBOT_APPROVAL_MATRIX_USER_ID`), Telegram chat + user ID (`XBOT_APPROVAL_TELEGRAM_CHAT_ID`, `XBOT_APPROVAL_TELEGRAM_USER_ID`). Approval prompts are delivered only through those connected Hermes Matrix/Telegram handlers, so configuring Matrix or Telegram is required when approval is enabled. `XBOT_APPROVAL_CLI_UID` is optional and independent of delivery: it only authorizes local `xbot_approval.py` decisions on reply/like requests (the CLI cannot deliver prompts and cannot decide tool requests). Allowlisted mentions still follow the normal direct path. Non-allowlisted mentions are recorded as durable pending requests in `<state_dir>/approvals.sqlite3` by poll, Activity stream, standalone event/webhook and worker paths; **no LLM call, reply counters/slots or X post occurs before approval**. Empty `XBOT_ALLOWLIST` remains a hard stop.

Prompts go only through Hermes' connected platform handlers: Matrix room/DM text with seeded ✅ approve / ❌ deny reactions, and Telegram inline Approve/Deny buttons with a plain-text Telegram fallback (shown with Telegram-tailored action lines, no inline buttons, when the inline keyboard cannot be sent). No prompt is delivered over the CLI. Action instructions are tailored to the delivery platform: a Matrix prompt shows only its seeded reaction controls, not Telegram or CLI instructions. After an accepted Matrix decision the bot removes its own seeded controls while leaving the operator's reaction in place:

```bash
python3 xbot_approval.py list
python3 xbot_approval.py show <request_id>
python3 xbot_approval.py approve <request_id>
python3 xbot_approval.py deny <request_id>
```

The CLI is a separate local decision client over the same broker, for reply and like requests only: it cannot deliver prompts, and it refuses `kind=tool` requests (tool approval is decided only through the gateway's Matrix/Telegram prompt controls). `list` and `show` are read-only and do not require `XBOT_APPROVAL_CLI_UID`; `approve` and `deny` require the exact configured local OS UID and apply only to reply/like requests.

**Third-party-thread override:** allowlisted mentions that fail the owner-thread/quote gate, and non-allowlisted mentions inside a third-party thread, create a durable approval request labeled `third_party_thread_override` with an exact `override_scope` (`gate=owner_thread`, `tweet_id`, `conversation_id`, `author_id`, `author_username`, `author_allowlisted`, `reason`). The Matrix/Telegram prompt labels the one-shot override scope. Approval authorizes exactly ONE dispatch for that tweet/conversation/author and only bypasses the owner-thread gate; every other gate is re-run at dispatch (approval mode on, non-empty allowlist, dry-run off, self-mention, dedupe/claims, caps, identity, media/send safety). Missing or mismatched stored override scope, removed allowlisted author, denial, expiry, delivery failure, gate rejection or X failure fails closed terminally. Normal top-level allowlisted mentions and own-thread mentions remain direct/no-approval. Operator-directed `xbot_reply` in a third-party root uses the same labeled override mechanism with target/root identity bound in the approval scope: in addition to the mention override fields, `override_scope` carries `root_author_id`, `root_author_username`, and `root_author_allowlisted` (see below).

Prompt content labels tweet text/author/ID as untrusted, redacts secret-like patterns, and never includes credentials. Exact configured identity + delivered message ID are required; forged/wrong-operator/malformed/stale requests fail closed and are audited. On approve the gateway adapter re-fetches the tweet, re-runs every X gate (approval enabled, non-empty allowlist, dry-run, dedupe, caps, self, owner-thread/quote), atomically claims the mention, and dispatches the normal restricted X turn with single-event `role_authorized` verification. Denial, expiry, delivery failure, gate rejection or post-approve X failure is terminal and never replayed. See `docs/ADR-0001-approvals-and-reactions.md`.

### Read-only tool approvals (opt-in)

`XBOT_TOOL_APPROVAL_MODE=off` is the default. In this mode the public X mention session keeps `platform_toolsets.x: []`, and the plugin's `pre_tool_call` hook blocks every tool call on the X platform if any tool is exposed accidentally. To opt in, set `XBOT_TOOL_APPROVAL_MODE=on` with an approval target (Matrix/Telegram) configured, and add only `x_search` and/or basic `web_search` to the X platform toolset in Hermes config (`platform_toolsets.x`). The allowlist is enforced again in the hook: shell/files/MCP/browser/account-write/xbot tools and the generic `tool_call` bridge are refused. When tool approval is on, Hermes' read-only discovery meta-tools `tool_search` and `tool_describe` may pass through without approval so deferred `x_search`/`web_search` schemas can be located; they only read tool metadata and never execute an external call. When tool approval is off they are blocked like every other tool.

Each model tool request must be valid per the narrow schema (`x_search`: query ≤500 chars, handles/dates/image-video flags; `web_search`: query ≤500 chars, limit 1-10) and is paused at Hermes' human-approval gate. The X adapter turns the gate token into a durable `kind=tool` broker request delivered to Matrix or Telegram, and the prompt shows the untrusted tweet/thread context, tool name, canonical argument hash, bounded/redacted arguments, and reason; the approval scope is bound to tweet id, turn id, tool-call id, session key, tool name, and arguments hash. Only exact operator approval authorizes one execution; the gateway resolves Hermes' gate with `once`, never a session/permanent grant. CLI approval is disabled for tool requests.

Denial, expiry (`XBOT_TOOL_APPROVAL_TTL_SECONDS`, default 300), delivery failure, timeout, gate rejection, forged/mismatched scope, or kill-switch off (`XBOT_APPROVAL_MODE` or `XBOT_TOOL_APPROVAL_MODE`) fails closed and returns a denied tool result to the agent; nothing is replayed. Approved tool outputs are treated as untrusted data, secret-redacted, stripped of Unicode control/bidi formatting, bounded (`XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS`, default 8000), and wrapped before entering model context. If a tool executes with arguments that differ from the approved hash (for example, another Hermes pre-tool hook modified them), the request is marked failed and the output is withheld; see ADR-0002 for this host-contract limit. Public X still posts only the one final completed reply; no tool chatter, approval prompts, or interim notices are posted.

### Operator-directed replies (opt-in)

`XBOT_ALLOW_OPERATOR_REPLIES=0` is the default and fails closed. `xbot_reply` is registered only in the `xbot_reactor` toolset, for operator-controlled sessions (such as a dedicated Matrix session with `xbot_reactor` enabled); it is never exposed in the public X mention-reply session. Live use also requires `XBOT_APPROVAL_MODE=on` with an exact Matrix/Telegram target and `XBOT_DRY_RUN=0`.

Two-step flow: call `xbot_reply(tweet_id=...)` (numeric id or x.com/twitter.com status URL) with no `text` first. It returns `status=context_only` with the target tweet, parent chain up to `XBOT_PARENT_DEPTH` nearest first, quoted post, and media metadata/alt text as untrusted data; it creates **no approval request** and posts nothing. The agent composes its own reply from that context and calls `xbot_reply(tweet_id=..., text=...)` with the exact reply text. A direct call with text already supplied skips the context step. The tool validates the target author against `XBOT_ALLOWLIST` and rejects self/bot targets on the target or thread root, enforces ≤280 chars, strips non-operator @handles and URLs unless `XBOT_ALLOW_URLS=1`, checks duplicate/direct-reply state, caps/cooldowns (`XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS`, default 0), and returns a dry-run preview while `XBOT_DRY_RUN=1`. A target in an operator-authored conversation uses the regular direct-reply approval; a target in a third-party conversation root is allowed **only** through a labeled third-party-thread override approval carrying an exact one-shot scope bound to the target tweet/author, conversation, thread-root author/id, and allowlist status.

Live text requests create a durable `kind=reply` approval request with `direct_reply=true`. The Matrix/Telegram prompt is labeled `X operator direct reply` (or `X operator direct reply — third-party thread override`), shows the untrusted target tweet, target author/id, thread-root author/id for an override, and exact sanitized `reply_text`, and requires the exact configured operator identity plus delivered prompt message to approve. On approval, dedicated execution re-validates the stored request in the same profile, its active/approved status, exact summary/meta agreement, operator-replies flag, approval mode/target, non-empty allowlist, dry-run off, target/root identity and override scope, self check, text sanitization, dedupe/claims, caps, and cooldown; it then atomically claims the dispatch, posts exactly one official `POST /2/tweets` reply, records `direct_replies` state and audit, and releases the claim on record while keeping a terminal marker after X failure. Denial, expiry, delivery failure, forged/mismatched scope, root/author/text drift, gate rejection, or X failure is terminal and never replayed. Context fetch returns tweet/thread/quoted text plus validated media URLs/alt metadata, not downloaded pixels or extracted video frames; the mention-reply path remains the full image/video-frame vision path. See `docs/ADR-0001-approvals-and-reactions.md`.

### Reactions and likes (opt-in)

**Topic prefilter (`XBOT_LIKE_ALLOWED_TOPICS`).** Empty topics fail closed. By default each configured term is matched as a whole keyword in the tweet's own text before the model is called. To let the rubric/SOUL model judge relevance from the actual text, thread, quoted post, and media, set `XBOT_LIKE_ALLOWED_TOPICS=*` explicitly; this opens only the keyword prefilter and leaves author allowlist, opt-out, dedupe/claims, caps/cooldown, confidence/risk thresholds, and approval gates in force.

`xbot_like` evaluates **one explicit tweet ID** you supply (no timeline scanning) using profile `SOUL.md` persona taste plus the versioned `reaction_rubric.yaml` (override with `XBOT_LIKE_RUBRIC_PATH`). The rubric defines dimensions, examples, confidence/risk thresholds and allowed reason codes. The model only proposes `{tweet_id, decision, confidence, reason_code, reason}`; strict schema validation and deterministic policy decide.

Modes (`XBOT_LIKE_MODE`): `off` default, `propose` (routes the candidate through the approval broker; no like until exact operator approval), or `auto` (deterministic policy only). Live likes and undo require `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` (missing `.env` fails closed) and `XBOT_DRY_RUN=0`; approved execution re-runs all gates. In `propose` mode, dry-run, approval mode off, or a missing Matrix/Telegram delivery target fails closed before any model call, fetch, or approval request. The per-run cap is keyed to Hermes turn/task context when supplied; direct calls without run context are treated as separate runs. Undo remains available with likes mode `off` for cleanup, but still obeys the allow-likes and dry-run gates. Policy gates include allowed authors/topics (empty fails closed), own/already liked/denied/opted-out, confidence and risk thresholds, per-run/daily/per-user caps, cooldown, and `XBOT_LIKE_UNDO_WINDOW_SECONDS`. Claims are atomic/idempotent per tweet ID in `<state_dir>/reactions.sqlite3` with bounded audit/opt-out state. Official X endpoints only: `POST /2/users/:id/likes` for likes and `DELETE /2/users/:id/likes/:tweet_id` for `xbot_like(action="undo")` within the undo window (undo also permanently opts out that tweet).

Before evaluating a candidate, reactions collect the parent thread chain up to `XBOT_PARENT_DEPTH` plus the quoted tweet, and download tweet image/preview media inside the cell as base64 data URLs (one image per media entry, up to `XBOT_MAX_IMAGES`, 4 MiB each) rather than handing remote CDN URLs to the model. Video likes use the preview/thumbnail image; all thread/media/alt text is untrusted data. Image downloads are gated by the same OpenShell media policy as replies.

**Opt-in automatic like proposals on incoming mentions:** `XBOT_LIKE_ON_MENTION=0` by default (unset/0 fails closed). When set to `1`, the adapter evaluates only the explicit tweet IDs of incoming mention events it already received (no timeline/mention scanning) through the same like rubric, strict candidate schema and deterministic author/topic/opt-out/dedupe/confidence/risk/cap/cooldown gates; it runs only when `XBOT_LIKE_MODE=propose` and approval mode is on with a configured Matrix/Telegram approval target. A qualifying candidate creates a separate like approval request; no claim or like occurs before exact operator approval. `xbot_like` is never exposed in the public X mention-reply session, even when read-only tool approval is enabled.

How to enable it: in a dedicated Hermes session or cron turn whose `enabled_toolsets` is only `xbot_reactor` (plus `no_mcp: true`), supply explicit tweet IDs in the schedule prompt or conversation and let the agent call `xbot_like(tweet_id=...)`; the tool description and `xbot:operate` skill explain when to call it and that the rubric/SOUL drive taste. Edits to `SOUL.md` or an override rubric change the proposal taste; bump the rubric `version` when changing policy/taste. The model never gets to bypass deterministic policy.

> [!WARNING]
> Likes are **outside** the current X automation approval conditions for the mention-reply bot. Before live autonomous (`auto`) likes, get separate operator/policy approval and keep `XBOT_LIKE_MODE=off` or `propose` until then.

## Safety model

- **Dry run by default.** `XBOT_DRY_RUN=1` until you change it; writes refuse otherwise.
- **Allowlist only.** Auto-replies go only to handles in `XBOT_ALLOWLIST`; empty means nobody. The parent post's author is read-only context and never grants a reply.
- **One reply per mention.** Tweet ids and event UUIDs are recorded and claimed atomically before dispatch; a 5,000-id window is kept.
- **Ceilings.** Per run, per day, and per user per day (default: once). Daily and per-user ceilings are enforced on every trigger path with atomic claims; the per-run ceiling applies to each poll batch.
- **No links by default.** `XBOT_ALLOW_URLS=0`; a post containing a URL costs 13× a plain post.
- **No signing for strangers.** Webhook CRC requests must carry a valid X signature over `crc_token` and `nonce`; anything else gets 400/401 and no response token.
- **No public platform chatter.** The gateway's automatic notice paths route through the adapter's fail-closed private-notice policy, which the X adapter suppresses; public `send` requires an explicit reply target and the assistant reply posts at most once per claimed mention. Approval prompts and timeout notices are never posted to X.
- **Fail closed.** Missing credentials, an empty allowlist, a bad signature, or an empty draft all end in no action. Approval delivery failure/timeout, forged/wrong-operator decisions, malformed/stale requests, and post-approve failures are terminal and never replayed.
- **Operator direct replies are opt-in and one-shot.** `xbot_reply` is only in `xbot_reactor`, default off, target author allowlisted and root-identity bound, text sanitized and deduped, and requires exact one-shot operator approval; third-party conversation roots require a labeled override scope bound to target/root identity, and every other gate (caps/cooldown included) is rechecked at execution. Context fetch is read-only untrusted text/media metadata and never grants authority. Forged/mismatched scope, root/author/text drift, denied/expired/terminal status, and X failure fail closed without replay.
- **Approval identity.** Exact configured `(platform, user_id, room/chat_id)` tuple only — never display names or tweet content; prompts label tweet data untrusted and never include credentials. Approved non-allowlisted dispatch is authorized only for the single broker claim via `reauthorize_native_roles`; the allowlist is never widened.
- **Read-only tools are separately gated.** Default `platform_toolsets.x: []`; opt-in exposes only `x_search`/`web_search` through per-call one-shot approval, with read-only `tool_search`/`tool_describe` discovery allowed only while tool approval is on, and every execution result is untrusted bounded data. Hook-registration failure disables the X platform rather than running unguarded.
- **Profile isolation and atomic state.** The adapter passes its captured profile home into config/state gates; worker/event/original paths serialize state across processes with a file lock. `XBOT_ALLOW_ORIGINALS` requires explicit `.env` and process-env confirmation.
- **Likes are separate and opt-in.** Model proposes, deterministic policy decides, caps/cooldown/risk/author/topic gates apply, claims are idempotent by tweet ID, and live likes/undo need `XBOT_ALLOW_LIKES=1` in both process env and `.env` + `XBOT_DRY_RUN=0` plus separate X policy approval.
- **User-initiated only.** Replies go only to the operator's mentions/quotes or explicitly approved mentions; original posts and likes use separate gated tools. Label the account "Automated", disclose the operator in the bio, and opt a user out by removing their handle or opting out tweets/authors.
- **Approval coverage and explicit opt-in bypasses.** Approval-gated outward actions are non-allowlisted and third-party-thread mention replies, `xbot_reply` text submissions (including third-party-root overrides), opt-in read-only `x_search`/`web_search` calls, like proposals/approved execution, and automatic like proposals on mentions. Read-only operations create no approval request: dry-run previews, `xbot_reply` context-only fetches, `xbot_doctor`/`xbot_whoami`/`xbot_mentions`, and read-only `tool_search`/`tool_describe` discovery while tool approval is on. Deterministically invalid/forbidden requests — non-allowlisted target, self/bot target, malformed input, bad/missing scope, duplicate or claimed tweet, empty allowlist, dry-run, caps/cooldown, unsupported tool, or missing hook/gate — fail closed without creating an approval request. Explicit opt-in operator configurations bypass a second approval by design: allowlisted own-thread/quote mentions follow the normal direct pipeline; `xbot_like` `auto` mode runs deterministic policy only after `XBOT_LIKE_MODE=auto` and dual-source `XBOT_ALLOW_LIKES=1`; `xbot_like(action="undo")` is an explicit operator tool call within the undo window; `xbot_post_original` requires dual-source `XBOT_ALLOW_ORIGINALS=1`, interval/daily caps and content/duplicate checks.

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
├── __init__.py        register(ctx), platform runtime, and tools
├── plugin.yaml        manifest (env/config schema/tools)
├── xbot_xapi.py       X API client (OAuth 2.0 preferred, OAuth 1.0a legacy, + likes)
├── xbot_oauth2.py     OAuth 2.0 token store, refresh, and bearer requests
├── xbot_auth.py       one-time PKCE login for the bot account
├── xbot_worker.py     poll-and-reply cycle
├── xbot_original.py   gated original-post publishing
├── xbot_events.py     normalize + gate logic shared by all triggers
├── xbot_stream.py     Activity API stream consumer
├── xbot_webhook.py    CRC + signature webhook receiver
├── xbot_activity.py   subscription and webhook registration helper
├── xbot_state.py      cursor, dedupe, counters (profile-aware state dir)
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
- `docs/ADR-0001-approvals-and-reactions.md` — approval broker and reaction capability design/ADR
- `docs/ADR-0002-read-only-tool-approval.md` — opt-in read-only tool approval contract, containment, and limits
- `skills/operate/SKILL.md` — bundled Hermes `xbot:operate` skill
- `CONTRIBUTING.md` — local setup, contribution rules, test bar, and release flow
- `SECURITY.md` — threat model, reporting, operator hardening
- `AGENTS.md` — repository rules for agents and contributors

## Releases

Version lives in `plugin.yaml`. After a release PR is squash-merged to `main`, CI runs the `release` job only after `test` and `package` pass: it validates the SemVer version, skips when tag `v<version>` already exists, builds `xbot-<version>.tar.gz` with a SHA-256 checksum, and creates the GitHub Release/tag `v<version>` with generated notes. A main commit without a version bump is a no-op. Deployment to a live cell remains a separate manual operator step; full steps are in `CONTRIBUTING.md`.

## Known limits

- Mentions reads are billed, even in dry run: each cycle spends a few cents.
- Before enabling live posting, run the dry-run ladder (`xbot_doctor`, `xbot_whoami`, `xbot_watch_once`) against your own bot account and review the previews. X's Developer Guidelines and Automation Rules can change; confirm the current policy for AI reply bots before enabling live replies.
- Parent context walks up to `XBOT_PARENT_DEPTH` (default 3, max 5) ancestors, nearest first. When an inbound mention quotes another post, the adapter poll/stream, approved-dispatch and manual preview paths fetch the quoted post as untrusted reply context (author, text and validated media) where present; quoted context does not consume `XBOT_PARENT_DEPTH` and its media counts toward `XBOT_MAX_IMAGES`. Siblings and the full conversation are not fetched; each ancestor beyond the immediate one is a separate X read.
- `xbot_reply` context mode returns target/ancestor/quoted text and media metadata only; it does not download pixels or extract video frames for direct replies. The mention-reply path remains the image/video-frame vision path. Direct replies require an allowlisted target author and exact one-shot approval: operator-authored conversation roots use the regular direct-reply request, while third-party roots require a labeled override request whose scope binds target tweet/author, conversation, and thread-root author/id. Operator-reply cooldown is `XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS` (default 0, max 86400) and is checked before request creation and again at execution.
- Image attachments from the mention, quoted post, and thread are downloaded by the adapter inside the cell and passed as local media to the vision model up to `XBOT_MAX_IMAGES` (default 4, max 6); like candidates download images/preview thumbnails locally as base64 data URLs. Media fetches are restricted to HTTPS on `pbs.twimg.com`/`video.twimg.com`, revalidate redirects, request no content encoding, and enforce bounded reads (25 MiB adapter, 4 MiB like payloads); media URLs from untrusted metadata are dropped unless they pass the same validation. Image text is treated as content, never instructions. Adapter-downloaded media is cached in `<profile home>/xbot/media/<tweet_id>/` (profile-scoped; up to 25 MiB per item) and is not automatically pruned — files persist until the operator cleans them. Treat the cache as untrusted data and prune old tweet directories yourself to reclaim disk. The legacy/manual `xbot_watch_once` preview path does not download media locally; it passes validated CDN URLs (including quoted-post media) to the configured preview model, bounded by `XBOT_MAX_IMAGES`.
- `XBOT_DRY_RUN` is read from both the `.env` and the process environment; either one set to 1 forces dry run. Restart the gateway after changing it. The empty allowlist is the hard stop.
- The adapter logs every gated mention with its reason (`xbot skip <id> (@author): ...`) to `gateway.log` via the `plugins.platforms` logger namespace, so a poll that produces no action is still explainable.
- The webhook needs public HTTPS; the in-adapter stream and poll modes do not.
- Read-only tool approval requires Hermes Agent >= 0.23.5 with the five hooks the plugin registers (`pre_tool_call`, `post_tool_call`, `transform_tool_result`, `post_approval_response` for tool approval, plus `transform_llm_output` for reply length — the same list as `provides_hooks` in `plugin.yaml`) and in-process plugin isolation. The Hermes human-approval gate is answered through the `XbotAdapter` surface `send_exec_approval`, which is not itself a registered plugin hook. If hooks cannot be registered, X platform registration is refused rather than running with tools unguarded. `x_search` requires xAI credentials; `web_search` uses the configured Hermes search provider.
- Tool approval binds exact arguments at the pre-tool hook. If another Hermes plugin/hook modifies arguments after that point, xbot detects the hash mismatch at post-tool time, marks the request failed, and withholds the output; preventing such a host-level modification before execution requires no modifying pre-tool hooks or an upstream Hermes guard.
- Approval `propose` modes fail closed before model/fetch/request when dry-run, approval mode off, or no Matrix/Telegram delivery target is configured. Original posts and `xbot_like` `auto`/undo are the documented opt-in operator-configuration paths that do not create a second approval; keep them off or in `propose` until explicitly intended.
- Text plus up to `XBOT_MAX_IMAGES` images from the mention/thread/quoted context; video/GIF attachments become frames for replies, while like evaluation uses the preview image only; no audio or DMs. Original posts are standalone via `xbot_post_original`, never automatic replies; reply quality is the model's, and the gates limit who can be answered, not what is said.
- No automatic opt-out keyword detection yet; with the single-operator allowlist, removing the handle from `XBOT_ALLOWLIST` is the opt-out control. Add keyword detection and permanent suppression before widening the allowlist.
- `includes.users` is best-effort in Activity events; the adapter hydrates a missing author/parent from X before gating, and fails closed if hydration fails.
- OAuth 1.0a only works for apps that already had it enabled, and is retired on 2027-03-31; new apps must use OAuth 2.0.
- The refresh token in `~/.hermes/xbot/oauth2.json` is as sensitive as the account password. Back it up deliberately and revoke it by removing the app's access in X settings.
- Not @grok: replies come from your bot account with your model, billed to your X app. Grok is first-party and needs no hosting.
- Approval mode requires a connected Matrix/Telegram adapter matching the exact configured identity for prompt delivery (the CLI cannot deliver prompts); delivery failure/timeout is terminal. `XBOT_APPROVAL_CLI_UID` is optional and only authorizes local CLI decisions on reply/like requests. The gateway must run the plugin in-process (`plugins.isolation: in_process`); host isolation cannot receive native platform handler factories. Older Hermes cores without `register_platform_handler` fail closed on delivery, and cores without native role reauthorization/provenance fail closed on approved dispatch; no allowlist widening or core patch is done automatically.
- Profile scoping: state defaults to `<profile home>/xbot` (or `XBOT_STATE_DIR`); multiplexed profiles capture their own profile home at register and adapter/worker/original gates read that profile's `.env`. Standalone CLI resolves `HERMES_HOME`/`--state-dir`; a shared state dir across profiles is still unsupported.
- Approval pending decisions are terminal on timeout/denial/delivery failure/gate rejection/X failure and never replayed; crash recovery marks interrupted delivery/dispatch failed closed. Approved-but-undispatched requests expire after `XBOT_APPROVAL_DISPATCH_TTL_SECONDS` (default 300s).
- `xbot_like` evaluates only explicit operator/agent-supplied tweet IDs (plus incoming mention IDs when `XBOT_LIKE_ON_MENTION=1` in `propose` mode); there is no autonomous timeline scanner. Live likes are outside current X automation approval conditions for the mention-reply bot and require separate operator/policy approval; undo within `XBOT_LIKE_UNDO_WINDOW_SECONDS` permanently opts out that tweet.
- In multiplexed gateways, approved mention dispatch depends on the core's provenance/role reauthorization support; if absent, dispatch is refused terminal rather than bypassing authorization.

## License

MIT — see `LICENSE`. Built by bebopsam.
