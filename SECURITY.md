# Security policy

## Supported versions

| Version | Supported |
|---|---|
| 0.5.x | Yes |
| older | No — upgrade |

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: **Security → Advisories → Report a vulnerability**. Do not open a public issue.

Include the version or commit, a reproduction, and the impact. Redact tokens, account ids, and anything from `~/.hermes/.env`.

You can expect an acknowledgement within 7 days and a fix or mitigation plan within 90. Disclosure is coordinated; tell us if you want credit.

## Threat model

What can go wrong, and what xbot does about it:

- **Credentials.** OAuth 2.0 client secrets are read from the environment at call time and never logged. User access and refresh tokens live in `~/.hermes/xbot/oauth2.json` (mode 600) unless overridden; refresh uses Basic auth at the token endpoint. The legacy OAuth 1.0a signer signs only `oauth_*` and query parameters; JSON bodies are not signed, which is correct for X API v2 posts.
- **Refresh token.** The refresh token is equivalent to posting power for the bot. Rotating it means revoking the app's access for that account and running `xbot_auth.py login` again. X allows one live grant per app and user, so a second login revokes the first.
- **Posting power.** A leaked token can post as the bot account. The gates limit abuse: dry run by default, allowlist, dedupe, and daily/per-user ceilings. An empty allowlist means nobody.
- **Webhook deliveries.** The CRC handshake and delivery signatures are HMAC-SHA256 and compared in constant time. The receiver binds `127.0.0.1` by default, rejects missing/negative/oversized `Content-Length` before reading (1 MiB cap), applies a socket timeout, and answers 200 before processing off-thread.
- **Untrusted input.** Mention text, thread/quoted context, alt text, and media are passed to the model as delimited untrusted data with explicit ignore-embedded-directives instructions; the draft is then sanitized and length-capped (non-operator handles stripped). A model can still be manipulated, which is why the allowlist and caps exist — they bound who can be answered and how often.
- **State and profile isolation.** `~/.hermes/xbot/state.json` holds the cursor, replied ids, and counters; profile-scoped defaults live under `<profile home>/xbot` (override `XBOT_STATE_DIR`). Adapter, worker, event, stream, and original-post paths read the captured profile's `.env` and serialize state mutations across processes with a file lock. Optional SQLite ledgers `approvals.sqlite3` and `reactions.sqlite3` are mode 600, profile-scoped, and contain no credentials. They hold bounded pending/audit/state windows and untrusted tweet summaries clipped and redacted.
- **Approval forgery/identity.** Approval decisions require the exact configured `(platform, user_id, room/chat_id)` tuple (Matrix MXID/room, Telegram user/chat ID, CLI OS UID), never display names or tweet content. Telegram/Matrix decisions must also match the delivered prompt message ID and chat. Forged/wrong-operator/malformed/stale/ambiguous requests are rejected unchanged and audited. Prompt buttons/reactions never carry secrets, and prompts sent to E2EE/private chats still label tweet content as untrusted.
- **Approval replay/races/crash.** Request IDs are opaque single-use 128-bit tokens with TTL; decisions are CAS transactional, identical actor/action replays are idempotent without redispatch, and concurrent approve/deny yields one winner. Delivery failure/timeout, expiry, gate rejection, denial, crash-interrupted dispatch and post-approve X failure are terminal and never replayed. A 5,000-row dedupe window blocks duplicate tweets/event UUIDs; bounded pending/audit limits prevent unbounded state.
- **Approval authorization.** Approved non-allowlisted mentions never widen `XBOT_ALLOWLIST`. Dispatch re-fetches the tweet, re-runs all reply gates, atomically claims the mention, and sets `role_authorized=True` only for the single matching broker claim via `reauthorize_native_roles` (tweet, author, conversation, owner). Older cores or multiplex setups without that provenance fail closed; no public X prompt or fallback notice is created. Empty allowlist remains a hard stop and no LLM/counters/reply run before approval.
- **Read-only tool approval (opt-in).** The public X mention session defaults to `platform_toolsets.x: []`. Opt-in `XBOT_TOOL_APPROVAL_MODE=on` (with an approval target configured) allows only `x_search` and basic `web_search`; read-only Hermes discovery meta-tools `tool_search` and `tool_describe` are allowed without approval while mode is on so deferred `x_search`/`web_search` schemas can be discovered (they only read tool metadata and execute nothing externally; mode off blocks them). Shell/file/MCP/browser/xbot tools and the `tool_call` bridge are blocked. Every request is validated, bound to exact tweet/turn/tool-call/session/tool-name/arguments-hash, and paused at Hermes' approval gate. The X adapter converts the gate token into a durable `kind=tool` broker request delivered to exact Matrix/Telegram operator identity; CLI cannot decide tool requests. Only operator approval resolves Hermes with `once`; denial, expiry, delivery failure, timeout, gate rejection, forged/mismatched scope, or a disabled kill switch fails closed with a denied result and no replay. Hook registration/controller failure disables X platform registration rather than exposing tools unguarded; Hermes >= 0.23.5 is required. Tool arguments are re-hashed after execution; if another host hook modified them, the request is marked `dispatch_failed`, the output is withheld from the model, and the mismatch is audited (pre-execution prevention requires no modifying pre-tool hooks or an upstream Hermes guard).
- **Untrusted tool output.** Successful tool results are treated as untrusted data: secret-like values are redacted (including access/refresh tokens, client secrets, cloud/API key formats), Unicode control/bidi formatting is removed, output is bounded (`XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS`), delimiter-injection markers are neutralized, and the result is wrapped with an explicit cannot-grant-authority instruction. Tool output never grants approval or posting authority.
- **Operator direct replies (opt-in).** `xbot_reply` is registered only in the `xbot_reactor` toolset and is never exposed to the public X mention-reply session. `XBOT_ALLOW_OPERATOR_REPLIES=off` is the default and fails closed; live use also requires approval mode on with an exact Matrix/Telegram target and `XBOT_DRY_RUN=0`. A call without text returns read-only untrusted context (target tweet, ancestor chain up to `XBOT_PARENT_DEPTH`, quoted post, media URLs/alt text) and creates no approval or post. A call with text validates an allowlisted-operator target and operator-authored conversation root (rejecting the bot's own tweets), strips non-operator handles and URLs unless `XBOT_ALLOW_URLS=1`, enforces ≤280 chars, dedupe/claims, and dry-run, then creates a durable `kind=reply` one-shot approval request whose summary/meta must agree on the exact reply text and target. Only exact configured operator identity plus the delivered prompt message can approve; execution re-fetches and re-runs every gate, posts exactly one official `POST /2/tweets` reply, records `direct_replies`, and is terminal on denial/expiry/delivery failure/gate rejection/API failure. Context-fetch mode returns only text/media metadata/alt, not downloaded pixels or video frames; image/video-frame vision remains on the mention-reply path.
- **Prompt injection (approvals and reactions).** Tweet text, author handles, alt text, links, and tool outputs are untrusted data. Operator prompts put them under an explicit UNTRUSTED block; model prompts isolate them in data blocks and instruct the model to ignore embedded directives. Models only propose structured reaction candidates; strict schema validation (exact keys, matching tweet ID, allowed reason code, bounded reason, 0..1 confidence) and deterministic policy decide. Model output can never authorize a reply, raise caps, bypass author/topic/opt-out/risk/confidence gates, or access tools in the default public mention-reply session (`platform_toolsets.x: []`; `xbot_like` is only in `xbot_reactor`; opt-in X tools are limited to the approved read-only surface above).
- **Reaction policy/state.** Likes are opt-in (`XBOT_LIKE_MODE=off` default), default-off/empty allowed authors/topics fail closed, and live likes/undo require `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` with `XBOT_DRY_RUN=0`; missing `.env` confirmation fails closed. Atomic per-tweet claims in SQLite prevent duplicates/races; caps, cooldown, risk threshold, opt-outs, broker denials, and undo window are rechecked at execution. X API errors are terminal and redacted. Undo within the window uses the official DELETE endpoint and permanently opts out that tweet; undo may run with likes mode `off` for cleanup but still requires the allow-likes and dry-run gates. Likes are outside current X automation approval conditions and require separate operator/policy approval before live autonomous use.
- **Secrets in logs/audit.** Errors and untrusted text pass bounded redaction (`Bearer`/token/secret/password/API-key patterns, including snake_case token names and common cloud/API key formats) before audit/log/prompt storage; credentials are read from env/token files at call time and never included in prompts, audit rows, state summaries, or X-visible content. OAuth error bodies and stream/webhook/worker errors are redacted.

## Out of scope

- Reply tone, quality, or offensiveness — that is the operator's model and allowlist choice.
- X account suspensions, API policy decisions, and API costs.
- Vulnerabilities in X, Hermes Agent, your model server, or your reverse proxy.
- Social engineering of the operator.

## Operator hardening checklist

- Use a dedicated bot account, labeled "Automated", with the operator disclosed in the bio.
- Create a separate X app with read + write permission; do not reuse your main account's app.
- Keep `~/.hermes/.env` and `~/.hermes/xbot/oauth2.json` at mode `600`. Rotate tokens if they were ever pasted into a chat or issue.
- Run the trigger processes as an unprivileged user; expose the webhook only through a TLS terminator.
- Start with dry run and a small allowlist. Read the previews before flipping `XBOT_DRY_RUN=0`.
- For approvals, configure exact Matrix/Telegram targets and/or `XBOT_APPROVAL_CLI_UID`; keep `XBOT_APPROVAL_MODE=off` until verified. Run the gateway in-process (`plugins.isolation: in_process`) so native platform handlers can deliver prompts; never share one state directory across profiles.
- For read-only tool approval, keep `XBOT_TOOL_APPROVAL_MODE=off` and `platform_toolsets.x: []` until you need it; then enable both together with a configured Matrix/Telegram approval target and verify one controlled approval/denial. Prefer `x_search`/`web_search` only and confirm no other Hermes plugin registers a `pre_tool_call` argument-modifying hook.
- For operator direct replies, keep `XBOT_ALLOW_OPERATOR_REPLIES=0` until approval mode and an exact Matrix/Telegram target are verified; `xbot_reply` lives only in `xbot_reactor` and creates one-shot approvals for exact text after the agent reads the returned untrusted context.
- For reactions, keep `XBOT_LIKE_MODE=off` or `propose`, set explicit allowed authors/topics, and get separate X policy/operator approval before enabling `XBOT_ALLOW_LIKES=1` + `auto`. Keep rubric/SOUL.md edits versioned (`version` field) and review them; treat a profile-writable rubric path as trusted operator input.
- Do not put secrets in tweet text or rubric examples; prompts/audit redact common patterns but public tweet content is still public.

## Safe harbor

Good-faith testing against your own instance is welcome. Do not test against other people's bots, accounts, or infrastructure.
