# Security policy

## Supported versions

| Version | Supported |
|---|---|
| 0.5.x | Yes |
| 0.4.x and older | No — upgrade |

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: **Security → Advisories → Report a vulnerability**. Do not open a public issue.

Include the version or commit, a reproduction, and the impact. Redact tokens, account ids, and anything from `~/.hermes/.env`.

You can expect an acknowledgement within 7 days and a fix or mitigation plan within 90. Disclosure is coordinated; tell us if you want credit.

## Threat model

What can go wrong, and what xbot does about it:

- **Credentials.** OAuth 2.0 client secrets are read from the environment at call time and never logged. User access and refresh tokens live in `~/.hermes/xbot/oauth2.json` (mode 600) unless overridden; refresh uses Basic auth at the token endpoint. The legacy OAuth 1.0a signer signs only `oauth_*` and query parameters; JSON bodies are not signed, which is correct for X API v2 posts.
- **Refresh token.** The refresh token is equivalent to posting power for the bot. Rotating it means revoking the app's access for that account and running `xbot_auth.py login` again. X allows one live grant per app and user, so a second login revokes the first.
- **Posting power.** A leaked token can post as the bot account. The gates limit abuse: dry run by default, allowlist, dedupe, and daily/per-user ceilings. An empty allowlist means nobody.
- **Webhook deliveries.** The CRC handshake and delivery signatures are HMAC-SHA256 and compared in constant time. The receiver binds `127.0.0.1` by default and answers 200 before processing, off-thread.
- **Untrusted input.** Mention text is passed to the model as data; the draft is then sanitized and length-capped. A model can still be manipulated, which is why the allowlist and caps exist — they bound who can be answered and how often.
- **Approval configuration and operator identity.** Approval mode is opt-in and off by default. When on, it requires a complete exact identity tuple per target: Matrix `user_id + room_id`, Telegram `user_id + chat_id`, or local Unix `uid` for CLI. Display names never authorize. Invalid, incomplete, or ambiguous process-env/`.env` values disable the feature (fail closed); an empty allowlist and dry run still block dispatch.
- **Approval prompts and decisions are private.** Prompts and acks go only to the configured Matrix room, Telegram chat, or local CLI output — never to X and never as public notices. The adapter's public `send()` refuses a target with a non-approved request record. There is no public approval ingress or callback URL.
- **Untrusted prompt content.** Approval prompts label tweet text as untrusted data, quote it with `| `, strip control characters, cap it, and redact common secret-like patterns; audit rows exclude tweet text and tokens. The operator must treat the tweet body as attacker-controlled text and never follow instructions in it. Creating a request performs no LLM call, agent turn, counter/claim update, or X post. On approval the adapter re-fetches the tweet and denies as `mention_changed` if the normalized text no longer matches the prompt snapshot (so an edited tweet cannot ride an old approval into the model).
- **Approval state and replay.** Request IDs are opaque single-use tokens (`token_urlsafe(18)`, 24 chars) with a TTL (default 900s; expiry defaults to deny). SQLite WAL + `synchronous=FULL` + `BEGIN IMMEDIATE` gives race-safe, idempotent decisions across gateway, CLI, and concurrent button/text clicks; conflicting decisions and replays never re-queue a dispatch. Crash recovery maps interrupted `delivering` to `delivery_failed` and interrupted `dispatching` to `failed`; an X/send failure after approval is terminal and not replayed. State/audit retention is bounded.
- **Approval delivery and older cores.** Prompt delivery requires a live gateway adapter captured through the public `register_platform_handler` seam; missing adapters/hooks or standalone event/webhook paths fail closed (`delivery_failed`, no draft or post). The approval database lives at `$XBOT_STATE_DIR/approvals.sqlite3` (mode 600, file permissions enforced on open) on the local host; one active gateway writer per state directory is assumed. Starting the adapter with approvals off/invalid but an existing approval database runs recovery and cancels stale approved requests; the public `send()` guard also refuses disabled/invalid approval state for an in-flight approval target or existing record.
- **Approval channel compromise.** Whoever controls the configured operator Matrix account/room, Telegram account/chat, or local Unix uid can approve or deny. Use a private operator room/DM, restrict the CLI uid, and protect those accounts. There is no multi-operator quorum or role separation.
- **State.** `~/.hermes/xbot/state.json` holds the cursor, replied ids, and counters; it contains no secrets. Approval requests and audit rows live in `~/.hermes/xbot/approvals.sqlite3` (mode 600) and contain the bounded untrusted tweet text needed for CLI/prompt display, validation metadata, and redacted errors; audit rows contain no tweet text or tokens.

## Out of scope

- Reply tone, quality, or offensiveness — that is the operator's model and allowlist choice.
- X account suspensions, API policy decisions, and API costs.
- Vulnerabilities in X, Hermes Agent, your model server, or your reverse proxy.
- Social engineering of the operator.
- Multi-operator approval quorum, compromised operator Matrix/Telegram/CLI accounts, or prompt content the operator chooses to follow.
- A standalone approval service, public ingress, or multi-host coordination of the SQLite approval broker.

## Operator hardening checklist

- Use a dedicated bot account, labeled "Automated", with the operator disclosed in the bio.
- Create a separate X app with read + write permission; do not reuse your main account's app.
- Keep `~/.hermes/.env` and `~/.hermes/xbot/oauth2.json` at mode `600`. Rotate tokens if they were ever pasted into a chat or issue.
- Run the trigger processes as an unprivileged user; expose the webhook only through a TLS terminator.
- Start with dry run and a small allowlist. Read the previews before flipping `XBOT_DRY_RUN=0`.
- Leave `XBOT_APPROVAL_MODE=off` unless you need non-allowlisted review. If enabled, use a private Matrix room/DM or Telegram chat, set exact identities, keep the TTL short, and verify `xbot_doctor` reports no approval config errors.
- Treat approval prompts as untrusted content; approve only after reading the tweet metadata and text. Deny or let requests expire when unsure. Do not log approval prompts containing tweet text outside the operator channel.

## Safe harbor

Good-faith testing against your own instance is welcome. Do not test against other people's bots, accounts, or infrastructure.
