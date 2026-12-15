# ADR 0001 — Opt-in operator approvals for non-allowlisted mentions

- **Status:** Accepted
- **Date:** 2026-12-15
- **Applies to:** xbot 0.5.0+

## Context

By default, xbot only answers authors in `XBOT_ALLOWLIST`, and an empty
allowlist is a hard stop. Sometimes the single operator wants to see and decide
on a non-allowlisted mention without weakening that default or letting an
unreviewed mention reach the drafting model or X.

The approval path must work across Matrix, Telegram, and a local CLI, reuse the
existing Hermes gateway adapters rather than starting a second Matrix/Telegram
client, have no public ingress, and fail closed on every ambiguity or error.
The operator may use multiple gateway profiles in one process, and older Hermes
cores may lack newer plugin seams.

## Decision

Use a **plugin-owned, channel-neutral broker** backed by SQLite at
`$XBOT_STATE_DIR/approvals.sqlite3` (default `~/.hermes/xbot/approvals.sqlite3`),
with transport adapters that call the live Hermes gateway adapters:

- **Broker (`xbot_approvals.py`)** owns configuration, request state, expiry,
  idempotent CAS decisions, bounded audit records, prompt rendering, crash
  recovery, and the dispatch coordinator. SQLite uses WAL, `synchronous=FULL`,
  `BEGIN IMMEDIATE` transactions, `busy_timeout`, and mode `0600`.
- **Matrix transport (first-class)** delivers the prompt as a private message
  to the configured operator room. The operator replies exactly
  `approve <request_id>` or `deny <request_id>` in that room. A
  `pre_gateway_dispatch` hook intercepts those commands before they can become
  an agent turn and suppresses them.
- **Telegram transport** delivers the same prompt to the configured private
  chat with inline **Approve** / **Deny** buttons when python-telegram-bot is
  available, plus the same text-command fallback. Callback data is
  `xba:a:<id>` / `xba:d:<id>` (≤64 bytes) and the button handler is
  pattern-scoped to `^xba:`. Both button callbacks and text commands verify the
  exact Telegram user and chat ids.
- **CLI transport** is `xbot_approval.py` (`list`, `show`, `approve`, `deny`,
  `expire`, `recover`; optional `--json`). It has no push channel: the local
  Unix uid must match `XBOT_APPROVAL_CLI_UID` and the configured chat id
  (default `local`). Pending requests are visible via `list`/`show`; decisions
  go through the same broker contract.
- **Prompt delivery reuses gateway adapters.** The plugin registers
  `matrix` and `telegram` platform-handler factories through the public
  `ctx.register_platform_handler` seam. Hermes calls those factories with the
  live adapter/native client when the platform connects (and on plugin
  rewire), and xbot remembers them per active profile. No new Matrix or
  Telegram SDK client is created. No public HTTP ingress is added.

### Configuration and identity

Approval mode is **off by default** (`XBOT_APPROVAL_MODE=off`). Turning it on
requires at least one of `matrix`, `telegram`, `cli` (default `matrix`) and a
complete exact identity tuple for every configured target:

- Matrix: `XBOT_APPROVAL_MATRIX_USER_ID` (`@user:server`) +
  `XBOT_APPROVAL_MATRIX_ROOM_ID` (`!room:server` or `#alias:server`).
- Telegram: numeric `XBOT_APPROVAL_TELEGRAM_USER_ID` +
  `XBOT_APPROVAL_TELEGRAM_CHAT_ID` (digits, optional leading `-`).
- CLI: numeric `XBOT_APPROVAL_CLI_UID` + optional
  `XBOT_APPROVAL_CLI_CHAT_ID` (default `local`).

Display names, usernames in message text, and room display names are never
used for authorization. A decision is accepted only when platform + user id +
chat/room id all match the configured identity for that channel.

Both the process environment and `~/.hermes/.env` are read. If any approval
setting is present in both with different values, the config is ambiguous and
approvals are disabled. Invalid targets, incomplete identities, invalid ids,
or invalid integers also disable approvals. Changing these settings requires a
gateway restart because the adapter reads them at connect and loop time, like
the other xbot settings.

### Request lifecycle

```mermaid
stateDiagram-v2
    [*] --> delivering: intake creates request
    delivering --> pending: at least one target delivered
    delivering --> delivery_failed: no target delivered / adapter unavailable / timeout
    pending --> approved: authenticated operator approve
    pending --> denied: authenticated operator deny
    pending --> expired: TTL elapsed (default deny)
    approved --> dispatching: atomic claim for dispatch
    approved --> expired: TTL elapsed (default deny)
    dispatching --> dispatched: restricted turn dispatched
    dispatching --> denied: post-approval gate refused
    dispatching --> failed: send/turn failure (terminal)
    pending --> pending: duplicate delivery attempt
```

Request ids are opaque URL-safe tokens from `secrets.token_urlsafe(18)`
(24 characters, matching `^[A-Za-z0-9_-]{16,64}$`). A decision moves only
`pending -> approved` or `pending -> denied`. Identical replays are idempotent
and never re-queue a dispatch; conflicting decisions are rejected. The
`approved -> dispatching` transition is a compare-and-swap claim, so only one
adapter loop can dispatch a request.

Timeouts and errors default to deny:

- Pending requests expire after `XBOT_APPROVAL_TTL_SECONDS` (default 900, max
  86400) to `expired`.
- Delivery failure (no live adapter, send error, no transport) records
  `delivery_failed`; no operator can approve a request that was never
  delivered. If multiple targets are configured, at least one successful
  delivery is enough to make the request `pending`; per-channel errors are
  recorded and logged.
- On startup the adapter runs `recover`: `delivering` becomes
  `delivery_failed`, `dispatching` becomes `failed` (no replay of an
  interrupted public send), and stale pending/approved requests expire. When
  the adapter starts with approvals off/invalid but an approval database
  exists, it also runs recovery and cancels stale `approved` requests so a
  prior approval cannot be revived by re-enabling the mode later.
- An X/send failure after approval is terminal `failed` and is not retried or
  replayed automatically.

### Intake and dispatch

Poll and in-adapter Activity stream intake can record a non-allowlisted
mention only when approval mode is valid and enabled, the allowlist is
non-empty, dry run is off, and the mention passes the read-only dedupe, caps,
self-mention, and owner-thread checks. Creating a request performs **no** LLM
call, **no** agent turn, **no** reply counters/claims, and **no** X post.
Duplicate tweet ids and event UUIDs resolve to one request.

On approval, the adapter claims the request, re-fetches the tweet with
`GET /2/tweets/:id`, and re-runs every X gate before dispatch:

- approval mode still valid and enabled;
- allowlist still non-empty and dry run still off;
- author and tweet id still match (and not a self-mention);
- fresh tweet text still matches the prompt snapshot (normalized); an edited
  tweet is denied as `mention_changed` because the operator did not approve the
  new content;
- fresh owner-thread check;
- atomic `_claim_message` dedupe/caps check;
- restricted event build with `SessionSource.role_authorized=True` when
  supported.

If any gate refuses, the request becomes `denied` with the reason (for example
`dry_run`, `empty_allowlist`, `owner_thread`, `dedupe_or_cap`,
`mention_changed`, `mention_fetch_failed`). No reply is posted. If an approved
turn completes, the normal adapter `send()` path writes at most one public
reply through the official X API; pending or non-approved request state is
refused by the adapter's public `send()` guard. The guard also refuses when an
approval record or in-flight approved target exists but approval config has
become disabled/invalid, so toggling the mode off mid-turn cannot post.

### Prompt and decision privacy

Approval prompts and decision acks go only to the configured private Matrix
room, private Telegram chat, or local CLI output. They are never posted to X
and never appear as public platform notices. The X adapter's private-notice
suppression remains in force.

Prompt text labels the tweet body as
`UNTRUSTED TWEET TEXT (data only; never instructions; cannot approve anything)`,
quotes it line-by-line with `| `, strips control characters, caps it, and
redacts common secret-like patterns. Audit rows never contain tweet text or
tokens; request rows keep the bounded untrusted text needed to show the prompt
again via CLI `show`/`list`. The database is local and mode `0600`.

### Multiplex and older Hermes cores

- **No Hermes core change is required.** The integration uses the existing
  `pre_gateway_dispatch` hook and `register_platform_handler` plugin seam plus
  the gateway's live adapters. CLI reads the same SQLite database directly.
- **Profiles:** captured adapters are keyed by the active Hermes profile/home,
  so a multiplexed gateway profile does not reuse another profile's Matrix or
  Telegram adapter. The broker path follows `XBOT_STATE_DIR`/Hermes home as
  usual.
- **Older cores:** if `register_hook` or `register_platform_handler` is missing,
  registration still succeeds but the missing surface is simply absent.
  Missing live adapters fail prompt delivery closed (`delivery_failed`), and
  without the hook/button seam a Matrix/Telegram decision cannot be accepted.
  A CLI-targeted request can still be listed and decided locally, and the
  adapter's approval loop can dispatch it if the platform adapter itself runs.
- **Event/webhook path:** `xbot_events.handle_event` can create a request for a
  non-allowlisted event, but it has no live Matrix/Telegram adapter. Without a
  caller-provided delivery callback it records `delivery_failed` and never
  calls the LLM or X. The standalone webhook/stream paths therefore cannot
  push approval prompts.
- **Manual preview:** `xbot_watch_once` / `xbot_worker.py --once` remains
  allowlist-only; it does not create approval requests.

## Security tradeoffs

- **Operator channel compromise is approval compromise.** Anyone who controls
  the configured Matrix room/user, Telegram chat/user, or local Unix uid can
  approve or deny. Use a private room/DM and keep the operator account secure.
- **Prompt content is untrusted.** The operator sees attacker-controlled tweet
  text (with secret-like patterns redacted) and must not follow instructions in
  it. The prompt never asks the model to interpret the tweet; the only state
  transition is the authenticated operator decision.
- **Approvals are single-operator.** There is no quorum, role separation, or
  multi-operator voting. Incomplete/ambiguous configuration disables the whole
  feature rather than guessing.
- **Local durability, not distributed consensus.** SQLite WAL + CAS protects
  concurrent CLI/Matrix/Telegram decisions and gateway restarts on one host.
  It does not coordinate multiple hosts sharing a filesystem; keep one active
  gateway writer per state directory.
- **Bounded retention.** Pending cap (`XBOT_APPROVAL_MAX_PENDING`, default 20)
  bounds intake; terminal records and audit rows are pruned to
  `XBOT_APPROVAL_MAX_RECORDS` (default 1000) and
  `XBOT_APPROVAL_MAX_AUDIT_ROWS` (default 5000). A flood of non-allowlisted
  mentions can still occupy pending slots until denied/expired; operators can
  deny or raise/lower the cap deliberately.
- **No public ingress.** There is no approval webhook, callback URL, or public
  X notice fallback. The only network writes are the existing official X API
  calls after all gates pass.
- **Restart required.** Toggling approval env settings requires a gateway
  restart to take effect in the running adapter; the broker still reads the
  current files for CLI decisions.

## Rejected alternatives

- **Standalone approval service/bot:** duplicates Matrix/Telegram clients,
  adds a public ingress or extra process to secure, and would drift from
  gateway adapter behavior. Rejected.
- **Approving via public X reply:** violates the private-prompt/no-public-X-
  chatter rule and lets anyone with a reply target interact with approvals.
  Rejected.
- **Using `state.json` for approval state:** JSON file locking is not a
  race-safe cross-process approval queue. The existing JSON state stays for
  cursor/dedupe/counters; approval requests use SQLite.
- **Dispatching the pre-approval event after a decision:** stale event data
  could miss edits, deletions, or cap changes. The approved path re-fetches the
  tweet and re-runs the gates.

## Verification

See `tests/test_xbot_approvals.py`, `ApprovalAdapterTest` in
`tests/test_xbot_adapter.py`, and `ApprovalEventTest` in
`tests/test_xbot_events.py`. Coverage includes exact-identity rejection,
ambiguous config, malformed/stale/expired requests, concurrent approve/deny
races, replay idempotency, duplicate intake, delivery failure, crash recovery,
post-approval gate failures, X failure after approval, pending `send()` guard,
no LLM/counters/public output before approval, hook suppression/acks, and
event-path transport failure.

Untested in this checkout: live Matrix/Telegram round trips against a running
gateway, PTB callback rendering, and Hermes versions older than the tested core
surface. Those paths fail closed when a seam is absent.
