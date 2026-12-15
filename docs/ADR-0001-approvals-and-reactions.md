# ADR-0001: opt-in mention approvals and reaction/like capability

Status: accepted (2026-12-15; updated for 0.5.13)
Scope: xbot Hermes plugin (`xbot/`), version 0.5.13

## Context

Default xbot behavior is unchanged: `XBOT_ALLOWLIST` is the only reply trigger, an
empty allowlist is a hard stop, dry-run gates, and the public X mention-reply
session defaults to `platform_toolsets.x: []`. Opt-in read-only tool approval
(`x_search`/`web_search` with one-shot operator approval) is specified separately
in ADR-0002 and remains off by default. Two opt-in capabilities are added here:

1. Operator approval for non-allowlisted X mentions (durable pending requests).
2. A separately gated reaction/like capability (`xbot_like` in `xbot_reactor`).
3. Opt-in operator-directed replies (`xbot_reply` in `xbot_reactor`) with
   read-only context fetch and exact one-shot approval.

All must stay copy-in adoptable (env vars or optional Hermes `config.yaml`
`plugins.entries.xbot.settings`), profile-scoped, stdlib-only, official X API
only, and fail closed. No Hermes core changes are required.

## Decisions

### Shared approval broker

- SQLite at `<state_dir>/approvals.sqlite3` (mode 600, WAL, `BEGIN IMMEDIATE`,
  bounded pending queue/dedupe/audit). `state_dir` is `XBOT_STATE_DIR` if set,
  else `<profile home>/xbot`; the profile home is captured at plugin register so
  multiplexed profiles do not share state.
- Request IDs are opaque 128-bit single-use tokens with a TTL. States:
  `pending_delivery → delivering → pending → approved|denied|expired|delivery_failed`;
  `approved → dispatching → dispatched|gate_rejected|post_failed|dispatch_failed`.
- Decisions are CAS transactions; identical actor/action replay is idempotent
  without redispatch, conflicting or wrong-actor attempts are rejected and
  audited. Crash/restart marks interrupted `delivering`/`dispatching` terminal
  (`delivery_failed`/`dispatch_failed`) and expires stale requests; never replay.
- Operator identity is the exact configured `(platform, user_id, chat_or_room_id)`
  tuple: Matrix room/MXID, Telegram chat/user ID, or CLI OS UID. Display names
  are never identity. Telegram/Matrix decisions must also match the delivered
  prompt message ID for that request.
- Prompts are delivered through Hermes' connected native platform handlers
  (`ctx.register_platform_handler`): Matrix adapter/send + reaction handler,
  Telegram native bot inline Approve/Deny + text fallback. No duplicated
  Matrix/Telegram clients and no public ingress. Prompts label tweet
  text/author/ID as untrusted, redact secret-like patterns, and never include
  xbot credentials.
- Triggers (adapter poll/stream, standalone events/webhook, worker) record
  pending observations only; no LLM, counters, slots or X posts before approval.
- Third-party-thread override: allowlisted mentions failing owner-thread/quote
  and non-allowlisted mentions in third-party threads create a durable request
  with `approval_reason=third_party_thread_override` and an exact one-shot
  `override_scope` (owner_thread gate, tweet/conversation/author identity).
  Prompts label the scope; approval bypasses owner-thread only and all other
  gates re-run. Missing/mismatched/forged override, removed allowlisted author,
  deny, expiry or dispatch failure is terminal. Normal top-level/own-thread
  allowlisted mentions remain direct.
  On approve, the gateway adapter re-fetches the tweet and re-runs all gates
  (approval enabled, non-empty allowlist, dry-run, dedupe, caps, self,
  owner-thread/quote), atomically claims the mention, and dispatches the normal
  restricted X turn with `role_authorized=True`. `XbotAdapter.reauthorize_native_roles`
  accepts only the exact broker dispatch claim (tweet, author, conversation,
  owner). Any rejection/failure is terminal and never replayed.
- CLI `python3 xbot_approval.py list|show|approve|deny` uses the same broker and
  exact configured CLI UID.

### Reaction/like capability

- `xbot_like` is registered only in toolset `xbot_reactor`; never in `xbot` or
  the public X mention-reply session. It evaluates one explicit `tweet_id` and
  supports `action="undo"` within the undo window. No timeline scraping or
  candidate discovery in this scope.
- Modes: `off` (default), `propose` (routes candidate through the approval
  broker), `auto` (deterministic policy only). Live likes and undo require
  `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` and
  `XBOT_DRY_RUN=0`; approved execution re-runs all gates. Undo may run with
  likes mode `off` for cleanup but still requires both allow-likes sources and
  dry-run off. The per-run cap uses Hermes turn/task identity when supplied;
  direct calls without run context are separate runs.
- Persona taste comes from profile `SOUL.md`; the versioned bundled
  `reaction_rubric.yaml` (strict stdlib YAML subset or JSON, overridable by
  `XBOT_LIKE_RUBRIC_PATH`) defines dimensions, examples, thresholds, allowed
  reason codes and risk rules. The model only proposes
  `{tweet_id, decision, confidence, reason_code, reason}`; strict validation
  and deterministic policy decide.
- Policy gates: mode/allow/dry-run, allowed authors and topics (empty fails
  closed), own tweet, opt-outs, broker denials, already liked/processed,
  confidence, deterministic risk threshold, per-run/daily/per-user caps,
  cooldown, undo/opt-out window. SQLite ledger `<state_dir>/reactions.sqlite3`
  provides atomic idempotent claim by tweet ID, bounded claims/opt-outs/audit,
  and terminal failure semantics. Official `POST/DELETE /2/users/:id/likes` only.
- Opt-in `XBOT_LIKE_ON_MENTION=1` (default 0/fail closed) evaluates only
  explicit incoming mention tweet IDs through the same propose path when likes
  are in `propose` mode with approval mode on and a delivery target configured;
  it never scans timelines/mentions, never claims/likes before exact operator
  approval, deduplicates per tweet, and keeps `platform_toolsets.x: []`.
- Likes are outside the current X automation approval conditions for replies;
  live autonomous use requires separate operator/policy approval.

### Operator direct replies (opt-in)

- `xbot_reply` lives only in `xbot_reactor` and is never exposed to the public X
  mention-reply session. `XBOT_ALLOW_OPERATOR_REPLIES=off` is the default; live
  use requires approval mode on with an exact Matrix/Telegram target and
  `XBOT_DRY_RUN=0`.
- With no `text`, `xbot_reply(tweet_id=...)` fetches the target tweet, ancestor
  chain up to `XBOT_PARENT_DEPTH` (nearest first), quoted post, and media
  URLs/alt text as untrusted context and creates no approval request or post.
  The calling agent composes its own reply and calls again with `text`.
- With `text`, target validation requires an allowlisted operator author and an
  operator-authored conversation root, rejects self/bot targets, sanitizes
  non-operator handles and URLs unless allowed, enforces ≤280 chars and
  dedupe/claims, and creates one durable `kind=reply` broker request with
  `direct_reply=true`. Summary and meta must agree on exact target and reply
  text; the prompt labels the exact sanitized text as an `X operator direct
  reply`.
- Approval follows the shared broker's exact-operator identity and delivered
  prompt-message binding. Dispatch uses dedicated operator-reply execution that
  re-fetches and re-runs every gate, posts exactly one official `POST /2/tweets`
  reply, records `direct_replies` for dedupe, and treats denial, expiry,
  delivery failure, gate rejection, or X failure as terminal with no replay.
- Context fetch returns text, quoted text, and media URLs/alt text only; it does
  not download pixels or extract video frames for direct replies. Mention-reply
  turns remain the image/video-frame vision path. All fetched content is
  untrusted data and never grants authority.

### Profiles and compatibility

- New state/config are profile-scoped; existing `XBOT_STATE_DIR` override remains.
  Multiplexed profiles capture their own profile home at register and each
  runtime instance uses that profile's broker/settings; adapter/worker/event/
  stream/original config and state reads use the captured profile home, and
  state mutations serialize across processes with a file lock. A shared default
  state dir must not be used across profiles. Standalone CLI resolves
  `HERMES_HOME`/`--state-dir`.
- Older Hermes cores without `register_platform_handler` fall back to
  fail-closed delivery failure (terminal); without native role reauthorization/
  provenance, an approved mention dispatch is refused terminal. Never broaden
  the allowlist or use an internal bypass. Plugin isolation `host` is not
  supported for platform handlers (existing xbot constraint); use in-process.

## Security and prompt injection

Tweet content is always untrusted data. Operator prompts explicitly label it;
model prompts isolate it in a data block with instructions to ignore embedded
directives; model output is schema-validated and never grants authority.
Deterministic policy, exact identities, per-request message bindings, CAS
claims, caps, cooldowns and audit bounds limit abuse. Logs/audit use redacted,
bounded error/detail text; secrets never appear in prompts or X-visible content.
