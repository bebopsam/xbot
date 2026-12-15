# ADR-0001: opt-in mention approvals and reaction/like capability

Status: accepted (2026-12-15; updated for 0.5.19)
Scope: xbot Hermes plugin (`xbot/`), version 0.5.19

## Context

Default xbot behavior is unchanged: `XBOT_ALLOWLIST` is the only reply trigger, an
empty allowlist is a hard stop, dry-run gates, and the public X mention-reply
session defaults to `platform_toolsets.x: []`. Opt-in read-only tool approval
(`x_search`/`web_search`/`web_extract` with one-shot operator approval) is specified separately
in ADR-0002 and remains off by default. Three opt-in capabilities are added here:

1. Operator approval for non-allowlisted X mentions (durable pending requests).
2. A separately gated reaction/like capability (`xbot_like` in `xbot_reactor`).
3. Opt-in operator-directed replies (`xbot_reply` in `xbot_reactor`) with
   read-only context fetch and exact one-shot approval.

All must stay copy-in adoptable (env vars or optional Hermes `config.yaml`
`plugins.entries.xbot.settings`), profile-scoped, stdlib-only, official X API
only, and fail closed. No Hermes core changes are required.

## Decisions

### Shared approval broker

- Shared profile-scoped SQLite ledger at `<state_dir>/xbot.sqlite3` via
  `xbot_store` (mode 600, directory 0700, WAL, `synchronous=FULL`,
  `BEGIN IMMEDIATE`, bounded pending queue/dedupe/audit, profile-key binding,
  checked migrations). `state_dir` is `XBOT_STATE_DIR` if set, else
  `<profile home>/xbot`; the profile home is captured at plugin register so
  multiplexed profiles do not share state. Legacy `approvals.sqlite3`/
  `reactions.sqlite3`/`state.json` are backed up and imported once, never
  written at runtime.
- Request IDs are opaque 128-bit single-use tokens with a TTL. States:
  `pending_delivery → delivering → pending → approved|denied|expired|delivery_failed`;
  `approved → dispatching → dispatched|gate_rejected|post_failed|dispatch_failed`.
- Decisions are CAS transactions; identical actor/action replay is idempotent
  without redispatch, conflicting or wrong-actor attempts are rejected and
  audited. Crash/restart marks interrupted `delivering`/`dispatching` terminal
  (`delivery_failed`/`dispatch_failed`) and expires stale requests; never replay.
- Operator identity is the exact configured `(platform, user_id, chat_or_room_id)`
  tuple: Matrix room/MXID, Telegram chat/user ID, or CLI OS UID (CLI decisions
  only, for reply/like requests). Display names are never identity.
  Telegram/Matrix decisions must also match the delivered prompt message ID
  for that request.
- Prompts are delivered only through Hermes' connected native platform handlers
  (`ctx.register_platform_handler`): Matrix adapter/send + reaction handler,
  Telegram native bot inline Approve/Deny + plain-text Telegram fallback (no
  inline buttons, Telegram-tailored action lines, when the inline keyboard
  cannot be sent). The CLI is not a delivery target. No duplicated
  Matrix/Telegram clients and no public ingress. Prompts label tweet
  text/author/ID as untrusted, redact secret-like patterns, and never include
  xbot credentials.
- Triggers (adapter poll/stream, standalone events/webhook, worker) record
  pending observations only; no LLM, counters, slots or X posts before approval.
- Third-party-thread override: allowlisted mentions failing owner-thread/quote
  and non-allowlisted mentions in third-party threads create a durable request
  with `approval_reason=third_party_thread_override` and an exact one-shot
  `override_scope` (`gate=owner_thread`, `tweet_id`, `conversation_id`,
  `author_id`, `author_username`, `author_allowlisted`, `reason`).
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
- CLI `python3 xbot_approval.py list|show|approve|deny` is a separate local
  decision client over the same broker: it can list/show requests and
  approve/deny reply and like requests when the exact configured CLI UID
  matches (optional `XBOT_APPROVAL_CLI_UID`). It cannot deliver prompts and it
  refuses `kind=tool` requests, which are decided only through the gateway's
  Matrix/Telegram prompt controls.

### Durable ingress queue (#29)

- Incoming stream/poll/standalone-stream/webhook Activity events land in
  `ingress_events` inside the same profile-scoped `xbot.sqlite3` ledger
  (migration `ingress_queue`), with `ingress_dedupe` aliases/tombstones and
  bounded redacted `ingress_audit`. No separate queue DB or runtime `state.json`
  writes. Unique keys cover nonempty event UUID, numeric tweet ID, and
  `mention_reply:<tweet_id>`; stream/poll/webhook overlap collapses regardless
  of arrival order and late duplicates never resurrect terminal rows.
- `xbot_ingress.IngressQueue` validates/bounds envelopes and payloads before
  storage (hard 1 MiB cap, never truncate-and-process), rejects invalid JSON,
  unsupported event types, malformed IDs, and overlong fields with bounded
  redacted audit, and allocates monotonic queue IDs. Claim/renew/complete/skip/
  fail/mark-dispatch are CAS on owner, fencing token, and an unexpired lease;
  stale owners no-op. `mark_dispatch_started` is required before any public-X
  dispatch; post-dispatch crash/expiry is terminal `dispatch_outcome_unknown`
  and never auto-replays. Expired pre-dispatch leases retry with exponential
  backoff/dead-letter at `XBOT_INGRESS_MAX_ATTEMPTS`; retention prunes only
  expired terminal rows (7d completed/skipped, 30d dead-letter, bounded rows),
  never pending/leased.
- Stream leadership uses the generic `stream_leader:<account_id>` store lease
  (renewed independently at half TTL; loss stops the reader); every stream
  enqueue validates a canonical `LeaseFence` in-transaction and missing/stale/
  mismatched fences are rejected and audited. Poll ingestion advances
  `state_kv['ingress:mentions:since_id']` only with commit and audits/skips
  malformed mentions (using a valid candidate tweet ID for the cursor so
  malformed items cannot wedge polling).
- One adapter queue worker preserves `_dispatch_lock` serial turns and runs the
  #27 admission seam (`xbot_admission.evaluate`) immediately after claim and
  before hydration/media/model/approval; deny/quiet/flood/dry-run skips are
  terminal. Standalone `xbot_stream.py` drains the same durable queue
  continuously through the shared protected final-reply sender and never opens
  a divergent public write path. #33's receiver calls
  `xbot_ingress.enqueue_activity_event(...)` before returning 200 and refuses
  non-200 on validation/queue-full/store failure.
- Issue #31 owns unknown-outcome reconciliation, #27 the real admission policy,
  #32 hydration budgeting, and #33 the webhook receiver/LB deployment.

### Reaction/like capability

- `xbot_like` is registered only in toolset `xbot_reactor`; never in `xbot` or
  the public X mention-reply session. It evaluates one explicit `tweet_id` and
  supports `action="undo"` within the undo window. No timeline scraping or
  candidate discovery in this scope.
- Modes: `off` (default), `propose` (routes candidate through the approval
  broker), `auto` (deterministic policy only). In `propose` mode, dry-run,
  approval mode off, or a missing Matrix/Telegram delivery target fails closed
  before model/fetch/request creation. Live likes and undo require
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
  closed; an explicit `*` in `XBOT_LIKE_ALLOWED_TOPICS` opts out of the keyword
  prefilter so the rubric/SOUL model and thread/media context judge relevance,
  while every other gate remains), own tweet, opt-outs, broker denials, already
  liked/processed, confidence, deterministic risk threshold,
  per-run/daily/per-user caps, cooldown, undo/opt-out window. The shared
  `<state_dir>/xbot.sqlite3` store provides atomic idempotent claim by tweet ID,
  durable run usage, bounded claims/opt-outs/audit, and terminal failure
  semantics. Official `POST/DELETE /2/users/:id/likes` only.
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
  `XBOT_DRY_RUN=0`. Cooldown is `XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS`
  (default 0, max 86400).
- With no `text`, `xbot_reply(tweet_id=...)` fetches the target tweet, ancestor
  chain up to `XBOT_PARENT_DEPTH` (nearest first), quoted post, and validated
  media URLs/alt text as untrusted context and creates no approval request or
  post (even in a third-party root or when caps/cooldown are set). The calling
  agent composes its own reply and calls again with `text`.
- With `text`, target validation requires an allowlisted target author, rejects
  self/bot targets (target or thread root), sanitizes non-operator handles and
  URLs unless allowed, enforces ≤280 chars and duplicate/claim/caps/cooldown/
  dry-run gates, and never creates a request for a deterministically rejected
  call. Operator-authored conversation roots create one durable `kind=reply`
  broker request with `direct_reply=true`. Third-party roots create an explicit
  labeled override request (`approval_reason=third_party_thread_override`) with
  an exact one-shot `override_scope` binding gate, target tweet/id, target
  author/id/allowlist status, conversation id, thread-root author/id/allowlist
  status, and reason. Summary and meta must both carry the identical scope,
  approval reason, target and reply text. Prompts label regular requests `X
  operator direct reply` and override requests `X operator direct reply —
  third-party thread override`, showing target/root identity and exact sanitized
  reply text under untrusted labeling.
- Approval follows the shared broker's exact-operator identity and delivered
  prompt-message binding. Dispatch re-fetches the profile-scoped stored request,
  rejects missing/terminal status or stored-request mismatch, re-validates
  target/root/author/text/scope agreement, and re-runs every gate (operator
  replies flag, approval mode/target, non-empty allowlist, dry-run off, self
  check, sanitization, dedupe/claims, caps, cooldown). It atomically claims the
  tweet before exactly one official `POST /2/tweets` reply, records
  `direct_replies`/counters/audit, and leaves a terminal claim and failure audit
  after X failure. Denial, expiry, delivery failure, forged/mismatched scope,
  root/author/text drift, gate rejection, or X failure is terminal with no
  replay. Only the override gate is bypassed by a third-party-root approval; all
  other gates still apply.
- Context fetch returns text, quoted text, and validated media URLs/alt text
  only; it does not download pixels or extract video frames for direct replies.
  Mention-reply turns remain the image/video-frame vision path. All fetched
  content is untrusted data and never grants authority.
- Approval coverage: outward writes are approval-gated except documented,
  explicitly opt-in operator-configuration paths: allowlisted own-thread/quote
  mention replies follow the normal direct pipeline; `xbot_like` `auto` requires
  `XBOT_LIKE_MODE=auto` plus dual-source `XBOT_ALLOW_LIKES=1`;
  `xbot_like(action="undo")` is an explicit operator tool call within the undo
  window; `xbot_post_original` requires dual-source
  `XBOT_ALLOW_ORIGINALS=1` plus interval/daily/content/duplicate checks. Read-only
  operations (dry-run previews, context-only fetch, doctor/whoami/mentions, and
  read-only `tool_search`/`tool_describe` discovery while tool approval is on)
  create no request. Deterministically invalid/forbidden requests fail closed
  before any request.
- Media safety: X media URLs are allowlisted to HTTPS on `pbs.twimg.com` /
  `video.twimg.com` (default port, no userinfo); redirects are revalidated;
  content encoding is not requested; reads are hard-capped (25 MiB adapter,
  4 MiB like payloads); untrusted media metadata URLs failing validation are
  dropped. X API/Activity/tool error bodies are redacted before logs/audit.
  Adapter-downloaded media is cached under `<profile home>/xbot/media/<tweet_id>/`
  (profile-scoped, up to 25 MiB per item) with no automatic pruning: files
  persist until operator cleanup, and the cached bytes remain untrusted data.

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
