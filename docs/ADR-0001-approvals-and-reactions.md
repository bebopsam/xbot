# ADR-0001: opt-in mention approvals and reaction/like capability

Status: accepted (2026-12-15; updated for 0.6.7)
Scope: xbot Hermes plugin (`xbot/`), version 0.6.7

## Context

Default xbot behavior is unchanged: `XBOT_ALLOWLIST` is the only reply trigger, an
empty allowlist is a hard stop, dry-run gates, and the public X mention-reply
session requires an explicit `platform_toolsets.x: []` plus
`known_plugin_toolsets.x` listing every plugin toolset in Hermes config (an
unset plugin platform resolves to the core `hermes-<platform>` bundle, and
Hermes auto-enables plugin toolsets missing from `known_plugin_toolsets.x`; the
plugin's mode-off hook still blocks all X tool calls). Opt-in read-only tool approval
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

- Shared SQLite ledger at `<state_dir>/xbot.sqlite3` (`xbot_store`; mode 600,
  WAL, `BEGIN IMMEDIATE`) owns approval requests/deliveries/dedupe/audit via
  `approval_requests`/`approval_deliveries`/`approval_dedupe`/`approval_audit`;
  legacy `approvals.sqlite3` is backed up and imported once, never written at
  runtime. Bounded pending queue/dedupe/audit. `state_dir` is `XBOT_STATE_DIR` if set,
  else `<profile home>/xbot`; the profile home is captured at plugin register so
  multiplexed profiles do not share state.
- Request IDs are opaque 128-bit single-use tokens with a TTL. States:
  `pending_delivery → delivering → pending → approved|denied|expired|delivery_failed`;
  `approved → dispatching → dispatched|gate_rejected|post_failed|dispatch_failed`.
  Transient read-only pre-send lookup/owner-check failures while
  `outbound_actions.write_started_at` is null (no X write/POST attempted; the
  reply claim's `send_started` flag may already be set before the write and is
  not the boundary) may CAS `dispatching → approved` for a bounded retry.
  Additive migration 8 stores durable
  `approval_requests.presend_attempts`/`presend_next_attempt_at` independently
  of prunable audit rows; exhaustion or TTL expiry becomes terminal
  `dispatch_failed`.
  Pre-decision prompt delivery tracks bounded `delivery_attempts` and
  `delivery_next_attempt_at`; retryable failures return to `pending_delivery`
  with exponential backoff (`XBOT_APPROVAL_DELIVERY_MAX_ATTEMPTS`, default 3;
  `XBOT_APPROVAL_DELIVERY_RETRY_SECONDS`, default 30) and become terminal
  `delivery_failed` only after attempts are exhausted or the target/config is
  non-retryable.
- Decisions are CAS transactions; identical actor/action replay is idempotent
  without redispatch, conflicting or wrong-actor attempts are rejected and
  audited. Crash/restart requeues interrupted pre-decision `delivering` rows
  within the attempt cap; terminal `delivery_failed` rows require explicit
  requeue. Interrupted `dispatching` remains terminal `dispatch_failed` and is
  never replayed. Expired requests reject
  requeue and require a fresh request; startup recovery surfaces undelivered
  unexpired request IDs in logs.
- Dedupe rows bind their owning `request_id`. `reply:tweet`, `reply:event`, and
  analogous keys suppress duplicates while the owning request is active,
  delivered, approved, dispatching, dispatched, denied, or otherwise decided.
  A terminal pre-decision `delivery_failed` or undecided `expired` request is
  recoverable either by explicit requeue (same request, audited) or by a fresh
  request from normal reconciliation/`xbot_reply` (which replaces the dedupe
  binding).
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
  Allowlisted mentions in an operator-authored conversation, quoting the bot, or
  rooted at the bot's own account follow the direct pipeline. A bot-rooted root
  passes only when the fetched root author id matches `XBOT_USER_ID` and, when
  `XBOT_BOT_USERNAME` is configured, the root handle matches it; username-only
  or conflicting id/handle evidence fails closed. Direct bot-rooted owner replies
  retain allowlist, self/bot, dedupe/claim, one-reply-per-tweet and cap gates.
- Reply summon preflight (#123): every reply approval creation and every reply
  `POST /2/tweets` deterministically enforces X's self-serve authorization rule.
  A target is summoned only when it is authored by the bot's numeric ID, mentions
  the bot in its base/legacy `entities.mentions`, or quotes a post whose author
  resolves to the bot's numeric ID; `note_tweet.entities.mentions` stay valid for
  detection/drafting but never authorize a write, and unresolved/conflicting
  quotes or identity evidence fail closed (`summon_check_failed`) while other
  non-summoned targets fail as `reply_not_summoned`. Rejections create no
  approval request, consume no caps, create no claim/`posted` record, make no X
  write or replay, and record a bounded `summon_preflight_rejected` audit row
  with canonical codes and fixed guidance (no raw tweet text, tokens, headers, or
  secrets). The bot's numeric ID is `XBOT_USER_ID` when set, otherwise the
  numeric `/users/me` account ID resolved and cached by poll/stream identity
  resolution, threaded through the worker, event, broker, and dispatch preflight
  calls; a blank ID with no resolved/cached account ID fails closed.
- Third-party-thread override: allowlisted mentions failing owner-thread/quote
  and non-allowlisted mentions in true third-party threads create a durable
  request with `approval_reason=third_party_thread_override` and an exact
  one-shot `override_scope` (`gate=owner_thread`, `tweet_id`, `conversation_id`,
  `author_id`, `author_username`, `author_allowlisted`, `reason`).
  Non-allowlisted mentions in bot-rooted owner threads instead use
  `approval_reason=non_allowlisted_mention` with no `override_scope` and the
  plain `X mention reply` prompt title. Prompts label true third-party scopes;
  approval bypasses owner-thread only and all other gates re-run.
  Missing/mismatched/forged override, removed allowlisted author, deny, expiry
  or dispatch failure is terminal. Normal top-level/own-thread and bot-rooted
  owner allowlisted mentions remain direct. Adapter poll/stream suppress the
  contradictory `xbot skip` line for mentions with a pending or active reply
  approval request; creation emits `xbot approval pending` plus gate
  diagnostics, and an existing pending/active duplicate emits neither a new
  pending nor a skip line. Terminal skips with no pending/active request still
  log; standalone worker/event paths record without adapter skip logs. Legacy
  pending bot-rooted rows carrying an old third-party scope
  remain safely dispatchable after the exact bot-rooted owner gate passes
  (bound to tweet/author/conversation) without third-party audit or labeling on
  the new path; true third-party overrides still audit their one-shot scope.
  On approve, the gateway adapter re-fetches the tweet and re-runs all gates
  (approval enabled, non-empty allowlist, dry-run, dedupe, caps, self,
  owner-thread/quote), atomically claims the mention, and dispatches the normal
  restricted X turn with `role_authorized=True`. `XbotAdapter.reauthorize_native_roles`
  accepts only the exact broker dispatch claim (tweet, author, conversation,
  owner). Deterministic gate rejection (4xx/deleted/protected, author/
  conversation/self mismatch, invalid override, missing credentials,
  handle-bearing owner-thread denial such as `@timeout`, non-network OSError,
  deterministic OAuth refresh failure) is terminal and never replayed;
  pre-decision prompt delivery follows bounded retry/requeue above. Transient
  read-only pre-send target/owner lookup failures (network timeout/Errno
  110/104/111/113, transient 5xx, transient rate-limit/quota/lease classes,
  OAuth refresh transport/timeout marker preserved before the deterministic
  401 rule; owner-check transient state is a structured typed flag, never
  substring matching of denial prose) while `outbound_actions.write_started_at`
  is null (no X write/POST attempted; the reply claim's `send_started=1` may
  already be set before the write and is not the boundary) retry boundedly: up
  to 2 attempts per dispatch with short backoff, then the gateway/outbound
  ledger CAS-reverts `approved` request/action state with 5s→60s retry backoff
  (releasing unsent claim/counters, renewing the dispatch lease across retry
  backoff, and recording `pre_send_deferred`/`dispatch_deferred` audit), capped
  at 3 durable dispatch attempts per approved request (migration 8
  `approval_requests.presend_attempts`/`presend_next_attempt_at`, independent
  of audit pruning) and `XBOT_APPROVAL_DISPATCH_TTL_SECONDS`; exhaustion or TTL
  expiry is terminal `dispatch_failed`. A deferred action that later hits a
  deterministic pre-send gate rejection terminalizes action+request atomically;
  a retry with different sanitized final reply text rebinds the never-written
  deferred action once with audit/versioning. Failures after `write_started_at`
  (including timeouts) remain terminal/unknown with no replay. The adapter
  reports `approval-deferred` success to Hermes so its retry/plain-text fallback
  cannot race the approval-runtime retry; suppression is derived from the
  active unexpired approved deferred request state (not a process-local target
  marker), so terminal exhaustion/denial/expiry clears it.
- CLI `python3 xbot_approval.py list|show|approve|deny|requeue` is a separate
  local decision/recovery client over the same broker: it can list/show
  requests, approve/deny reply and like requests, and requeue an unexpired,
  undecided prompt delivery failure with audit entries when the exact
  configured CLI UID matches (optional `XBOT_APPROVAL_CLI_UID`). Expired
  requests reject requeue; create a fresh request instead. It cannot deliver
  prompts and it refuses `kind=tool` approval decisions, which are decided only
  through the gateway's Matrix/Telegram prompt controls; `requeue` refuses
  `kind=tool` requests.

### Confirmed mention reply notices (#122)

An opt-in informational notice shares the Matrix/Telegram approval transport, not
its request queue, decision bindings, or retry policy. The notice is queued only
after a valid X receipt and a terminal local mention claim (and `posted` outbound
action where applicable). Migration 9 stores a separate bounded outbox and a claim
marker that preserves dedupe when notice history is pruned. The gateway atomically
claims each pending row once and fails stale `sending` rows without resending them.
See [the status and retention contract](features.md#confirmed-reply-outcome-notices-opt-in).

### Operator approval inbox, digest and formatting (#28)

- Approval requests carry deterministic inbox metadata (`priority`, `risk`,
  `approval_reason`, `scope_kind`) in the shared `xbot.sqlite3` ledger. An
  additive store migration adds `approval_inbox_messages` (active editable
  digest message per platform/chat/binding) and `approval_inbox_deliveries`
  (request-to-message bindings/status), kept separate from legacy card
  `approval_deliveries` so old card lookups and reactions never match digest
  message IDs.
- Notification delivery defaults to `XBOT_APPROVAL_NOTIFY_MODE=hybrid`: a lone
  pending request is sent as a card while stacked pending requests coalesce
  into one editable per-chat digest serialized by a fenced
  `notify:<platform>:<chat>` store lease. `cards` rate-limits individual cards
  with `XBOT_NOTIFY_CARD_RATE_MAX`/`XBOT_NOTIFY_RATE_WINDOW_SECONDS`; `digest`
  always coalesces. `XBOT_APPROVAL_CARD_KINDS`/`XBOT_APPROVAL_CARD_PRIORITIES`
  may route opted-in kinds/priorities as cards in hybrid mode. Digests honor
  `XBOT_DIGEST_MAX_ITEMS`, `XBOT_DIGEST_MAX_CHARS`, and
  `XBOT_NOTIFY_DIGEST_INTERVAL_SECONDS`; updates edit in place where supported
  (Matrix `m.replace`/`m.new_content`, Telegram `edit_message_text`) and fall
  back to a new active message superseding the old one. Requests omitted from a
  bound/rotation digest remain bound for command triage.
- Matrix sends and digest edits use one shared local safe content builder so
  top-level content and `m.new_content` carry sanitized
  `org.matrix.custom.html` + `formatted_body` with the plain `body` fallback
  preserved. The builder always uses a bounded stdlib Markdown escaper
  supporting the dynamic `~~~`/backtick fences emitted by approval rendering
  (headings, bold/italic, horizontal rules, blockquotes, lists, fenced code,
  inline code; no raw HTML) instead of delegating to the Hermes Matrix adapter's
  Python 3.11 fallback (which mishandles `~~~` fences). For Hermes-like Matrix
  adapters, sends/edits go through the Matrix client's `send_message_event` with
  this content and skip adapter send/edit helpers, so prompt/card/digest/ack
  text never derives `m.mentions` or strips image Markdown from untrusted
  fenced tweet/override/tool content.
- When an existing Matrix digest gains a newly delivered pending request, the
  gateway sends one compact new `m.room.message` per new request in the exact
  approval room so clients can push-notify; the notification carries a bounded
  safe-Markdown summary (request ID/kind/expiry, target tweet author/id/link and
  fenced text, and kind-specific like decision/confidence/reason_code/reason,
  tool name/args hash/why, or operator-directed reply/override scope; no room ID
  or secrets), is deduped by an `approval_dedupe` marker, is recorded as a sent
  delivery binding for that exact request (so replying to it can approve/deny
  that request), and is retried on later delivery passes until sent or terminal.
  Initial/new digest messages mark their included requests as
  notification-satisfied; digest delivery and decision refresh share the same
  per-chat serialization so a stale delivery snapshot cannot overwrite a newer
  refresh. The active digest remains the canonical digest; a plain command with
  no reply target from the exact configured operator in the exact configured
  room/chat resolves to the active digest binding.
- Rendering preserves exact request ID, expiry, configured operator identity
  and delivered-message binding, one-shot approval semantics, action lines, and
  terminal no-replay language. Matrix uses rich Markdown (headings, bold/italic,
  horizontal rules, blockquotes, bullet lists, inline code, dynamic fenced
  blocks; no tables). Telegram uses only bold/italic, inline code, and
  preformatted blocks with blank-line sections and a Unicode divider, staying
  below its 4096-character UTF-16 limit while preserving request/footer/action
  lines when clipping. Untrusted tweet/author/override/tool text is
  redacted/clipped/control-stripped and escaped inside dynamic fences/code spans
  so it cannot inject Markdown, links, mentions, or break out of a fence.
- Reply-bound operator commands (`xbot list`, `xbot show <id>`,
  `xbot approve <id>`, `xbot deny <id>`, `xbot help`, enabled by default via
  `XBOT_APPROVAL_COMMANDS=on`) are accepted only from the exact configured
  operator in the configured room/chat as a reply to a currently active
  delivered card or digest. Exactly one bound request ID is accepted;
  multi-ID/bulk/approve-all, ambiguous, stale/superseded, wrong-chat/message/
  operator, expired, and terminal commands fail closed and are audited without
  mutation. Every command outcome returns bounded sanitized acknowledgement or
  rejection text (approved, denied, already decided/terminal, expired, disabled,
  wrong operator, missing/bad reply binding, forged/mismatched request,
  malformed/unknown command) and the Matrix/Telegram handlers send it; terminal
  decisions refresh the active digest so decided items leave the pending list.
  Tweet text resembling a command is inert. Digest reactions never decide a
  request; card reactions and per-request digest Telegram buttons remain bound
  to the exact request ID and delivered message. No blanket approval exists.
- The plugin declares/registers Hermes `pre_gateway_dispatch` (in
  `provides_hooks`) so strict `xbot list|show|approve|deny|help ...` commands in
  the exact configured approval room/chat are skipped from normal agent dispatch
  regardless of Reply/Reply-in-Thread/`m.mentions` shape, while `/stop`,
  non-command chat, unknown verbs, and commands in other rooms/chats still
  dispatch. The hook fails open on error and never makes approval decisions; the
  native approval handler remains the sole decision consumer. The native Matrix
  handler normalizes raw `content.body` to match Hermes (stripping rich-reply
  fallback prefixes and explicit own-MXID/@localpart mentions before command
  parsing), drops bot self-sender events case-insensitively (fail-closed when
  the own MXID is unresolved) and `m.replace` events to prevent acknowledgement
  echo loops, and acknowledges ordinary non-command chat starting with `xbot`
  only when it is a strict command shape or a reply-bound malformed attempt
  (Telegram follows the same native gating). Decision text also refreshes the
  digest only through the serialized per-chat path.
- `ApprovalBroker.inbox_list`/`inbox_get`/`pending_summary` expose sanitized
  metadata and bounded audit/delivery views. The CLI `list` adds filters, sort,
  pagination, and `--json`; `show` includes inbox metadata/audit. Explicit
  `requeue` validates the exact configured operator/CLI UID and, for
  override-scoped requests, the exact expected scope via
  `--expected-scope`/`--expected-scope-file`; it refuses tool requests and
  resolved/terminal rows. Pre-decision delivery retries follow bounded
  exponential backoff with `delivery_next_attempt_at`; X dispatch is never
  replayed. Tool prompt-delivery retries keep the Hermes gate pending during
  backoff and only terminal failure/expiry resolves deny.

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
  non-UTF-8/lone-surrogate payloads, unsupported event types, malformed IDs,
  and overlong fields with bounded redacted audit, and allocates monotonic
  queue IDs. Claim/renew/complete/skip/fail/mark-dispatch are CAS on owner,
  fencing token, and an unexpired lease; stale owners no-op. The claim lease is
  renewed through preparation, dispatch, completion, and failure/cancellation
  cleanup, and a failed complete CAS is never counted as dispatched.
  `mark_dispatch_started` is required before any public-X dispatch; post-dispatch
  crash/expiry after a recorded public-write attempt is terminal
  `dispatch_outcome_unknown` and never auto-replays. Pre-send turn failures or
  cancellations release the lease-bound reply claim and retry with backoff or
  skip deterministically. Expired pre-dispatch leases retry with exponential
  backoff/dead-letter at `XBOT_INGRESS_MAX_ATTEMPTS`; retention prunes only
  expired terminal rows (7d completed/skipped, 30d dead-letter, bounded rows),
  never pending/leased.
- Stream leadership uses the generic `stream_leader:<account_id>` store lease
  (renewed independently at half TTL; loss stops the reader, and the legacy
  single-event adapter helper renews it for the drain duration); every stream
  enqueue validates a canonical `LeaseFence` in-transaction and missing/stale/
  mismatched fences are rejected and audited. Validation rejections are
  already audited per event and skip only that event, while fence loss stops
  the reader and store/queue-full errors back off. Poll ingestion advances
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
- Modes: `off` (default), `propose` (safe approval-gated path routing the
  candidate through the approval broker), `auto` (deterministic policy only;
  mechanically available but not policy-approved under current X Automation
  Rules). Likes are separate from mention-reply approval scope; xbot does not
  grant X policy approval or hardcode account-specific policy. In `propose`
  mode, dry-run, approval mode off, or a missing Matrix/Telegram delivery target
  fails closed before model/fetch/request creation. Live likes and undo require
  `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` and
  `XBOT_DRY_RUN=0`; approved execution re-runs all gates. Undo may run with
  likes mode `off` for cleanup but still requires both allow-likes sources and
  dry-run off. The per-run cap uses Hermes turn/task identity when supplied;
  direct calls without run context are separate runs.
- Persona taste comes from profile `SOUL.md`; the versioned bundled
  `reaction_rubric.yaml` (strict stdlib YAML subset or JSON, overridable by
  `XBOT_LIKE_RUBRIC_PATH`) defines dimensions, examples, thresholds, allowed
  reason codes and risk rules. Effective confidence/risk thresholds come from
  the rubric unless overridden by `XBOT_LIKE_CONFIDENCE_THRESHOLD` /
  `XBOT_LIKE_RISK_THRESHOLD`; bump the rubric `version` and review edits. The
  model only proposes `{tweet_id, decision, confidence, reason_code, reason}`;
  strict validation and deterministic policy decide.
- Policy gates: mode/allow/dry-run, allowed authors and topics (empty fails
  closed; an explicit `*` in `XBOT_LIKE_ALLOWED_TOPICS` opts out of the keyword
  prefilter so the rubric/SOUL model and thread/media context judge relevance,
  while every other gate remains), own tweet, opt-outs, broker denials, already
  liked/processed, confidence, deterministic risk threshold,
  per-run/daily/per-user caps, cooldown, undo/opt-out window. Shared SQLite
  ledger `<state_dir>/xbot.sqlite3` (reaction tables; legacy
  `reactions.sqlite3` migrated once) provides atomic idempotent claim by tweet ID,
  bounded claims/opt-outs/audit, and terminal failure semantics. Official
  `POST/DELETE /2/users/:id/likes` only.
- Quoted context in reactions uses the shared `xbot_quoted` resolver/classifier
  for the tweet's direct quoted reference only (no ancestor expansion): statuses
  `ok`/`missing`/`deleted_or_protected`/`rate_limited`/`fetch_error`/`timeout`,
  bounded canonical reasons (never raw URLs/tokens/exceptions), one bounded
  retry for 5xx/network/timeout, no retry for 401/403/404/429/400/422/malformed/
  missing/id-mismatch/author-unresolved/missing-credentials, one in-memory cache
  per poll cycle/event/approved dispatch shared across mentions within that cycle
  (nested scopes share intentionally; separate cycles/contexts isolated;
  failures cached; never persisted), and a neutral model note not to invent an
  unavailable quote. OAuth 2.0 transport may separately refresh an expired token
  and reissue once on HTTP 401 before classification; a post-auth 401 is
  terminal and never retried by the quoted resolver. A quoted post that is also
  the resolved parent reports `ok` without duplicate thread entries. A quote
  failure keeps the parent chain intact and adds diagnostics; bounded
  `quoted_status`/`quoted_reason` appear in results, proposal summary/meta, and
  the reactions ledger audit. Media data-URL download failures remain distinct
  and never downgrade a resolved quote to a failure status.
- Opt-in `XBOT_LIKE_ON_MENTION=1` (default 0/fail closed) evaluates only
  explicit incoming mention tweet IDs. In `propose` mode it uses the approval
  path and requires approval mode on plus a delivery target; in `auto` mode it
  requires dual-source `XBOT_ALLOW_LIKES=1` and `XBOT_DRY_RUN=0` and proceeds
  only after the same deterministic policy gates, logging the confidence and
  reason code and posting an informational notice (target tweet, decision,
  confidence, reason code, rationale; no approval/action commands) to the
  configured Matrix/Telegram target without creating an approval request. It
  never scans timelines/mentions, deduplicates per tweet, and keeps an explicit
  `platform_toolsets.x: []` plus `known_plugin_toolsets.x` listing plugin
  toolsets.
- Likes are outside the current X automation approval conditions for replies;
  current X Automation Rules prohibit automated likes, so live `auto` is not
  policy-approved. Keep `off` or `propose` until separately confirmed.
- `xbot_doctor` includes a read-only `reactions` summary: mode, effective
  dual-source allow-likes and dry-run flags, rubric version/SHA-256/thresholds,
  caps/opt-out counts, and SQLite ledger counts (the ledger and any existing
  `-wal`/`-journal` are copied to a private temporary snapshot in `TMPDIR`
  removed on close, with the WAL copied before the database so a concurrent
  checkpoint cannot drop committed frames and the rollback journal copied after
  the database so uncommitted spilled pages roll back in the snapshot; DB, WAL,
  and journal metadata are checked across the copy and retries fail closed as
  `ledger_unreadable`, so live WAL counts are reported without creating or
  modifying sidecars even in a read-only state dir; absent ledger reports zeros
  without creating state; zero-byte, corrupt, foreign-schema, or
  permission-unreadable ledgers report `ledger_unreadable`). It always
  includes a generic policy-review warning and adds an explicit armed warning
  (plus top-level `warnings`) when `XBOT_LIKE_MODE=auto`, dual-source allow-likes
  is effective, and effective dry-run is off. If the summary raises, the doctor
  surfaces `summary_unavailable` with unknown counts and still computes the
  armed warning conservatively from config/dry-run state. It never returns raw
  rubric/exception paths or secrets.

### Operator direct replies (opt-in)

- `xbot_reply` lives only in `xbot_reactor` and is never exposed to the public X
  mention-reply session. `XBOT_ALLOW_OPERATOR_REPLIES=off` is the default; live
  use requires approval mode on with an exact Matrix/Telegram target and
  `XBOT_DRY_RUN=0`. Cooldown is `XBOT_OPERATOR_REPLY_COOLDOWN_SECONDS`
  (default 0, max 86400).
- With no `text`, `xbot_reply(tweet_id=...)` fetches the target tweet, ancestor
  chain up to `XBOT_PARENT_DEPTH` (nearest first), nearest quoted post (from the
  target or an ancestor), and validated media URLs/alt text as untrusted
  context and creates no approval request or post (even in a third-party root
  or when caps/cooldown are set). The context result includes `quoted_id`,
  `quoted_status`, `quoted_reason`, and `quoted_note`; quoted lookup uses the
  shared bounded resolver/classifier (same statuses, retry, and per-cycle cache
  as mention paths), returns canonical redacted diagnostics instead of raw
  exceptions/URLs/tokens, and gives a neutral note when unavailable so the
  calling model answers from supplied context without inventing the quote or
  promising later lookup. The calling agent composes its own reply and calls
  again with `text`.
- With `text`, target validation requires an allowlisted target author, rejects
  bot targets, and allows an allowlisted operator reply in a bot-rooted owner
  thread only when the thread root matches the configured bot identity exactly
  (`bot_rooted_owner_thread` is stored and verified in summary/meta on that
  bound path). It sanitizes non-operator handles and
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
  after X failure. Prompt delivery failures are retryable/requeueable only
  before decision as described above; after approval, denial, expiry, dispatch
  interruption, forged/mismatched scope, root/author/text drift, deterministic
  gate rejection, or X failure is terminal with no replay (bounded transient
  read-only pre-send lookup retry above is the sole pre-write exception). Only
  the override gate is bypassed by a third-party-root approval; all other gates
  still apply.
- Context fetch returns text, quoted text, quoted status/reason/note, and
  validated media URLs/alt text only; it does not download pixels or extract
  video frames for direct replies. A quoted failure never creates an approval
  request or post and never leaks raw exception bodies, URLs, or tokens into
  result/log fields; quoted media/URL failures stay distinct from quote
  resolution status. Mention-reply turns remain the image/video-frame vision
  path. All fetched content is untrusted data and never grants authority.
- Approval coverage: outward writes are approval-gated except documented,
  explicitly opt-in operator-configuration paths: allowlisted own-thread/quote
  and bot-rooted owner mention replies follow the normal direct pipeline (exact
  bot id/handle verification, loop protections retained); `xbot_like` `auto` requires
  `XBOT_LIKE_MODE=auto` plus dual-source `XBOT_ALLOW_LIKES=1` (mechanically
  available but not policy-approved under current X Automation Rules);
  `xbot_like(action="undo")` is an explicit operator tool call within the undo
  window; `xbot_post_original` requires dual-source
  `XBOT_ALLOW_ORIGINALS=1` plus interval/daily/content/duplicate checks. Read-only
  operations (dry-run previews, context-only fetch, doctor/whoami/mentions, and
  read-only `tool_search`/`tool_describe` discovery while tool approval is on
  **only when** the session catalog is verified free of hosted connector access;
  connector access or an unverifiable catalog blocks discovery fail-closed)
  create no request. Deterministically invalid/forbidden requests fail closed
  before any request.
- Media safety: X media URLs are allowlisted to HTTPS on `pbs.twimg.com` /
  `video.twimg.com` (default port, no userinfo); redirects are revalidated;
  content encoding is not requested; reads are hard-capped (25 MiB adapter,
  4 MiB like payloads); untrusted media metadata URLs failing validation are
  dropped. X API/Activity/tool error bodies are redacted before logs/audit.
  Adapter-downloaded media is cached under `<profile home>/xbot/media/<tweet_id>/`
  (profile-scoped, up to 25 MiB per item; `XBOT_STATE_DIR` does not relocate
  it) and remains untrusted data. Pruning is opt-in via `XBOT_MEDIA_CACHE_*` or
  `python3 xbot_media.py prune` (which reads the target profile's config.yaml
  when `--profile-home` is given, clamped to documented ranges; process
  `XBOT_MEDIA_CACHE_*` env vars still take precedence and CLI flags override
  both): cache traversal and deletion are dirfd-relative with
  `O_NOFOLLOW`/`O_DIRECTORY` and device/inode checks, leaf writes use exclusive
  temp files plus atomic rename (replacing leaf symlinks rather than following
  them), frame extraction uses a fresh private temp directory and copies each
  verified frame into place per frame through held fds (stale prior frame files
  are not removed), unsafe entries are
  skipped whole, fetches hold a shared lock while pruning takes an exclusive
  lock with a grace window, and errors are redacted class/errno summaries.

### Profiles and compatibility

- New state/config are profile-scoped; existing `XBOT_STATE_DIR` override remains
  (it does not relocate the media cache).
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
