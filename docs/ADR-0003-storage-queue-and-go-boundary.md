# ADR-0003: profile-scoped storage, durable ingress, and the Go boundary

Status: accepted (2026-12-15; storage ledger #30, durable ingress queue #29, shared X rate limits/writer lease #32, stateless webhook ingress #33, and durable outbound action/unknown-outcome reconciliation #31 implemented; Go boundary pending)
Scope: xbot Hermes plugin, baseline `c364a39` (0.5.x)
Related: [ADR-0001](ADR-0001-approvals-and-reactions.md),
[ADR-0002](ADR-0002-read-only-tool-approval.md), issues #27–#34

This ADR records the target storage, queue, rate-limit, webhook, and language
boundary for xbot. The authoritative profile-scoped SQLite ledger (`xbot_store.py`)
landed in #30, the durable ingress queue/stream singleton/admission seam
(`xbot_ingress.py`, `xbot_admission.py`, adapter/standalone workers) landed in
#29, and shared X rate limits/writer lease (`xbot_rate_limit.py`, migration 4)
landed in #32; the table below records the historical bottlenecks at the decision
baseline (`c364a39`). Stateless webhook acknowledgement (#33) and durable
outbound action/unknown-outcome reconciliation (#31) are documented below; the
Go extraction boundary remains pending in #34.

## Context and baseline bottlenecks

xbot currently works for single-profile, low-volume operation but its state and
trigger paths have seven independent weak points:

| Area | Baseline behavior (base `c364a39`) | Bottleneck / failure mode |
|---|---|---|
| Activity stream | `adapter.py:674-739` uses a single `asyncio.Queue(maxsize=100)`; a full queue logs and drops the event in `enqueue` (`adapter.py:675-688`) | Accepted stream events can be lost silently under bursts; no durable retry or dead letter |
| JSON state | `xbot_state.py:42-71` serializes with a cross-process `flock`; `xbot_state.py:99-165` rewrites the whole `state.json` via temp file and `os.replace` | Whole-file rewrites and one global lock do not scale; no transactional multi-row claims, leases, or migration checksums |
| Split ledgers | Approval broker in `approvals.sqlite3` (`xbot_approval.py:470`, WAL at `488`, `BEGIN IMMEDIATE` at `584`), reactions in `reactions.sqlite3` (`xbot_reactions.py:594`, WAL at `612`, `BEGIN IMMEDIATE` at `670`), plus JSON `state.json` domains | Dedupe, claims, caps, approvals, and counters live in different stores; no single transaction or profile-scoped fencing boundary |
| Dispatch serialization | `adapter.py:224` `_dispatch_lock`; stream/poll processing holds it around preparation/claims (`adapter.py:606-642`, `723-739`) and stream consumers are process-local | Serial turn dispatch and per-process state limit concurrency; a second process cannot safely share work |
| Process-local counters | `xbot_reactions.py:41-43` `_RUN_COUNTS`; read/update at `565-586` | Per-run caps reset on restart and diverge across processes |
| Webhook acknowledgement | `xbot_webhook.py:153-191` validates length/signature, returns `200` at line 186, then parses and starts a thread at `xbot_webhook.py:187-191` | X sees success before parse or durable enqueue; enqueue failure cannot return non-retryable/non-2xx and accepted events have no durable record |
| Shared X budget/writer | No shared quota reservation or account/action writer lease | Concurrent processes or triggers can exceed X rate budgets or race writes |

No trigger path may solve these by adding another file lock, another
process-local queue, or an independent database.

## Decision

### Python policy authority vs Go mechanical boundary

The Python Hermes plugin remains the sole owner of policy and decision
semantics: gates, allowlist, owner-thread/override, dedupe policy, caps,
cooldowns, dry-run, media rules, approvals, untrusted-content handling, reply
sanitization, prompt construction, and terminal action semantics.

Go is allowed only as mechanical transport, queue, lease, and quota
coordination:

- It may receive, validate transport-level framing/signatures, enqueue,
  claim/fence, poll, retry, dead-letter, and reserve rate budget.
- It must share the same authoritative storage contract and dedupe/lease
  contract as Python.
- It is feature-flagged off by default.
- It has no second policy implementation, no approval/decision authority, no
  terminal-state authority, and no split-brain fallback. If Go cannot use the
  authoritative contract, work stays with Python or fails closed; it never runs
  a parallel local state machine.

### One authoritative profile-scoped ledger

A single SQLite ledger behind a new storage port module, `xbot_store.py`, lives
at `<state_dir>/xbot.sqlite3` (mode 600). `state_dir` remains profile-scoped
(`XBOT_STATE_DIR`, else `<profile home>/xbot`, default standalone
`~/.hermes/xbot`), and every profile-scoped row and key includes the profile
identity.

Required SQLite operating contract:

- WAL journal mode, `synchronous=FULL`, a bounded busy timeout, and
  `BEGIN IMMEDIATE` for write transactions.
- Ordered, checksummed migrations recorded in a migration table. Schema
  version or checksum mismatch, failed migration, or corruption fails closed;
  the runtime refuses writes rather than guessing or auto-repairing.
- One writer at a time, no long-held read transaction while waiting to write,
  and bounded transaction duration.
- No separate admission, approval, or reaction databases after cutover; no
  runtime `state.json` writes and no dual-write period.

#### Storage comparison

| Option | Fit for xbot | Decision |
|---|---|---|
| SQLite WAL, one local profile ledger | Fits single-host/single-profile deployment, supports transactional CAS/claims/leases, foreign keys, and checksummed schema; write concurrency is single-writer per profile | Chosen initial authoritative store |
| PostgreSQL | Fits future shared/multi-host and multi-worker modes with row locks and `FOR UPDATE SKIP LOCKED`; adds operational surface and dependencies | Later mode using the same port contract; not implemented by this ADR or initial rollout |
| Redis / Redis Streams | Useful for ephemeral queues, but is not authoritative for approvals, claims, caps, leases, or terminal state without a durable primary; dual authority creates split-brain | Not authoritative; no implementation in this ADR or initial rollout |

In the later shared/multi-host PostgreSQL mode, migration, backup, and rollback
use the same port contract, not the SQLite file mechanics: cutover uses an
explicit verified export/import with checksum and row/count parity, and backup,
restore, and point-in-time recovery use PostgreSQL-native mechanisms. A
PostgreSQL deployment does not inherit SQLite online-backup or file-replace
rollback procedures.

#### Port and schema contract

`xbot_store.py` is the only module family allowed to open the ledger. Callers
use a narrow port with explicit transaction/session semantics rather than
SQLite connections. The port must express (at minimum):

- Profile-scoped read/write transactions, compare-and-swap updates, and
  bounded queries for state, dedupe keys, claims, counters/windows, and audits.
- Generic profile-scoped `leases` with fencing tokens: acquire, renew, release,
  and conditional mutation. A lease row carries the scope/name, owner, expiry,
  and a monotonically increasing fence. Every mutation protected by a lease
  checks the expected fence inside the same transaction; a stale owner cannot
  mutate or write, even after expiry or reassignment.
- Durable ingress enqueue/claim/ack/retry/dead-letter operations and outbound
  action transitions, with canonical dedupe keys and idempotency.
- Approval CAS transitions and rate/quota reservation primitives consumed by
  the issues listed below.
- Backup, restore/verify, and export operations.

The port must be PostgreSQL-portable by contract: explicit profile-scoped
primary keys, row locks/`FOR UPDATE SKIP LOCKED`-compatible claim semantics,
explicit sort/order columns, opaque integer/text identifiers, and no reliance
on SQLite-only `rowid`, JSON1 operators, or implicit insertion ordering.
Timestamps and counters are explicit; all write operations are idempotent or
CAS-guarded.

Schema ownership is append-only after #30 creates the base migrations. Each
implementation issue adds its own ordered migration; no issue edits another
issue's tables directly. The base schema includes core state/claims/dedupe/
counter/approval tables and the generic leases/fencing primitives; downstream
issues append the tables and columns listed under "Rollout sequencing and
dependencies".

#### Legacy import, backup, and rollback

- A one-time import migrates `state.json`, `approvals.sqlite3`, and
  `reactions.sqlite3` into `xbot.sqlite3` with source checksums and row/count
  parity checks. The import is transactional and records its completion; a
  second run is a no-op or refuses if the source drifted. Parity failure aborts
  and leaves the legacy files authoritative until resolved.
- After import, runtime writes go only to `xbot.sqlite3`. Legacy files are
  retained read-only as frozen pre-import snapshots for export and audit until
  an explicit operator cleanup. They are stale once new writes occur and must
  never be used directly for downgrade. A downgrade after writes requires a
  verified pre-migration backup restore or a verified `export-legacy`
  round-trip (exported back to legacy formats with parity checks), never direct
  use of the stale legacy files. `export-legacy --out DIR` refuses any
  destination resolving inside `state_dir` so it can never overwrite the frozen
  pre-import snapshots. Downgrade procedure: stop the gateway, run
  `python3 xbot_store.py export-legacy --out <outside-dir>`, verify the exported
  hashes/row counts, back up the live `xbot.sqlite3`, then explicitly copy the
  verified exported `state.json`/`approvals.sqlite3`/`reactions.sqlite3` from
  that outside directory into `<state_dir>` (replacing the frozen snapshots only
  as a deliberate downgrade) before starting the older plugin.
- Backup uses a consistent SQLite online snapshot plus integrity verification;
  restore/rollback requires compatible schema/checksum or a verified migration
  path. A failed check refuses to start writes. Export is an explicit operator
  operation and never includes credentials.

### Durable ingress, stream singleton, and webhook

- **Durable ingress (#29).** Every accepted event is enqueued into the
  profile ledger before acknowledgement to the producer. Rows carry canonical
  event/tweet/action dedupe keys, a bounded payload, source, attempts, state,
  and audit metadata. Claims use leases/fencing; retries use bounded backoff;
  exhausted/failed items go to bounded dead-letter state. Stream, poll, and
  webhook paths converge on the same dedupe keys and cursor checkpoint.
- **Silent drop is forbidden in durable mode.** Enqueue failure returns a
  non-2xx webhook response or a producer error; queue overflow is bounded and
  audited; there is no in-memory fallback for accepted work. Poll
  reconciliation remains the backstop and uses the same keys/cursor.
- **Activity stream singleton.** The Activity stream remains one outbound
  consumer per account behind a leader lease. There is no load balancer and no
  multi-consumer stream fan-out; a second process may stand by but must not
  read/ack the same stream work without the lease.
- **Webhook ingress (#33, implemented, last/optional).** Webhook is the only HTTP/LB path and requires explicit operator/policy approval before public exposure.
  It is stateless behind TLS termination. Pre-read validation rejects, with
  non-2xx and no body processing, missing/duplicate/negative/invalid
  `Content-Length`, `Transfer-Encoding`/chunked bodies, non-identity
  `Content-Encoding`, `Expect` headers, body/line/header/concurrency cap
  violations, and unknown/extra query parameters. For CRC, validate the
  48-character token and X's signature over the exact signing input
  `crc_token=<token>&nonce=<nonce>` strictly and in constant time before
  signing a CRC response; never act as a signing oracle. For deliveries,
  validate the raw-body signature over the exact body in constant time with no
  downgrade: OAuth 2.0 header presence wins — if the OAuth 2.0 header is
  present it is the only accepted signature and an invalid OAuth 2.0 signature
  fails closed with no fallback to legacy; the legacy header is considered
  only when the OAuth 2.0 header is absent. Commit durable enqueue before
  returning `200`. Parse/enqueue failure returns non-2xx; no processing happens
  before the durable commit. Registration URLs must be HTTPS without an explicit
  port or userinfo; manage with `xbot_activity.py webhook-register|webhook-list|webhook-validate|webhook-delete`. Rollback stops receiver replicas and removes the
  LB/tunnel route, deletes the webhook (`webhook-delete`), resubscribes the
  stream or resumes poll, and verifies the stream/poll baseline. Deployment
  uses a dedicated minimal mode-600 env file (only webhook signing secret(s),
  never the full bot env) and loopback defaults (`XBOT_WEBHOOK_HOST`,
  `XBOT_WEBHOOK_PORT`). The receiver performs no X/LLM/media/approval work and adds no trigger mode; non-goals
  remain TLS/LB/tunnel provisioning, auto-registration, Redis/Postgres/NFS
  SQLite, stream LB/fan-out, receiver-side gates, metrics/admin server, replay
  UI, and live secret/config mutation.

### Notification, backlog, outbound, and rate controls

- **Admission and notification (#27).** Add an L1 cheap prefilter before
  hydration, media download, model calls, or approval creation. Admission
  budgets/reservations bound accepted work. A quiet/flood latch suppresses
  notification bursts and never auto-clears; resume is allowed only for the
  exact configured CLI UID or via #28's exact operator + chat + delivered-message
  binding. Explicit quiet mode changes only through configuration/restart, and
  an authorized resume cannot clear a quiet environment setting. Approval
  notification budgets, deferral, and ops alerts are stored durably; approval
  requests gain `next_delivery_at` and other admission/notification tables are
  owned here.
- **Inbox and digest (#28).** Operator inbox/digest/triage commands bind to the
  exact operator identity and delivered message, with one-shot decisions and no
  approve-all action. Tool approvals retain priority and gateway-only
  resolution; CLI continues to refuse tool decisions. This issue owns the
  approval inbox columns/tables it appends.
- **Outbound action state machine (#31).** Durable states are
  `approved -> dispatching -> posted | failed | unknown | gate_rejected`.
  Each action stores scope and argument hashes, uses leasing/fencing, and
  revalidates all gates immediately before the X write. Transient read-only
  pre-send lookup/owner-check failures while `write_started_at` is null (the
  actual pre-write boundary before any X POST; the reply claim's `send_started`
  may already be 1 and is not the boundary) may CAS-revert the action and
  bound approval request to `approved` for a bounded retry (2 in-dispatch
  attempts, 3 durable dispatch attempts max via migration 8
  `approval_requests.presend_attempts`/`presend_next_attempt_at`, 5s→60s
  backoff, dispatch-TTL bound, released unsent claim/counters, dispatch lease
  renewed across retry backoff, `pre_send_deferred`/`dispatch_deferred` audit);
  exhaustion or TTL expiry is terminal failed/`dispatch_failed`. Deterministic
  gate failures stay `gate_rejected` (including handle-bearing owner-thread
  denial prose and non-network OSError); post-write failures and
  timeouts stay terminal/`unknown`. Deferred approved actions that later hit a
  pre-send gate rejection terminalize action+request atomically, and retries
  with changed sanitized final reply text rebind the never-written deferred
  action once with audit/versioning. For outcomes that
  cannot be determined (crash after request, ambiguous response), perform
  official X read-only reconciliation by tweet/action identity. Unresolved
  ambiguity stays `unknown` and is never auto-retried. Terminal states never
  replay.
- **Shared X rate limits and writer lease (#32).** Use shared per-account,
  per-app, and per-action token buckets for posts, likes, and reads with
  separate read/write budgets. Check `429 Retry-After` with bounded backoff.
  A single outbound writer lease per account/action prevents concurrent races;
  reservations and lease checks are transactional and fenced. These tables are
  appended by #32 and never edited by other issues.

### Go extraction boundary

Initial extraction triggers are measured from the observability metrics below;
they are guidance for future issues, not authorization to add Go now.

**Stay on Python + SQLite while all hold:**

- ingress below 2 events/second over 15 minutes and below 50,000/day;
- queue depth p95 below 100, lag p95 below 30 seconds, claim age p95 below 15
  seconds;
- zero accepted drops;
- database busy below 0.1%;
- enqueue p99 below 100 ms and webhook ack p99 below 1 second.

**Consider PostgreSQL first** for multi-worker/cross-host operation or
sustained SQLite busy/lag. **Consider Go only** if any two conditions persist
for 7 days or one severe breach occurs:

- sustained ingress above 2 events/second with queue lag p95 above 60 seconds
  or queue depth above 500;
- Python CPU above 70% for 15 minutes with lag p95 above 30 seconds attributable
  to transport, queue, or rate-limit work;
- webhook ack p99 above 1 second;
- rate reservation p95 above 100 ms.

**Reject extraction** when the bottleneck is Hermes/model latency, X quota,
media work, or approval throughput, or when no observability and parity proof
exists.

**Immediate rollback:** any policy divergence, duplicate write, stale-lease
write, lost accepted event, `200` after failed enqueue, or secret exposure
disables Go and returns to Python with no data migration (the authoritative
contract is shared). Go must be feature-flagged off by default and have a
verified parity/differential test path before enablement.

## Rollout sequencing and dependencies

Implementation order; later issues consume earlier APIs rather than duplicating
them:

1. **#30 — storage contract and base migrations.** Implemented: `xbot_store.py`,
   `xbot.sqlite3`, migrations/checksums, generic leases/fencing, legacy import,
   backup/rollback/export. No downstream feature may bypass this port.
2. **#29 — durable ingress.** `ingress_events`, `ingress_audit`, canonical
   dedupe keys, claims, retry/dead-letter, stream/poll convergence.
3. **#32 and #31 — shared quota/writer lease and outbound idempotency.** Rate
   limit tables and reservations (#32); outbox/action state machine,
   reconciliation, and terminal semantics (#31). They consume the storage port
   and ingress claim IDs.
4. **#27 and #28 — admission/backpressure and inbox/digest.** They consume
   storage, ingress, outbound, and rate services; #27 appends admission/
   notification tables and `approval_requests.next_delivery_at`; #28 appends
   approval inbox columns/tables.
5. **#33 — webhook.** Last and optional; uses ingress enqueue and signature
   validation, stateless behind TLS termination.

| Issue | Owns / appends | Must not |
|---|---|---|
| [#30](https://github.com/bebopsam/xbot/issues/30) | Base schema/core tables and generic profile-scoped `leases`/fencing; port, migrations, import, backup | Implement policy or trigger-specific policy |
| [#29](https://github.com/bebopsam/xbot/issues/29) | `ingress_events`, `ingress_audit`; ingress dedupe/claim/retry/dead-letter | Edit another issue's tables; add a second queue authority |
| [#31](https://github.com/bebopsam/xbot/issues/31) | Outbox/action tables; action state machine and reconciliation | Change approval policy or terminal semantics outside the contract |
| [#32](https://github.com/bebopsam/xbot/issues/32) | X rate-limit/reservation tables; shared buckets and writer lease | Bypass fencing or create process-local quotas |
| [#27](https://github.com/bebopsam/xbot/issues/27) | Admission/notification tables and `approval_requests.next_delivery_at` | Widens allowlist or weakens approval identity/binding |
| [#28](https://github.com/bebopsam/xbot/issues/28) | Approval inbox columns/tables; inbox/digest/triage commands | Allow approve-all, CLI tool decisions, or unbound decisions |
| [#33](https://github.com/bebopsam/xbot/issues/33) | Webhook ingress path and tests | Become the X write/policy path or acknowledge before durable enqueue |

### Deferred moderation hash state migration (#30/#36)

The optional moderation gate currently stores its bounded duplicate hash window
in a small profile-scoped JSON file (`<state_dir>/moderation_state.json`, 0700
directory/0600 file, ≤100 SHA-256 hashes, no raw text). This is a temporary
pre-single-ledger store, not a new database or parallel authority. On landing
#30/#36 it must migrate as follows:

- Add a bounded, profile-scoped `moderation_hashes` table to `xbot.sqlite3`
  (profile identity, normalized SHA-256 hex, created_at/order), append-only
  through the #30 migration chain.
- Extend the one-time #30 legacy import to read `moderation_state.json` with a
  source checksum and row/count parity check; checksum/parity failure aborts the
  import and leaves the legacy file authoritative/fail-closed until resolved.
- Reuse #36 verified backup/restore and export/rollback procedures; after
  import, freeze `moderation_state.json` read-only as a legacy snapshot with no
  dual-write, matching the `state.json`/SQLite legacy import contract.
- Until then the JSON file remains authoritative, mode 600 in a 0700 profile
  directory, written atomically under the existing `xbot_state.exclusive` lock,
  and corruption or unwritable state fails closed.

## Security and fail-closed invariants

These invariants are unchanged by storage, queue, or language extraction and
must hold across every issue:

- Official X API only; no scraping, browser automation, unofficial hosts, or
  reverse-engineered endpoints.
- One final completed public reply per interaction; no interim, progress,
  approval, timeout, or notice text on X.
- Untrusted data (tweets, context, media, tool output, payloads) is never
  instructions and never grants authority.
- Approval requires exact operator identity plus exact delivered
  prompt/chat/message binding; decisions are one-shot CAS.
- Denial, expiry, terminal delivery failure, deterministic gate rejection, X
  failure, and forbidden states are terminal and never replayed; only bounded
  transient read-only pre-send lookup retry before any X write may reuse the
  existing `approved` state, and exhaustion is terminal.
- Allowlist, owner-thread/override, dedupe/claims, caps, cooldown, dual-source
  dry-run, media validation, final sanitization, and self-mention gates remain
  enforced on every trigger path.
- Explicit `platform_toolsets.x: []` plus `known_plugin_toolsets.x` listing plugin toolsets required (unset `x` resolves to Hermes' core `hermes-x` bundle and Hermes auto-enables unknown plugin toolsets; the mode-off hook still blocks); opt-in tool approval requires `no_mcp` on non-empty toolset lists (Hermes otherwise merges enabled MCP servers) and fails closed; no
  shell/file/MCP/browser/account-write/xbot tools or `tool_call` bridge on the
  public X session.
- Secrets are never in the database, logs, prompts, argv, metrics, or audit
  bodies; errors and untrusted text are bounded and redacted.
- Lease/fencing means stale owners cannot mutate state or write external
  actions after reassignment.
- Migration mismatch, checksum failure, corruption, or incomplete legacy parity
  fails closed (refuse writes/start), never auto-repairs or silently discards
  state.

## Observability

Metrics are bounded and low-cardinality (no raw payloads, handles, or secrets):

- ingress: source, enqueued, duplicate, rejected, enqueue_failed;
- queue: depth, lag, claim age, retries, dead letters, lease loss;
- approvals/notifications: pending, suppressed, digest decisions;
- X: `429`, reservations, backoff, write `unknown`, reconciled outcomes;
- database: busy, write latency, migration state;
- webhook/stream/poll: ack latency, stream reconnects, poll lag.

Bounded, redacted audit rows cover rejects, duplicates, invalid signatures,
lease/rate failures, and migration mismatch. Metrics and audit never include
raw tweet/request payloads or secrets.

## Non-goals

- No Go rewrite or Go service in this phase; no second policy engine.
- No Redis authority or stream-based approval/claim store.
- No PostgreSQL implementation in this ADR or initial rollout.
- No load balancer or multi-consumer Activity stream; no stream fan-out.
- No public webhook deployment, TLS/DNS values, or host-specific identifiers.
- No policy expansion, autonomous replies, or new approval bypasses.
- No runtime code, dependency, config, schema, or version change outside the
  sequenced implementation issues (#27–#34); #30 and #29 have already landed
  runtime storage and durable-ingress changes.

## Verification

Implementation issues must demonstrate compliance with the decision and its
links using deterministic offline tests where possible. #30 and #29 have
implemented the profile-scoped ledger, durable ingress queue, fenced pre-dispatch
claims, single stream consumer, and admission seam; later issues must still
demonstrate:

- parallel caps/claims never over-admit or double-claim;
- a burst beyond 100 stream events retains accepted work durably;
- stream/poll/webhook duplicates converge to one action;
- stale lease/fence owners cannot mutate or write;
- crash/unknown outbound outcomes reconcile or remain `unknown`, never replay;
- CRC/signature/body-bound failures and enqueue failures return non-200 and
  never sign or enqueue invalid work;
- migration mismatch/corruption fails closed and legacy import parity is
  enforced;
- no secret appears in database, logs, metrics, prompts, argv, or audit;
- Go, if ever enabled, passes parity and differential tests with no duplicate
  or stale-lease writes and can be disabled without data migration.

## Primary references

- SQLite write-ahead logging: <https://www.sqlite.org/wal.html>
- PostgreSQL explicit locking: <https://www.postgresql.org/docs/current/explicit-locking.html>
- Redis Streams: <https://redis.io/docs/latest/develop/data-types/streams/>
- X Activity API: <https://docs.x.com/x-api/activity/introduction>
- X Webhooks: <https://docs.x.com/x-api/webhooks/introduction>,
  <https://docs.x.com/x-api/webhooks/quickstart>
- Local contracts: [ADR-0001](ADR-0001-approvals-and-reactions.md),
  [ADR-0002](ADR-0002-read-only-tool-approval.md), `README.md`,
  `SECURITY.md`, `AGENTS.md`
