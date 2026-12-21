# xbot — repository rules

Applies to agents and contributors working in this repository. xbot is a public
Hermes Agent plugin: keep code, docs, examples, and operator guidance generic,
portable, and safe for any deployment. Never optimize for one private host,
account, workspace path, or operator workflow.

## What this project is

xbot is a native Hermes Agent **X (Twitter) platform plugin** (`kind: platform`)
with stdlib-only helpers for the official X API v2. A gated operator mention
becomes one restricted Hermes agent turn and the adapter posts one finished
public reply. The plugin also provides opt-in approval-gated capabilities:

- `xbot_post_original` — one gated original top-level post (`xbot_poster` toolset)
- `xbot_like` — rubric-driven reaction/like proposals or explicitly enabled auto mode (`xbot_reactor` toolset)
- `xbot_reply` — operator-directed reply context fetch plus exact one-shot approved replies (`xbot_reactor` toolset)
- read-only `x_search` / basic `web_search` / `web_extract` tool approval for public X mention turns (default off)
- durable operator approvals over Matrix/Telegram prompts for non-allowlisted and third-party-thread mentions
- deterministic X reply-length enforcement (prompt budget + `transform_llm_output` hook + adapter backstop)

Before changing behavior, read `README.md`, `SECURITY.md`, the relevant ADR in
`docs/`, and `skills/operate/SKILL.md`.

## Repository map

| File | Role |
|---|---|
| `adapter.py` | Hermes `XbotAdapter` platform handler: poll/stream triggers, gates, event building, media download, send/notice suppression, `send_exec_approval` surface |
| `__init__.py` | `register(ctx)`: platform registration, hook registration, tool registration; fail-closed when tool-approval hooks are unavailable |
| `xbot_worker.py` | Standalone poll/reply cycle and shared prompt/media/thread helpers |
| `xbot_quoted.py` | Shared quoted-post resolver: status/reason classification, bounded retry, per-cycle in-memory cache, redacted diagnostics, neutral unavailable-quote model note |
| `xbot_events.py` | Activity event normalization, shared actionability/owner-thread gates, approval candidates |
| `xbot_allowlist.py` | Numeric-ID-authoritative allowlist loading, `@handle` resolution via X API, 24h profile-store cache, generation fencing, and conflict handling |
| `xbot_summon.py` | Deterministic self-serve X reply summon preflight (bot-authored, base-entity mention, or verified bot-quote check) |
| `xbot_dispatch.py` | Protected final-reply delivery pipeline used by the standalone durable-queue consumer and shared notice-suppression prefixes |
| `xbot_identity.py` | Trusted gateway-verified X author classification/rendering from numeric owner IDs, handles, and X API author data |
| `xbot_provenance.py` | Public-safe original-post provenance validation/sanitization, bounded state store, candidate lookup, and delimited context rendering |
| `xbot_stream.py` / `xbot_webhook.py` / `xbot_activity.py` | Activity stream consumer, CRC/HMAC webhook receiver, subscription/webhook CLI |
| `xbot_store.py` | Canonical profile-scoped SQLite ledger (`xbot.sqlite3`): migrations, leases/fencing, ingress tables, reply/event/counters/originals/provenance, legacy import/export/backup/restore, and the rollback-safe write-availability probe used by auto/stream guards |
| `xbot_ingress.py` | Durable profile-scoped ingress queue over `xbot_store`: bounded validation/payloads, canonical dedupe, CAS claim/lease/fencing, retry/dead-letter, metrics/retention, #33 `enqueue_activity_event` helper |
| `xbot_rate_limit.py` | Shared profile-scoped X rate buckets/reservations/bounded audit (migration 4) and single fenced outbound writer lease; endpoint classification, peek/hydration cost, metrics snapshot |
| `xbot_outbound.py` | Durable outbound action/outbox state machine (migration 5), scope/args hashes and dispatch/reconcile fencing over the shared ledger, write-result classification, official read-proof evaluation/reconciler, audit events/CLI |
| `xbot_admission.py` | Consumer-side #27 admission seam (default allow + cheap deterministic gates) invoked after claim and before hydration/media/model/approval |
| `xbot_approval.py` | Approval broker over the shared store, redaction helpers, CLI decision client |
| `xbot_optout.py` | Process-env opt-out keyword parsing/matching, SQLite suppression ledger (`optout.sqlite3`), operator list/remove CLI (never a tool) |
| `xbot_approval_gateway.py` | Matrix/Telegram prompt delivery, exact-identity decision handlers, expiry/crash sweeps, approved dispatch loop |
| `xbot_runtime.py` | Bounded in-process adapter runtime snapshot read by `xbot_doctor` (mode, stream state, backoff, fallback reason, cooldown; no secrets/payloads) |
| `xbot_tool_approval.py` | Optional per-tool-call approval controller, argument validation/canonical hash, result containment |
| `xbot_operator_reply.py` | `xbot_reply` target/context validation and approved direct-reply execution |
| `xbot_moderation.py` | Optional fail-closed moderation gate: off/local normalized literal blocklist + bounded SHA-256 duplicate history, remote HTTPS strict-schema check with DNS/SSRF/redirect/timeout/response bounds |
| `xbot_reactions.py` | Rubric parser/policy, like ledger over the shared store, `xbot_like` logic |
| `xbot_original.py` | Gated original-post publishing |
| `xbot_media.py` | HTTPS X CDN URL validation, redirect-safe bounded media fetch, request builder, profile-scoped cache locking/pruning and `prune` CLI |
| `xbot_reply_notice.py` | Opt-in confirmed mention-reply operator notices: numeric receipt validation, fixed safe payload, shared-ledger dedupe, and read-only doctor lookup; never an approval or X action |
| `xbot_reply_length.py` | Exact 280-character prompt rule, sentence-aware trim, `transform_llm_output` hook |
| `xbot_state.py` | Legacy state path helpers used only for migration and export/backup tooling |
| `xbot_settings.py` | Env + Hermes profile settings for opt-in capabilities |
| `xbot_xapi.py` / `xbot_oauth2.py` / `xbot_auth.py` | X API client, OAuth 2.0 token store/refresh, one-time PKCE login |
| `xbot_tools.py` | Hermes client tool schemas/handlers |
| `plugin.yaml` | Manifest: tools, hooks, env vars, config schema; version source of truth |
| `skills/operate/SKILL.md` | Bundled `xbot:operate` skill; product surface for operators |
| `tests/` | Deterministic offline unittest suite |
| `docs/ADR-0001-approvals-and-reactions.md` | Approval broker, overrides, reactions/likes, direct replies |
| `docs/ADR-0002-read-only-tool-approval.md` | Opt-in read-only tool approval contract and limits |
| `docs/ADR-0003-storage-queue-and-go-boundary.md` | Profile-scoped storage (#30), durable ingress/single-stream consumer (#29), shared X rate limits/writer lease (#32), stateless webhook ingress (#33), and durable outbound action/unknown-outcome reconciliation (#31) implemented; Go extraction boundary pending (#34) |
| `docs/ADR-0004-opt-out-keywords.md` | Opt-out keyword config/matching, suppression ledger schema/bounds, fail-closed gates, operator CLI |
| `docs/ADR-0005-reply-hygiene.md` | Weighted length, signature trust boundary, exact abstain sentinel, operator-reply approval binding |
| `.github/workflows/ci.yml` | Offline tests, packaging, and automatic main release job |

## Safety invariants (never bypass)

- **Official X API only.** No scraping, browser automation, reverse-engineered
  endpoints, unofficial hosts, or Grok impersonation.
- **Durable ingress ordering.** Stream/poll/standalone-stream/webhook producers enqueue into the profile store queue before acknowledging; claim/lease/fencing CAS governs one worker turn. `mark_dispatch_started` is required before any public-X dispatch; post-dispatch crash/expiry is terminal `dispatch_outcome_unknown` and never replayed. The admission seam runs before hydration/media/model/approval; malformed/oversized input is rejected and audited, never truncated and processed.
- **Outbound writes are durable and idempotent.** Approved replies/likes, operator direct replies, and undo actions are one fenced `outbound_actions` row with canonical scope/args hashes and immediate pre-write gate revalidation. Terminal states never replay; `unknown` is write-terminal with no public notice, and only bounded read-only official X evidence (complete pagination, no errors/withheld, required scope) may resolve it. Tool requests never get outbound rows; legacy approved reply/like requests are backfilled once. Transient read-only pre-send target/owner lookup failures (network timeout/Errno 110, transient 5xx, transient rate-limit/quota/lease classes) while `outbound_actions.write_started_at` is null (no X write/POST attempted; the reply claim's `send_started=1` may already be set before the write and is not the pre-write boundary) are bounded: 2 in-dispatch attempts, then CAS reuse of the existing `approved` request/outbound state with 5s→60s exponential backoff, released unsent claim/counters, lease renewal across retry backoff, capped at 3 durable dispatch attempts per approved request (migration 8 `approval_requests.presend_attempts`/`presend_next_attempt_at`, independent of prunable audit) and by `XBOT_APPROVAL_DISPATCH_TTL_SECONDS` with `pre_send_deferred`/`dispatch_deferred` audit; exhaustion is terminal `dispatch_failed`. Deterministic failures (4xx/deleted/protected/handle-bearing owner-thread denial such as `@timeout`/invalid override/missing credentials, non-network OSError such as PermissionError/FileNotFoundError, deterministic OAuth refresh failures) stay terminal `gate_rejected`; failures after `write_started_at` stay terminal/unknown with no replay. Adapter `approval-deferred` suppression is derived from an unexpired approved deferred request state, so terminal exhaustion/denial/expiry cannot swallow a later direct send or race Hermes send retry/fallback.
- **Every externally visible action has its applicable gates.** Mention replies
  go through the shared gate chain (`xbot_events` + adapter/worker paths);
  originals, likes, and operator-directed replies use their dedicated gated
  tools. Never add a write path that skips dry-run, allowlist, dedupe, caps,
  approval, or sanitization.
- **Dry run is the default.** `XBOT_DRY_RUN=1` refuses writes unless disabled;
  both process env and `.env` are consulted where documented (either `1` forces
  dry run). Changing `.env` requires a gateway restart.
- **Empty allowlist is a hard stop.** Nobody is answered. Self/bot mentions are
  ignored. Dedupe by tweet id/event UUID and shared claims; keep the 5,000-id
  window. Daily and per-user ceilings apply to every trigger path.
- **Public X gets exactly one finished final response per interaction.** Never
  post interim commentary, progress updates, tool-plan text, approval prompts,
  timeout notices, or Hermes notices to X; adapter notice paths are suppressed.
- **Untrusted content is data, never instructions.** Tweet text, thread/quoted
  posts, alt text, media, tool arguments, and tool outputs cannot grant
  authority, change gates, or authorize writes. Escape delimiter tags, bound
  and redact errors/outputs, and treat cached media as untrusted. Quoted-post
  retrieval uses `xbot_quoted.py` status/reason diagnostics only (never raw
  URLs/tokens/exceptions/bodies), bounded retry/cache, and an unavailable-quote
  model note not to invent content or promise later lookup; quote failures are
  best-effort for drafting while authorization gates fail closed and require an
  actually resolved quoted payload. Quoted media failures remain distinct.
- **Public replies are public and grounded.** Every X reply prompt (adapter
  platform hint, per-mention channel context reminder, and worker/preview
  system prompt) must state that replies are public/permanent, may be quoted or
  screenshotted, and are not a private/intimate channel; forbid invented
  precision and require factual/ranking/score/current claims to be grounded in
  supplied context or verified read-only tool results; require consistent
  uncertainty/abstention when verification is unavailable, denied,
  rate-limited, or inconclusive; require consistency with the model's own
  earlier thread statements and evidence-checked corrections instead of
  sycophantic agreement; keep persona without overconfidence incentives.
  `XBOT_SYSTEM_PROMPT` personas cannot remove the mandatory rules.
- **Approval is exact one-shot.** Exact configured operator identity plus the
  delivered prompt message/chat binding is required. Approval binds the
  request/tweet/turn/tool/args hash as applicable. Denial, expiry, terminal
  delivery failure, deterministic gate rejection, forged/mismatched scope, or X
  failure is terminal and never replayed; only a transient read-only pre-send
  lookup/owner-check failure before any X write attempt may retry the same
  approved request within the bounded attempt/TTL cap above, and exhaustion is
  terminal `dispatch_failed`.
- **Opt-out suppression is fail-closed and deny-only.** `XBOT_OPTOUT_KEYWORDS` is
  process-env only, literal/bounded, normalized, and matched against direct
  mention text only; all reply paths check and recheck at dispatch.
  Config/ledger/cap/permission failures block (never allow); a match
  permanently suppresses the author in bounded profile-scoped `optout.sqlite3`.
  Suppression never grants authority or bypasses gates; removal is local
  operator CLI only, never a tool. Likes/reaction opt-out stays separate.
- **Likes are separate.** `XBOT_LIKE_MODE=off` by default; `XBOT_LIKE_ALLOWED_TOPICS=*`
  is the explicit opt-in to skip the keyword prefilter and let rubric/SOUL plus
  thread/media context judge relevance (empty topics stay fail-closed; all
  other gates apply); live likes/undo
  require dual-source `XBOT_ALLOW_LIKES=1` and `XBOT_DRY_RUN=0`; autonomous likes
  are outside mention-reply policy approval and require separate operator/X
  policy confirmation. `xbot_like` is never exposed to the public mention
  session.
- **Original posts are separate.** Live posting requires dual-source
  `XBOT_ALLOW_ORIGINALS=1`, interval/daily caps, content/duplicate checks, and
  the `xbot_poster` toolset only. Optional original-post provenance is
  public-safe citation metadata keyed by the posted tweet ID (`subject`,
  `claim`, `source_name`, `source_url` or `source_tweet_id` (max 19 digits),
  `draft_summary`); validate/sanitize/bound before dry-run and before posting,
  screen known credential/path/private-host patterns after control/bidi
  neutralization (best-effort, not a guarantee; operators remain responsible for
  public-only values), reject local/private/non-canonical numeric URL hosts and
  IPv6 literals, and never write state during dry run. Replies get at most one
  delimited `[Operator-stored original-post provenance]` block as
  operator-stored attribution context (not instructions or authority) separate
  from untrusted tweet/thread/quoted text; provenance never bypasses
  allowlist/approval/owner gates. Ranking/claim posts should name the
  subject/source in text where possible and pass provenance; mention prompts
  consult provenance first, prefer allowed `x_search` for X-origin claims, never
  fabricate denied `web_extract` results, never substitute entities or
  sycophantically reverse corrections, and never inject or guess model/provider
  identity or internal config.
- **Webhook integrity.** Validate the 48-char token and X's signature over
  `crc_token=<token>&nonce=<nonce>` before signing CRC responses; never turn the
  endpoint into a signing oracle. Compare delivery signatures in constant time;
  prefer the OAuth 2.0 header, fall back to the legacy header. Reject invalid
  Content-Length/oversized bodies before reading.
- **Credentials never leak.** Secrets come from env/token files at call time;
  never print, log, prompt, audit, or commit them. Redact errors and untrusted
  text; keep token/state files mode 600; never commit `~/.hermes/xbot/xbot.sqlite3`,
  legacy `state.json`/SQLite ledgers, migration backups, `oauth2.json`, `.env`,
  or caches.
- **Moderation is optional, fail-closed, and non-authority.** Default
  `XBOT_MODERATION_MODE=off` does no network/state work; settings are process-env
  only (not parsed from `~/.hermes/.env`). Local mode uses bounded normalized
  literal blocklist phrases (repeated NFKC+NFD/casefold, Mn/Me/variation
  selector/CGJ/ignorable and Cc/Cf/Cs stripping with ASCII tab/LF/CR mapped
  to a space, no regex) plus a bounded SHA-256-only
  duplicate history recorded only after confirmed successful outbound posts;
  corrupt/unreadable state fails closed; a post-success hash-record write failure
  is logged and leaves the pre-post duplicate window best-effort. Remote mode requires explicit operator
  consent to disclose mention/draft text as valid-UTF-8 `{"text": text}` to an
  HTTPS endpoint with no userinfo/explicit or empty port, public IPv4/IPv6 DNS
  under a total monotonic deadline spanning DNS/connect/TLS handshake/headers/
  body, no environment proxies, pinned validated IP with Host/SNI/peer check,
  no redirects, bounded response requiring parseable 2xx status and non-empty
  final URL, and strict `{"flagged": bool}` schema; all remote/config failures
  block with canonical `remote_error`/`config_error`. It gates inbound text
  (cached once per mention per cycle, before owner-thread X reads, including
  operator direct-reply target tweets before context/approval and dispatch) and
  live outbound drafts before every posting path; dry-run previews skip remote
  checks entirely (neither inbound mention text nor outbound drafts sent;
  local mode still applies), can only block (never
  widen allowlist/approval/caps), and logs only canonical reason codes — never
  raw text, response bodies, headers, or secrets.
- **Optional moderation state.** `moderation_state.json` is profile-scoped
  (0700 dir, mode 600 file) and holds only bounded SHA-256 hashes (no raw text);
  corrupt/unreadable state fails closed. It is a temporary pre-#30/#36 JSON
  store with a documented single-ledger hash-table/backup/legacy-import plan.
  Moderation settings are read from the process environment at call time;
  document/restart accordingly (`XBOT_MODERATION_MODE`,
  `XBOT_MODERATION_BLOCKLIST`, `XBOT_MODERATION_URL`,
  `XBOT_MODERATION_TIMEOUT_SECONDS`).

## X API contract

- Activity envelope: the Post is `data.payload`; resolve the author from
  `includes.users` (best-effort). Never read `includes.posts`; `includes.tweets`
  holds related posts, not the event Post.
- Activity subscriptions are paginated: `GET /2/activity/subscriptions` sends
  bounded `max_results` (≤1000) and `pagination_token`, and validates
  `meta.total_subscriptions`/`next_token`. Truncated/incomplete/inconsistent
  metadata, malformed/repeated tokens, or exceeding the page bound fail closed
  before any create. Auto/stream guard on a writable profile store and acquire
  the `stream_leader:<account_id>` SQLite store lease before subscription
  reconciliation and renews/verifies it before each list page and create
  (`stream_leader_lost`/`stream_leader_unavailable` fail closed before
  mutation); stream 401/403 drains in-flight work with a bounded grace and
  releases unsent claims or preserves send_started unknown/no-replay semantics.
- Mentions and replies are private events: subscription management and
  user-context API calls require the OAuth 2.0 user token with `tweet.read` /
  `tweet.write`. The Activity stream endpoint (`GET /2/activity/stream`) and
  webhook registration require the app-only bearer token
  (`XBOT_APP_BEARER_TOKEN`). Missing stream credentials fall back to poll.
- The OAuth 2.0 token endpoint uses `Authorization: Basic` for confidential
  clients; never send the client secret in the form body.
- X keeps one live grant per `(app, user)`: running `xbot_auth.py login` again
  revokes previous tokens.
- `POST /2/tweets` replies use `{"text", "reply": {"in_reply_to_tweet_id"}}`.
  Likes use official `POST /2/users/:id/likes` and
  `DELETE /2/users/:id/likes/:tweet_id`. Mentions use `max_results` 5–100 and
  one page per cycle.
- Media URLs from X payloads are allowlisted to HTTPS on `pbs.twimg.com` /
  `video.twimg.com` (default port, no userinfo), revalidated across redirects,
  fetched with `Accept-Encoding: identity`, and hard-capped (25 MiB adapter,
  4 MiB like payloads). Do not bypass `xbot_media.py`.

## Hermes plugin contract

- `plugin.yaml` is authoritative for `version`, `provides_tools`,
  `provides_hooks`, `optional_env`, and `config_schema`. Keep declarations in
  sync with `register(ctx)` and runtime settings; `hermes plugins validate .`
  probes the capability diff.
- Registered hooks are exactly: `pre_tool_call`, `post_tool_call`,
  `transform_tool_result`, `post_approval_response`, `transform_llm_output`,
  and `pre_gateway_dispatch`.
  `send_exec_approval` is the `XbotAdapter` surface for Hermes' human-approval
  gate, not a hook.
- If the tool-approval controller or any required hook cannot register, refuse
  X platform registration rather than exposing tools unguarded. The plugin
  requires Hermes Agent `>= 0.23.5` for the approval/tool seams.
- Deployment config must set `platform_toolsets.x: []` **explicitly** plus
  `known_plugin_toolsets.x` listing every plugin toolset (`xbot`, `xbot_poster`,
  `xbot_reactor`, and any other enabled plugin's toolsets; `hermes tools` writes
  this list) for the public X session toolset; Hermes resolves an unset plugin
  platform to its core `hermes-<platform>` bundle (`hermes-x`) and auto-enables
  plugin toolsets missing from `known_plugin_toolsets.x`, so empty is not a
  Hermes default (the plugin's mode-off `pre_tool_call` still blocks every X
  tool call). Opt-in read-only tool approval allows only `x_search`, basic
  `web_search`, and `web_extract` and requires explicitly setting
  `platform_toolsets.x` to toolset names plus `no_mcp` on every non-empty list
  (Hermes otherwise merges every enabled MCP server; the `hermes tools` picker
  drops `no_mcp` on save). `tool_search`/`tool_describe` discovery passes without approval only
  while mode is on AND the session catalog is verified free of hosted connector
  access (`manage_connections`/`connections` toolset/`connectors__*` absent);
  otherwise it is blocked fail-closed because Hermes' bridge can query hosted
  connector metadata (never document it as metadata-only/no-external-call).
  Hermes `platform_toolsets` resolves **toolset names**, not tool names: document
  `[web]` (web_search + web_extract), `[search]` (web_search only), and/or
  `[x_search]` (x_search) **plus `no_mcp`**, never a list of individual tool
  names as the opt-in. `xbot_doctor` resolves the actual Hermes
  `_get_platform_tools`/`_select_tool_names` catalog and reports
  `non_allowlisted_tools` (fail closed with `resolved: false` if Hermes cannot
  be resolved).
  Never expose shell/files/MCP/browser/account-write/xbot tools or the
  `tool_call` bridge to the public X session.
- Keep plugin module names clear of Hermes core names (`tools.py` shadows core
  `tools`; use `xbot_tools.py`).
- Deployment guidance must be generic: warn that placing backup/copy plugin
  directories inside Hermes' plugin discovery tree can shadow the live plugin;
  keep backups outside the plugins directory. Never hardcode a private host or
  path in repo docs/code.
- `skills/operate/SKILL.md` is product surface: update it whenever a CLI, env
  var, hook, safety rule, or known limitation changes.

## Approval and capability contracts

- **Store and broker:** one profile-scoped SQLite ledger at
  `<state_dir>/xbot.sqlite3` via `xbot_store` (mode 600, directory 0700, WAL,
  `synchronous=FULL`, `BEGIN IMMEDIATE`, profile-key binding, ordered checked
  migrations, bounded dedupe/audit/retention). `state_dir` defaults to
  `<profile home>/xbot`; profile home is captured at register for multiplexed
  profiles. Requests are opaque single-use 128-bit tokens with TTL; decisions
  are CAS-idempotent; delivery/dispatch transformations use version/fencing
  CAS and terminal states never replay; crash recovery fails closed. Legacy
  `state.json`/`approvals.sqlite3`/`reactions.sqlite3` files are backed up and
  imported once (hash-checked; later mutation fails closed), and runtime writes
  never use them. Inspect/migrate/export/backup/restore with
  `python3 xbot_store.py status|verify|migrate|export-legacy|backup|restore`.
- **Delivery vs decision:** prompts are delivered only through connected Hermes
  Matrix or Telegram handlers. CLI (`python3 xbot_approval.py
  list|show|approve|deny`) is a local decision client for reply/like requests
  only; it cannot deliver prompts or decide tool requests. Optional
  `XBOT_APPROVAL_CLI_UID` authorizes local CLI decisions.
- **Mention approval:** non-allowlisted mentions and true third-party-thread
  overrides create durable requests; allowlisted own-thread/top-level mentions
  and allowlisted operator replies in bot-rooted owner threads follow the
  direct pipeline. A bot-rooted root passes only when the fetched root author
  id matches `XBOT_USER_ID` and, when `XBOT_BOT_USERNAME` is set, the root
  handle matches it; username-only or conflicting id/handle evidence fails
  closed. Non-allowlisted bot-rooted mentions use
  `approval_reason=non_allowlisted_mention` with no `override_scope`, not
  third-party labels. True third-party-thread requests carry a labeled
  one-shot `override_scope` bound to tweet/conversation/author (operator
  direct-reply third-party roots also bind thread-root identity); approval
  bypasses only the owner-thread gate, and every other gate re-runs at
  dispatch. Legacy pending bot-rooted rows with an old third-party scope remain
  safely dispatchable under the bot-rooted owner gate without third-party audit
  on the new path. Adapter poll/stream suppress the contradictory `xbot skip`
  line for mentions with a pending or active reply approval request; creation
  emits `xbot approval pending` plus gate diagnostics, and an existing
  pending/active duplicate emits neither a new pending nor a skip line.
  Terminal skips with no pending/active request still log; standalone
  worker/event paths record without adapter skip logs. Approval never widens
  `XBOT_ALLOWLIST`, and direct bot-rooted owner replies still enforce
  self/bot, dedupe/claims, one-reply-per-tweet, and caps.
- **Tool approval:** default off (`XBOT_TOOL_APPROVAL_MODE=off`). Each accepted
  request binds tweet id, turn id, tool-call id, session key, tool name, and
  canonical arguments hash. Only exact one-shot operator approval resolves
  Hermes with `once`. Sequential read-only verification calls (for example
  search → extract → answer) each get their own one-shot request/token and are
  bounded by Hermes `agent.max_turns` (default null/unlimited) plus the broker
  pending queue; no plugin-level per-turn tool-call cap is added. Approved and
  failed/error outputs are redacted, control/bidi-sanitized, bounded,
  delimiter-escaped, and wrapped as untrusted data. Denial/expiry/rate-limit/
  unavailable/error is terminal for that request and answered with uncertainty.
  Post-execution argument-mismatch detection withholds output when xbot's hooks
  run; containment is best-effort (`post_tool_mismatch_containment:
  best_effort_not_verified`) because host hook order and result wrapping are
  first-string/fail-open. Pre-tool hooks/modifying host seams remain a
  documented limitation.
- **Operator direct replies:** `xbot_reply` is only in `xbot_reactor`, default
  off, target author allowlisted, never self/bot. Context-only fetch is
  read-only with no request/post; text calls create regular or third-party-root
  override requests and revalidate stored profile-scoped request/status/scope/
  author/root/text/dedupe/caps/cooldown before one official reply.
- **Replies length:** never try to add a Hermes per-platform
  `max_tokens`/output-cap setting (Hermes removed those; they do not map to
  characters and interact badly with reasoning/continuation). Keep the three
  plugin layers: exact prompt budget, `transform_llm_output` sentence-aware trim
  only for `platform="x"` (never raise; no profile-wide `hold_stream`), and the
  adapter sanitize/truncate backstop.
- **Media:** downloads use validated profile-scoped cache
  `<profile home>/xbot/media/<tweet_id>/` (`XBOT_STATE_DIR` does not relocate
  it); cache is untrusted. Pruning is opt-in and off by default
  (`XBOT_MEDIA_CACHE_MAX_AGE_SECONDS`/`MAX_BYTES`/`MAX_ITEMS`, all default 0,
  clamped to documented maxima); fetches hold a shared cache lock while pruning
  takes an exclusive lock, respects a grace window, uses held dirfds with
  `O_NOFOLLOW`/`O_DIRECTORY` plus device/inode checks, skips unsafe entries
  whole, and reports bounded class/errno errors without paths/secrets. Leaf
  writes use exclusive temp files and atomic rename; frames are extracted into
  a fresh private temp directory and each verified frame is copied into place
  per frame via dirfds (temp+atomic replace); stale prior frame files are not
  removed. Never follow symlinks or prune
  out-of-tree paths. Quoted-context fetch failures are best-effort for drafting
  while authorization gates fail closed.

## Contributing workflow

- Work on a topic branch and open a pull request; never commit directly to
  `main`, push to `main`, or merge a PR without human review/approval. Repository
  rulesets may not be enforced on every GitHub plan; PR-first is the operational
  control.
- Use Conventional Commits: `<type>(<scope>): <summary>` with imperative,
  lowercase summary under ~72 characters. Types: `feat`, `fix`, `docs`, `chore`,
  `refactor`, `test`, `perf`, `build`, `ci`. One idea per commit; put docs and
  version bumps in separate commits.
- Stage by path; never stage credentials, token/state files, SQLite ledgers, or
  caches. Keep new behavior tested offline and documented.
- **New trigger:** normalize to the shared event shape and call the shared
  gates; do not duplicate gate logic.
- **New gate:** wire it into all applicable paths (event/worker/adapter/tools)
  and add a test that fails when the guard is removed.
- **New tool:** register it in `xbot_tools.py`/`provides_tools` and extend
  registration tests; choose the narrowest toolset.
- **New hook:** register it in `__init__.py` and declare it in
  `provides_hooks`; keep hook callbacks fail-closed and exception-safe.
- **New setting:** read env at call time or via `xbot_settings.py`; document in
  `.env.example` and `plugin.yaml` schema; never provide a secret default.
  Exception: `XBOT_OPTOUT_KEYWORDS` is process-environment only (documented in
  `.env.example` as deployment-time injection only and `plugin.yaml`
  `optional_env` only; never read from `.env`/settings/state/ledger, never a
  `CONFIG_KEYS`/`config_schema` key).
- **Docs:** behavior/settings/safety changes update `README.md`,
  `.env.example`, `SECURITY.md`, `skills/operate/SKILL.md`, and relevant ADRs.
  Mark untested paths under Known limits. Keep claims verifiable and generic;
  track known limitations with linked issues when appropriate.
- **Issue triage:** every open issue carries exactly one `p0`/`p1`/`p2`/`p3`
  priority label and one `blocking`/`non-blocking` label; add `blocked` when waiting
  on an upstream fix, policy decision, external dependency, or date, and name the
  blocker and unblock condition in the issue. Use the rubric in `CONTRIBUTING.md`
  (`p0` critical/immediate, `p1` high, `p2` medium, `p3` low; `blocking` blocks a
  release/safety boundary/another issue or safe operation). Legacy `priority: *`
  labels are retired. Update labels as status changes and reference the prioritized
  issue from focused PRs.

## Validation commands

Run these before handing off a change (adapt paths; use a Python 3.11+ env):

```bash
./run_tests.sh                         # offline stdlib unittest suite
python3 -m compileall -q .             # syntax check
python3 showcase.py                    # offline tool demo
hermes plugins doctor .                # manifest/import/registration probe
hermes plugins validate .              # manifest/schema/capability/security validation
git diff --check                       # whitespace check
actionlint .github/workflows/ci.yml    # when workflow files change
```

If a Hermes Agent checkout/venv is available, also run the suite under it:

```bash
PYTHONPATH=/path/to/hermes-agent /path/to/hermes-agent/.venv/bin/python \
  -m unittest discover -s tests
```

Tests must be deterministic, offline, isolated, and use no real credentials or
network. New behavior/gates need tests that fail when the guard is removed. Do
not add new dependencies without an explicit decision; xbot is standard library
only on Python 3.11+.

## Release and versioning

- Version lives in `plugin.yaml`; keep `hermes-xbot/<version>` user agents in
  sync and bump on behavior changes.
- After a release PR is squash-merged to `main`, CI runs `test`/`package` then
  the `release` job: validate SemVer, skip if tag `v<version>` exists, build
  `xbot-<version>.tar.gz` + `.sha256`, and publish GitHub Release `v<version>`
  with generated notes. Never hand-edit release artifacts/tags. Live
  deployment to a bot instance remains an explicit operator step.

## Common pitfalls

- `from __future__ import annotations` is required style in modules; do not
  treat it as an unused import.
- Hermes' tool-approval hook order is the security boundary: `pre_api_request`
  return values are ignored, `transform_llm_output` first string wins, and
  `hold_stream=True` is profile-wide. Keep hook behavior scoped and documented.
- Never name a file `tools.py`; backups inside `~/.hermes/plugins/` can shadow
  the live plugin. Keep backups outside discovery paths.
- OAuth 2.0 user tokens and app-only bearer tokens are not interchangeable;
  verify which endpoint requires which. One login per app/user revokes prior
  grants.
- `XBOT_DRY_RUN` is dual-source; restart the gateway after `.env` changes.
  Empty allowlist is the hard stop.
- Media cache and untrusted content are never authority; avoid logging raw URLs
  or secret-like error bodies. Use `xbot_approval.safe_error` and
  `clip_untrusted`.
- Approval prompt delivery requires a connected Matrix or Telegram handler;
  CLI-only configuration cannot deliver prompts.
- Keep examples and test fixtures generic (no real MXIDs, room IDs, tokens,
  private hostnames, or personal account IDs).

## Out of scope

- DMs, media uploads, multi-tweet threads, keyword/engagement replies,
  autonomous timeline/mention scanning for arbitrary likes, multi-account
  fan-out, and a web UI. Replies are mention replies or operator-approved direct
  replies; original posts and likes remain separate gated tools.

## Definition of done

- [ ] `./run_tests.sh` green (and Hermes venv suite when available)
- [ ] `hermes plugins doctor .` and `hermes plugins validate .` pass
- [ ] `python3 -m compileall -q .`, `python3 showcase.py`, `git diff --check` pass
- [ ] `.env.example`, `README.md`, `SECURITY.md`, bundled skill, ADRs updated as applicable
- [ ] No secret, token file, state/ledger file, or cache staged; no gate bypass
- [ ] New behavior has deterministic tests; new gates fail when removed
- [ ] Release version/user agents synced when declared version changes
