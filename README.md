<img src="assets/xbot.svg" width="88" alt="xbot">

# xbot

**A self-hosted X mention-reply bot that answers with your own Hermes Agent model. Packaged as a native Hermes Agent plugin; standard-library Python only.**

![Python 3.11+](https://img.shields.io/badge/python-3.11%2B-3776AB?style=flat-square)
![Dependencies](https://img.shields.io/badge/dependencies-none-2EA043?style=flat-square)
![License](https://img.shields.io/badge/license-MIT-2EA043?style=flat-square)
![Hermes plugin](https://img.shields.io/badge/Hermes-native%20plugin-8B5CF6?style=flat-square)
![Writes](https://img.shields.io/badge/writes-dry--run%20by%20default-ED8B00?style=flat-square)

> **Status:** v0.6.5. Official X API only. Dry run, empty allowlists, and opt-in gates are safe defaults.

## What xbot is

xbot is a Hermes **X platform adapter** and **controlled X access layer**. It turns a gated X @mention into one restricted Hermes Agent turn and posts one finished public reply from your bot account using the official X API. The agent keeps its normal Hermes persona, memory, and model, while the X session starts with **no tools**.

## Controlled X access for Hermes

xbot gives Hermes a narrow, fail-closed X capability rather than an autonomous X agent:

- **Bounded public context only.** Parent thread up to `XBOT_PARENT_DEPTH`, the nearest quoted post, and validated image/video-frame media are hydrated as untrusted data; no timeline crawling, scraping, browser automation, or private data.
- **Official X API only.** No unofficial endpoints, DMs, media uploads, thread creation, or multi-account fan-out.
- **Approval-gated read-only research.** Opt-in `x_search`, basic `web_search`, and `web_extract` run one call at a time through exact one-shot operator approval; the public X session defaults to `platform_toolsets.x: []`, and the plugin's mode-off hook blocks all X tool calls.
- **One final public reply.** The turn ends in at most one sanitized reply (or exact `NO_REPLY` abstention); no interim messages, notices, or tool chatter reach X.
- **Fail-closed gates.** Empty allowlist hard stop, dry run on by default, deterministic allowlist/owner-thread/approval/opt-out/moderation/caps/rate-limit gates, and write-terminal unknown outcomes.
- **Reply summon preflight.** Before creating a reply approval or any `POST /2/tweets` reply, xbot checks X's self-serve reply-authorization rule: the target must be authored by the bot, mention the bot in its base/legacy entities (not only `note_tweet`), or quote a verified bot post. Unsummoned targets fail closed (`reply_not_summoned` / `summon_check_failed`) with no approval, no claim/cap, no write, and bounded actionable guidance. When the target tweet cannot be verified, the preflight fails closed: no approval is created and no `POST /2/tweets` is issued. The bot's numeric ID is `XBOT_USER_ID` when set, otherwise the `/users/me` ID resolved/cached by poll/stream identity resolution; if no numeric ID can be resolved the preflight fails closed as `summon_check_failed` (it never falls back to a handle).
- **Bounded approval prompts.** Approval cards and editable digests label untrusted content, clip/redact and escape it inside dynamic fences/code spans (no tables), and keep exact request ID, expiry, bound operator identity, action controls, and terminal no-replay warnings intact.

- **Approval inbox UX.** Inbox commands return explicit accepted/rejected text and refresh the active digest after decisions; the exact configured operator may reply to an active card/digest, reply to a compact new-request notification bound to that request, or send a plain command in the exact configured room/chat bound to the active digest. Matrix raw rich-reply fallback/mention-prefixed command bodies normalize the same way as Hermes before parsing, bot self-events and `m.replace` edits are dropped fail-closed to prevent echo loops, and ordinary chat starting with `xbot` is not acknowledged as a command. Matrix digest edits preserve sanitized `org.matrix.custom.html` in top-level content and `m.new_content` using a local safe converter (dynamic tilde/backtick fences, no adapter mention extraction or image-Markdown rewriting); digest delivery/refresh are serialized; newly pending Matrix digest items send one compact deduped notification per request with retry until delivered, bound for direct replies without replacing the canonical digest; a declared `pre_gateway_dispatch` hook suppresses normal Hermes agent turns only for strict approval commands in the exact configured approval room/chat.

A bounded Grok-like scouting use case — checking public posts or links to ground a mention reply — is supported only through those approval-gated read-only tools, one approved call at a time. xbot does not browse autonomously, scan timelines, or post beyond the single gated turn. See [Known limits](docs/known-limits.md) and [SECURITY.md](SECURITY.md) for residual risks and operator responsibilities.

xbot can also provide separately gated capabilities:

- **Operator approval** for non-allowlisted mentions, third-party-thread overrides, and operator-directed replies, with an inbox/digest presentation (Matrix rich Markdown, portable Telegram subset), rate-limited/coalesced notifications, and reply-bound triage commands.
- **Read-only tool approval** for `x_search`, basic `web_search`, and `web_extract` on X mention turns (opt-in; empty X toolset by default; `XBOT_TOOL_APPROVAL_GUARD_POLICY` defaults to `warn`, with `strict` blocking gated calls before approval while no documented Hermes final-arguments binding guard is verified).
- **Original top-level posts** through `xbot_post_original` (dry-run by default; opt-in policy gate).
- **Rubric-driven likes** through `xbot_like` (opt-in; `propose` routes through Matrix/Telegram approval; `XBOT_LIKE_MODE=auto` remains mechanically available but is not policy-approved under current X Automation Rules — keep `off` or `propose`).
- **Automatic opt-out keywords** (`XBOT_OPTOUT_KEYWORDS`, process-environment only) that permanently suppress matching direct mention authors in a bounded, auditable SQLite ledger across all reply paths.
- **Durable outbound actions and reconciliation** for approved mentions, operator direct replies, likes/undo actions: one profile-scoped `outbound_actions` row per action with fencing, immediate pre-write gate revalidation, and bounded read-only official X reconciliation for `unknown` outcomes.
- **Optional moderation / SafetyGuard gate** (`XBOT_MODERATION_MODE`, default `off`, process-environment only): local normalized literal blocklist plus bounded hash-only outbound duplicate history, or explicit opt-in remote flagging over HTTPS (third-party data disclosure; skipped in dry-run previews; fail-closed).

### What it does

- Listens for mentions through polling, an outbound Activity stream, or an optional webhook receiver.
- Applies deterministic gates before work: allowlist, owner-thread/quote, self/bot checks, optional moderation, opt-out keyword/author/tweet/conversation suppression, dedupe/claims, caps, dry-run, media validation, and approval where configured.
- Runs the deterministic reply summon preflight on every reply approval creation and every reply write boundary; `note_tweet`-only mentions remain valid for detection/drafting context but never authorize a write.
- Hydrates the parent thread (up to `XBOT_PARENT_DEPTH`), quoted post, and validated image/video-frame media as **untrusted context**.
- Runs one Hermes Agent turn and posts **one final, sanitized reply** (≤280 weighted X characters, optional automated signature, exact `NO_REPLY` abstention, no interim messages or notices on X).
- Records durable profile-scoped SQLite state (`xbot.sqlite3`: claims, counters, approvals, reactions, originals/provenance) plus opt-out suppressions (`optout.sqlite3`); legacy JSON/ledger files are imported once and frozen.

### What it does not do

- No scraping, browser automation, reverse-engineered endpoints, or unofficial X hosts.
- No DMs, media uploads, thread creation, keyword/engagement reply farming, multi-account fan-out, or web UI.
- No implicit X policy approval: likes, autonomous replies, and original posts remain your separate policy decision.
- No built-in approval transport: approval prompts are delivered through Hermes' connected Matrix or Telegram handlers; the CLI cannot deliver prompts.
- No timeline scanner for likes: `xbot_like` evaluates explicit tweet IDs (and incoming mention IDs only when `XBOT_LIKE_ON_MENTION=1`; `propose` mode requires approval, while `auto` mode uses deterministic policy gates and dual-source `XBOT_ALLOW_LIKES=1` and posts an informational notice to the configured approval target).
- Not Grok: replies come from your bot account with your model, billed to your X app.

> **Legacy OAuth 1.0a:** existing-apps-only; OAuth 1.0a is disabled for newly created apps (cutoff already in effect), retires on 2027-03-31, and its variables are retained until a future focused cleanup tracked in [#17](https://github.com/bebopsam/xbot/issues/17). `XBOT_CONSUMER_SECRET` is not dormant after OAuth 2.0 migration: it remains the legacy webhook-header signing secret and is still read by `xbot_doctor`/`xbot_webhook_crc` until legacy support retires. See [Configuration](docs/configuration.md#core-auth-and-model).

```bash
cp -r xbot ~/.hermes/plugins/xbot
hermes plugins doctor ~/.hermes/plugins/xbot
hermes plugins validate ~/.hermes/plugins/xbot
hermes plugins enable xbot
```

1. Add `XBOT_CLIENT_ID`, `XBOT_CLIENT_SECRET`, `XBOT_ALLOWLIST`, and your model settings to `~/.hermes/.env` (see `.env.example`). For Activity stream/webhooks also set `XBOT_APP_BEARER_TOKEN`, and for webhook deliveries set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret.
2. Keep the public X toolset empty and run plugins in-process (`plugins.isolation: in_process`, `platform_toolsets.x: []`).
3. Log in as the bot account once from the installed plugin directory with `~/.hermes/.env` loaded:

  ```bash
   cd ~/.hermes/plugins/xbot
   set -a; source ~/.hermes/.env; set +a
   python3 xbot_auth.py login
   ```

   Refresh is crash-safe: a claimed refresh persists the pending rotated token before commit, so a crash between the token exchange and commit recovers on the next start without a second exchange while an empty claim is released. `xbot_doctor` surfaces the state as `idle`/`refreshing`/`ready`/`error` plus the monotonic revision (never token values). A changed lineage (`XBOT_CLIENT_ID`, `XBOT_USER_ID`, or `XBOT_OAUTH_SEED`) quarantines the old token file and fails closed; manual re-login is required only when that lineage changes.

4. Preview one cycle in dry run from the same directory with the same environment (`xbot_watch_once` from Hermes does the same):

   ```bash
   python3 xbot_worker.py --once
   ```

5. Review previews and costs before setting `XBOT_DRY_RUN=0` and restarting the Hermes gateway.

To check the installed plugin version without credentials or network access:

```bash
python3 xbot_activity.py --version
```

Sample output (the version is read from `plugin.yaml`):

```text
xbot 0.6.5
```

See [Installation](docs/installation.md) for detailed setup and [Deployment guide](docs/deployment.md) for the full self-hoster ladder.

> [!IMPORTANT]
> Credentials are read from the environment at call time. Never commit them or put them in `config.yaml`, `xbot.sqlite3`, `optout.sqlite3`, or a release artifact.

## Features

| Feature | What it does | Details |
|---|---|---|
| Mention replies | Poll, in-adapter Activity stream, or webhook triggers; thread/quoted/media context; deterministic weighted 280-character reply budgeting, optional signature, exact `NO_REPLY` abstention | [Features](docs/features.md) |
| Operator approvals | Matrix/Telegram prompts for non-allowlisted mentions and third-party-thread overrides, with bounded prompt-delivery retry/requeue | [Approvals](docs/approvals.md#mention-approvals-and-third-party-overrides-opt-in) |
| Confirmed reply notices | Optional Matrix-first/Telegram-fallback receipt after a confirmed mention reply; check delivery with `xbot_doctor({"reply_id":"…"})` | [Features](docs/features.md#confirmed-reply-outcome-notices-opt-in) |
| Read-only tool approvals | Opt-in one-shot approval for `x_search`, basic `web_search`, and `web_extract` on X mention turns | [Approvals](docs/approvals.md#read-only-tool-approvals-opt-in) |
| Operator-directed replies | `xbot_reply` fetches context and requests one approved reply; bot-rooted threads require exact bot ID | [Approvals](docs/approvals.md#operator-directed-replies-opt-in) |
| Opt-out keywords | Process-env literal direct-mention keywords permanently suppress opted-out authors in `optout.sqlite3` | [Configuration](docs/configuration.md#opt-out-keywords-and-suppression-ledger) |
| Durable ingress queue | Bounded profile-scoped SQLite queue with claim leases/fencing, canonical dedupe, retry/dead-letter, metrics, and admission seam | [ADR-0003](docs/ADR-0003-storage-queue-and-go-boundary.md) |
| Durable outbound actions | Fenced `outbound_actions` ledger with one-write terminal states, pre-write gate revalidation, and bounded read-only reconciliation for unknown X outcomes | [ADR-0003](docs/ADR-0003-storage-queue-and-go-boundary.md) |
| Shared X rate limits | Profile-scoped X API token buckets, fenced single outbound writer lease, conservative 429/Retry-After handling, and bounded audit | [Configuration](docs/configuration.md#shared-x-rate-limits-and-writer-lease) |
| Media cache pruning | Opt-in bounded cleanup of profile-scoped media cache via env limits or CLI | [Configuration](docs/configuration.md#media-cache-pruning-default-off) |
| Original posts | Gated `xbot_post_original` for top-level posts, with optional validated public-safe provenance carried into replies | [Features](docs/features.md#original-posts-and-provenance-gated) |
| Trusted author context | Gateway-verified author block from `XBOT_OWNER_USER_IDS`/`XBOT_OWNER_HANDLES`; owner metadata never bypasses gates | [Features](docs/features.md#trusted-author-identity-and-designated-owner-context) |
| Reactions and likes | `xbot_like` rubric/policy; `propose` routes through approval; autonomous `auto` is not policy-approved under current X Automation Rules | [Features](docs/features.md#reactions-and-likes-opt-in-separate-x-policy-approval) |

### Trigger modes

| Mode | Use |
|---|---|
| Poll (`XBOT_TRIGGER_MODE=poll`, default) | Gateway adapter polls mentions periodically |
| Activity stream (`XBOT_TRIGGER_MODE=stream`) | Real-time outbound stream with periodic poll reconciliation (recent-search fallback when mention lookup is empty/stale) |
| Auto mode (`XBOT_TRIGGER_MODE=auto`) | Opt-in: with `XBOT_DRY_RUN=0`, a writable profile store, valid auth, OAuth 2.0 user token + app bearer, and numeric `XBOT_USER_ID`, acquires the `stream_leader:<account_id>` store lease and reconciles only missing mention/reply subscriptions across bounded validated pagination then uses stream; any setup/auth/store/leader failure falls back to poll with a redacted reason; stream/subscription 401/403 arms a 300s auth cooldown |
| Webhook | Standalone HTTPS receiver for Activity API deliveries; set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret (OAuth 2.0-header deliveries), while legacy-header deliveries use `XBOT_CONSUMER_SECRET` directly, with no cross-header fallback |
| Manual preview | `python3 xbot_worker.py --once` or `xbot_watch_once` |

See [Installation](docs/installation.md#run-it) for commands.

## Tools

| Tool | What it does | Writes |
|---|---|---|
| `xbot_doctor` | Static config and safety state, approval/reaction readiness, `tool_approval.guard_policy`/`args_binding_guard`/readiness plus a warn-mode warning when no documented Hermes args-binding guard is verified, safe opt-out summary, OAuth token state enum (`idle`/`refreshing`/`ready`/`error`) and monotonic revision (never token material), and an additive live in-process adapter `runtime` snapshot (mode/stream state/backoff/fallback reason/cooldown; `attached=false` in a separate CLI process); no network calls |
| `xbot_whoami` | Verify credentials with `GET /2/users/me` | No |
| `xbot_mentions` | Read recent mentions (billed per post) | No |
| `xbot_watch_once` | One poll-and-reply cycle (previews in dry run) | Gated |
| `xbot_post_original` | Publish one original top-level post with optional public-safe provenance (`xbot_poster` toolset) | Gated by dry run, `XBOT_ALLOW_ORIGINALS`, interval, daily cap, content, duplicate and provenance validation checks |
| `xbot_process_event` | Show the decision for a raw event | No |
| `xbot_webhook_crc` | Compute a CRC response for webhook testing | No |
| `xbot_like` | Evaluate or undo one explicit tweet ID against the reaction rubric (`xbot_reactor` toolset) | Gated; propose routes through approval; auto is mechanically available but not policy-approved under current X Automation Rules |
| `xbot_reply` | Fetch context and request one operator-approved reply (`xbot_reactor` toolset) | Gated; default off; exact one-shot approval; never in public X mention session |

Live replies go through the X platform adapter, whose default session has `platform_toolsets.x: []`. `xbot_post_original` lives in its own `xbot_poster` toolset for restricted Hermes cron turns; `xbot_like` and `xbot_reply` live only in `xbot_reactor`.

## Safety defaults

- **Dry run on**: `XBOT_DRY_RUN=1` until changed; `XBOT_ALLOW_URLS=0`.
- **Allowlist only**: an empty `XBOT_ALLOWLIST` means nobody is answered.
- **Atomic dedupe and caps**: one reply per mention; approvals, tools, and likes fail closed.
- **Tool argument integrity (INV-19)**: an approved X mention tool call must execute the exact canonical arguments the operator approved. Hermes currently exposes no documented final-arguments binding guard (`detect_args_binding_guard()` reports `unavailable`); the default `warn` policy preserves post-tool mismatch detection/withholding (`best_effort_not_verified`) and warns in `xbot_doctor`, while `strict` blocks gated calls in `pre_tool_call` before approval token creation (`args_integrity_guard_unverified`). Keep the read-only allowlist, use a dedicated X profile, and avoid argument-modifying `pre_tool_call` hooks/middleware; upstream PRs #121005/#151697/#32719 remain open. See [Known limits](docs/known-limits.md).
- **No public chatter**: approval prompts, progress, and notices never post to X.
- **Profile-scoped state**: the shared `xbot.sqlite3` ledger and `optout.sqlite3` live under the active Hermes profile (legacy `state.json`/`approvals.sqlite3`/`reactions.sqlite3` are backed up and imported once, never written at runtime).
- **Identity-bound poll cursor**: poll pagination follows `meta.next_token` within `XBOT_POLL_MAX_PAGES`/`XBOT_POLL_PAGE_SIZE`, advances the cursor only after all fetched pages are durably enqueued, and binds cursor plus queue to `XBOT_USER_ID` (identity change purges pending rows and resets the cursor or refuses startup; truncated/errored polls report a bounded reason and keep the prior cursor).
- **Opt-out is fail closed**: malformed `XBOT_OPTOUT_KEYWORDS` or a corrupt/unreadable ledger blocks replies rather than allowing them.
- **Shared X rate limits**: profile-scoped buckets and a single fenced writer lease fail closed; 429 pauses are bounded, `usage_capped`/402 are terminal, and only `GET /2/activity/stream` is exempt.
- **Unknown outcomes are write-terminal**: approved writes and undo actions use fenced `outbound_actions` rows; missing `like.read`/`like.write` scope, partial pagination, errors, withheld data, or ambiguity leave an action `unknown` with no retry and no public notice; reconciliation is bounded read-only official X GET evidence.
- **Structured X API error records**: reply send paths (`adapter.py::send` direct and outbound-ledger, `xbot_worker.py::run_once`, `xbot_events`, `xbot_original`, `xbot_dispatch`, operator direct replies) record a bounded, redacted error string built from the `XApiError` instead of only `HTTP 403 on POST /tweets`. Each operator-visible record captures the HTTP `status`, method/endpoint (or action), `reason_code` (`[reason=x_api_403]` by default; the fixed `x_api_403_reply_not_summoned` code only when X returns the documented `reply-not-summoned` problem type), `x-request-id` when present (`[x-request-id=...]`), and safe error body fields: allowlisted parsed JSON `type`/`title`/`detail` (or first `errors[]` entry) bounded per field, else a bounded `safe_error` body fallback (non-JSON or >8 KiB bodies are never parsed). Raw headers, Authorization/cookies, tokens/secrets, and unbounded bodies are never logged or stored; configured credential values from the process environment, the OAuth 2.0 token file (`XBOT_TOKEN_FILE` / `~/.hermes/xbot/oauth2.json`), and the active profile `.env` are also redacted longest-first before any pattern redaction. Claim/approval terminal states, one-write no-replay semantics, retries, and gates are unchanged.

Full details: [Safety model](docs/safety.md), [SECURITY.md](SECURITY.md), and [Known limits](docs/known-limits.md).

#### Webhook ingress (optional, opt-in approval required)

Enabling public webhook ingress requires explicit operator/policy approval before exposing any listener. Keep the receiver bound to loopback (`XBOT_WEBHOOK_HOST` default `127.0.0.1`, `XBOT_WEBHOOK_PORT` default `8443`) and terminate TLS only in an approved external load balancer/tunnel; xbot does not provision TLS, load balancers, tunnels, or register webhooks automatically. Run the receiver with a dedicated minimal mode-600 env file containing only webhook signing secret(s), never the full bot environment; `systemd/xbot-webhook.service` uses `EnvironmentFile=%h/.hermes/xbot-webhook.env`. The signing secret resolves at request time as `XBOT_WEBHOOK_SECRET`, else `XBOT_CLIENT_SECRET` (OAuth 2.0), with `XBOT_CONSUMER_SECRET` only as the legacy OAuth 1.0 fallback when the OAuth 2.0 signature header is absent; bearer and user tokens are never HMAC secrets. Startup fails closed in `serve()` when no signing secret is configured.

Verified X contract and receiver limits: public HTTPS URL without an explicit port (the URL must not include a port), answer within 10 seconds; GET CRC query must contain exactly one `crc_token` (48 URL-safe chars) and one bounded `nonce`, and X's signature over `crc_token=<token>&nonce=<nonce>` is verified before signing the response token (never a signing oracle); POST deliveries verify HMAC-SHA256 over the exact raw body bytes with constant-time comparison. OAuth 2.0 header presence wins and never downgrades: an empty/invalid/duplicate OAuth 2.0 header is rejected even if the legacy header is valid; the legacy header is considered only when the OAuth 2.0 header is absent. Limits reject before body processing: 1 MiB body, 8 KiB request line, 16 KiB headers, 64 headers, 3 s socket timeout, 5 s overall request deadline, 2 s queue timeout, 32 concurrent requests. JSON parsing rejects duplicate keys, NaN/infinity, deep nesting, and envelope bounds; raw payloads, tweet text, signatures, tokens, and secrets never appear in logs, audit details, or responses.

**Rollback runbook (optional webhook):** stop the webhook replicas and remove the load-balancer/tunnel route, delete the X webhook with `python3 xbot_activity.py webhook-delete <webhook_id>` (verify with `webhook-list`), then re-subscribe the Activity stream or resume poll mode and verify the stream/poll baseline (single stream leader lease/connection or poll cursor progress) before re-enabling anything. No automatic registration or live config change occurs from this repository.

**Non-goals:** TLS/LB/tunnel provisioning, automatic webhook registration, Redis/PostgreSQL or NFS SQLite implementations, stream load balancing/fan-out, new processing gates/approvals in the receiver, metrics/admin servers, replay UI, and live secret/config mutation.

## Run the tests

```bash
./run_tests.sh
```

The test suite is offline, standard-library-only (Python 3.11+), and needs no credentials or network access.

## Documentation

| Doc | Contents |
|---|---|
| [Installation](docs/installation.md) | At a glance, install, OAuth 2.0 login, poll/stream/webhook setup |
| [Deployment](docs/deployment.md) | Self-hoster rollout ladder, operator identity, egress, smoke tests, rollback/upgrade |
| [Configuration](docs/configuration.md) | Complete environment/settings reference and state/files |
| [Features](docs/features.md) | Architecture, reply length, tools/triggers, original posts, reactions/likes |
| [Approvals](docs/approvals.md) | Mention approvals, read-only tool approvals, operator-directed replies |
| [Operations](docs/operations.md) | Cost, repository layout, releases |
| [Safety](docs/safety.md) | Safety invariants and trust boundaries |
| [Known limits](docs/known-limits.md) | Full limitations and operational caveats |
| [ADR-0001](docs/ADR-0001-approvals-and-reactions.md) | Approval broker, overrides, reactions/likes, direct replies |
| [ADR-0002](docs/ADR-0002-read-only-tool-approval.md) | Opt-in read-only tool approval contract, containment, limits |
| [ADR-0003](docs/ADR-0003-storage-queue-and-go-boundary.md) | Profile-scoped storage ledger (implemented), durable ingress, rate limits, webhook contract, Go extraction boundary (planned) |
| [ADR-0004](docs/ADR-0004-opt-out-keywords.md) | Opt-out keyword detection, suppression ledger, bounds, fail-closed gates and operator CLI |
| [ADR-0005](docs/ADR-0005-reply-hygiene.md) | Weighted length, signature trust boundary, exact abstain sentinel, exact operator-reply approval binding |
| [SECURITY.md](SECURITY.md) | Threat model and operator hardening |
| [CONTRIBUTING.md](CONTRIBUTING.md) | Local setup, review bar, releases |
| [AGENTS.md](AGENTS.md) | Repository rules for agents and contributors |
| [xbot:operate skill](skills/operate/SKILL.md) | Hermes skill for setup, verification, troubleshooting |
| [.env.example](.env.example) | Environment variable map |

### Provider prerequisites and egress (`x_search`, `web_search`, and `web_extract`)

For opt-in read-only tools, Hermes owns provider credentials/configuration and execution (xAI for `x_search`; configured `web.search_backend`/`web.extract_backend` or shared `web.backend` for basic `web_search`/`web_extract`), and your deployment owns egress. xbot stores no provider credentials and `xbot_doctor` does not verify reachability. See the full [Provider prerequisites and egress](docs/deployment.md#provider-prerequisites-and-egress-x_search-web_search-and-web_extract) checklist for non-secret verification, egress hosts, and approval/failure behavior.

## Approval command troubleshooting

Inbox commands (`xbot list`, `xbot show <id>`, `xbot approve <id>`, `xbot deny <id>`, `xbot help`) are enabled by default (`XBOT_APPROVAL_COMMANDS=on`) and only the exact configured operator in the configured approval room/chat can use them. Every command replies with an explicit accepted or rejected message; a rejection says `xbot approval command rejected ...` and `No decision was made.`

**Why a command can be rejected or ignored**

- **Wrong account, room, or chat.** The command must come from the exact operator identity configured for the prompt target (`XBOT_APPROVAL_MATRIX_USER_ID` in `XBOT_APPROVAL_MATRIX_ROOM_ID`, or `XBOT_APPROVAL_TELEGRAM_USER_ID` in `XBOT_APPROVAL_TELEGRAM_CHAT_ID`). A different account gets `operator identity mismatch`; a command in another room/chat is not handled as an approval command at all. Bot self-sender events and `m.replace` edits are ignored by design.
- **Reply-to-message binding requirements.** Send the command as a reply to the currently active delivered card/digest, or as a reply to a compact new-request notification bound to that exact request. A plain command with no reply target is accepted only when the chat has a currently active delivered digest, and then resolves to that digest. An unbound command with no active digest is rejected with `reply-to delivered message binding required`; a reply to an older/superseded or unrelated message is rejected with `message binding rejected: stale_superseded` or `binding_not_found`. Reply to the latest active digest/card/notification. Compact new-request notifications are Matrix-only; if one never arrived for a still-`pending` request bound to the active digest, the gateway retries it on later delivery passes, and `python3 xbot_approval.py show <id>` (local CLI, not the in-room `xbot show`) lists delivery status and attempts.
- **Wrong or missing request ID.** `xbot show|approve|deny` need exactly one request ID bound to that delivered message or active digest: `exactly one request id is required`, `request id is not bound to this delivered message`, or `bulk or ambiguous request id rejected` (no bulk/approve-all). Copy the exact ID from the prompt.
- **Not delivered yet, or approval mode off.** A reply of `Request <id> is not yet delivered (status: <status>); no decision was made.` means the request was not delivered to the chat yet; wait for delivery. `Approval mode is off; request <id> was not changed.` means `XBOT_APPROVAL_MODE` is not `on`, so nothing changes until it is enabled again. Digest reactions never decide a request; use card/notification reactions, per-request digest Telegram buttons, or reply-bound commands instead.
- **Disabled commands.** If replies say `operator commands are disabled`, `XBOT_APPROVAL_COMMANDS` (or the `approval_commands` profile setting) is off. Restart the gateway after changing `.env` or profile settings.

**Expired or already decided requests**

A request can only be decided once while pending. A terminal command fails closed without mutation and its reply states the reason: `Request <id> expired; no decision was made.`, `Request <id> is already approved; no change. No replay will occur.` (or `denied`), `Request <id> is already terminal (<status>); no decision was made.`, or `Request <id> was not found; no decision was made.` Check the current state locally with the read-only CLI: `python3 xbot_approval.py list --status expired` (also `pending`, `approved`, `denied`, `delivery_failed`) or `python3 xbot_approval.py show <id>`, which prints the status, error, delivery attempts/deliveries, and outbound actions. Fresh work needs a fresh request; a terminal or expired decision is never replayed. Tool approval requests cannot be decided from the CLI (`approve`/`deny` exits with an error) and resolve only through Hermes' gateway approval gate (`once`).

**Ignored instead of rejected**

Ordinary chat that happens to start with `xbot` (non-command text, unknown verbs) is not an approval command and is left to the normal agent path; only strict `xbot list|show|approve|deny|help ...` commands, or reply-bound malformed attempts (a bare reply-bound `xbot`, or `xbot approve...`/`xbot deny...`), are treated as commands. A command sent outside the configured approval room/chat likewise falls through to normal dispatch.

## License

MIT — see [LICENSE](LICENSE). Built by bebopsam.
