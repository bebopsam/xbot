# Operations and reference

## Cost

| Call | USD |
|---|---:|
| Read a post | $0.005 |
| Read a user | $0.010 |
| Create a post | $0.015 |
| Create a post containing a URL | $0.200 |

Twenty replies a day, each with one mention read and one post, is roughly **$12/month** at current rates. Mentions are billed even in dry run; each delivered Post event is billed as a post; `xbot_watch_once` returns `est_cost_usd`. Confirm current rates in console.x.com.

## Layout

```text
xbot/
├── __init__.py        register(ctx), platform runtime, hooks, and tools
├── adapter.py         Hermes XbotAdapter platform handler (poll/stream/send/approvals)
├── xbot_tools.py      Hermes client tool schemas and handlers
├── plugin.yaml        manifest (env/config schema/tools)
├── xbot_xapi.py       X API client (OAuth 2.0 preferred, OAuth 1.0a legacy, likes)
├── xbot_oauth2.py     OAuth 2.0 token store, refresh, bearer requests
├── xbot_auth.py       one-time PKCE login for the bot account
├── xbot_worker.py     poll-and-reply cycle
├── xbot_original.py   gated original-post publishing
├── xbot_events.py     normalize + gate logic shared by triggers
├── xbot_allowlist.py  numeric-ID-authoritative allowlist resolution and 24h cache
├── xbot_summon.py     deterministic self-serve X reply summon preflight
├── xbot_stream.py     Activity API stream consumer
├── xbot_webhook.py    CRC + signature webhook receiver
├── xbot_activity.py   subscription and webhook registration helper
├── xbot_store.py      canonical profile-scoped SQLite ledger, migrations, legacy import/export/backup/restore
├── xbot_ingress.py    durable ingress queue, leases/fencing, retry/dead-letter, admission/metrics CLI
├── xbot_rate_limit.py shared X rate buckets/reservations/audit and fenced writer lease
├── xbot_admission.py  consumer-side admission seam before hydration/media/model/approval
├── xbot_outbound.py   durable outbound action/outbox state machine and reconciler
├── xbot_moderation.py optional fail-closed local/remote moderation gate
├── xbot_dispatch.py   protected final-reply delivery pipeline (standalone consumer + shared notice prefixes)
├── xbot_state.py      legacy state path helpers (migration/export only)
├── xbot_runtime.py    bounded in-process adapter runtime snapshot for xbot_doctor
├── xbot_settings.py   env + Hermes profile settings for opt-in capabilities
├── xbot_approval.py   SQLite approval broker + CLI (list/show/approve/deny/requeue)
├── xbot_approval_gateway.py  Telegram/Matrix delivery, handlers, dispatch loop
├── xbot_tool_approval.py  opt-in per-tool-call approval hooks and untrusted output containment
├── xbot_optout.py     opt-out keyword parsing/matching, SQLite suppression ledger + operator CLI
├── xbot_quoted.py     shared quoted-post resolution, failure taxonomy, bounded retry, diagnostics
├── xbot_identity.py   trusted gateway-verified X author classification/rendering and owner identity
├── xbot_provenance.py public-safe original-post provenance validation/sanitization/lookup/rendering
├── xbot_media.py      safe X CDN URL validation, bounded redirect-aware media fetch and cache pruning
├── xbot_operator_reply.py  opt-in operator-directed reply context fetch and approved dispatch
├── xbot_reactions.py  reaction rubric parser, policy, SQLite ledger, xbot_like logic
├── xbot_reply_notice.py  opt-in confirmed mention-reply operator notices and doctor lookup
├── xbot_reply_length.py  exact X reply-length rule, transform_llm_output hook, sentence-aware trim
├── reaction_rubric.yaml      bundled versioned reaction rubric
├── docs/              guides and ADR/design docs
├── assets/            logo and app icons
├── skills/operate/    bundled Hermes skill (setup, verification, troubleshooting)
├── systemd/           units for stream and webhook
├── tests/             offline unit tests
├── showcase.py        offline demo of every tool
├── CONTRIBUTING.md    dev setup and review bar
└── SECURITY.md        threat model and reporting
```

## Durable ingress queue

Queue rows live in `ingress_events` inside `<state_dir>/xbot.sqlite3` and are populated by poll, adapter stream, standalone `xbot_stream.py`, and the webhook helper. Pending/leased rows are never pruned; terminal rows retain bounded history. Inspect `python3 xbot_ingress.py metrics` for pending/leased/dispatching/dead_letter depth, lag, duplicates, rejects, retries, and stale leases; prune expired terminal rows with `python3 xbot_ingress.py prune`. Post-dispatch expiry/crash becomes terminal `dispatch_outcome_unknown` and is never replayed; pre-dispatch failures retry with backoff or skip deterministically. Verify store integrity with `python3 xbot_store.py verify`.

## Outbound actions and unknown reconciliation

Approved writes and operator like/undo actions live in `outbound_actions` in `<state_dir>/xbot.sqlite3` (migration 5). Inspect with `python3 xbot_outbound.py list [--state unknown]` and `python3 xbot_outbound.py show <action_id>`; `xbot_approval.py show <request_id>` also surfaces the bound action state and a no-replay notice for `unknown`. Terminal states (`posted`, `failed`, `gate_rejected`) never replay. The gateway runs a bounded read-only reconciliation worker at startup and periodically for `unknown` actions, using official X GET reads only with complete pagination/scope checks; missing scope, partial pagination, withheld data, errors, or ambiguity leave the action `unknown`. Manual CLI or operator commands cannot force a write or resolve `unknown` without read proof; future recovery remains tracked in #45. Verify store integrity with `python3 xbot_store.py verify`; `xbot_doctor` reports bounded `outbound.unknown_requests` without creating state or SQLite sidecars.

## Rate limits and writer lease

`xbot_rate_limit.py` stores profile-scoped `x_rate_buckets`, `x_rate_reservations`, and bounded `x_rate_audit` rows in `<state_dir>/xbot.sqlite3` (migration 4). Writes require one fenced `x_writer:<account>:<post|like>` lease; only long-lived `GET /2/activity/stream` is exempt, while subscription/webhook management endpoints use documented app buckets. `xbot_doctor` reports the configured safety margin, writer TTL, and retry settings; inspect `x_rate_*` tables to diagnose `rate_limited`, `quota_paused`, `usage_capped`, `writer_lease_busy`, `writer_lease_lost`, `store_unavailable`, or `unclassified_endpoint` failures. A 429 pause is bounded by `XBOT_X_RATE_LIMIT_MAX_BACKOFF_SECONDS`; `usage_capped`/402 requires operator action.

## Releases

Version lives in `plugin.yaml`. After a release PR is squash-merged to `main`, CI runs the `release` job only after `test` and `package` pass: it validates the SemVer version, skips when tag `v<version>` already exists, builds `xbot-<version>.tar.gz` with a SHA-256 checksum, and creates the GitHub Release/tag `v<version>` with generated notes. A main commit without a version bump is a no-op. Deployment to a live instance remains a separate manual operator step; see the [Deployment guide](deployment.md).
