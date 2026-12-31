# Features and behavior

## Architecture mental model

Hermes loads xbot as a `kind: platform` plugin, registers the `xbot` platform adapter and tools, and starts the configured trigger (poll or in-adapter Activity stream). Incoming mentions pass through one shared gate chain (`xbot_events`/adapter): numeric-ID allowlist, self/bot, dedupe/claims, caps, owner-thread/quote, media validation, optional approval, and one-shot reply claims. Passing mentions become one Hermes turn with the tweet, ancestor chain, quoted post, and downloaded media as **untrusted data**. The adapter suppresses interim/notice sends and posts exactly one final sanitized reply.

## Allowlist identity and generation fence

Reply admission is authorized only on the immutable numeric `author_id` returned by the X API (`data.author_id`). `XBOT_ALLOWLIST` accepts numeric IDs directly and `@handle`/`handle` convenience entries: handles are resolved at config load through the official `GET /2/users/by/username/:username` endpoint (`$0.01` per lookup) and persisted 24h in the profile store (`allowlist_resolutions`) with the resolved numeric ID, `addedBy`, source, and resolution timestamp. Immediate restarts reuse the cached resolution without another lookup, the cache refreshes at most once per handle/day, and a bounded retry window suppresses repeated failed lookups. A refreshed lookup returning a different numeric ID fails closed as `identity_conflict`, preserves the old binding, and requires explicit operator `clear_allowlist_resolution` before rebinding. Malformed, unresolved, withheld, 401/403, 404, 429, or timed-out handle entries fail closed (`xbot_doctor` reports them loudly; warnings are emitted at load), and admission never falls back to handle-string, case-variant, zero-width, or confusable comparison.

Handles remain display/drift metadata only: audit rows and author blocks record the numeric ID and the observed handle for display, while a renamed handle cannot grant admission to a different ID or remove admission from an already allowlisted ID. An event with a valid allowlisted `author_id` but no resolvable `includes.users` username is admitted on the ID; an event with neither a valid ID nor username is refused. Dedupe, per-user caps, reply claims, approval scope, and dispatch all key on the numeric ID. The gateway-facing `SessionSource.user_id` is the numeric `author_id` (with the observed handle in `user_name`), so direct dispatch matches Hermes's `XBOT_ALLOWLIST` platform allowlist.

The shared store publishes one atomic allowlist snapshot with a monotonic `generation` that increments whenever the authoritative ID set changes or an operator revokes an ID (`xbot_store.revoke_allowlist_ids`/`revoke_allowlist_id`/`bump_allowlist_generation`). Admission captures the generation and the pre-dispatch/pre-send recheck refuses a stale generation as a terminal `gate_rejected` action (no duplicate POST/claim). Concurrent readers see either the complete old snapshot or the complete new snapshot, never a blank intermediate allowlist. Revocations persist as tombstones until explicitly cleared (`xbot_store.clear_allowlist_revocations`) so a later `load_config()` cannot silently republish a revoked ID/handle; successful handle resolutions refresh after 24h and invalidate automatically when an observed owner handle drifts. `allowed_users_env="XBOT_ALLOWLIST"` gates the Hermes platform on the same numeric ID emitted as `SessionSource.user_id`; approved non-allowlisted mentions use the broker-verified `role_authorized` path.

Approval-gated paths share the durable profile-scoped SQLite ledger (`xbot.sqlite3` via `xbot_store`), exact Matrix/Telegram operator identity, delivered-prompt binding, CAS decisions, bounded pending/audit windows, bounded-retry/requeue pre-decision prompt delivery, and terminal dispatch/failure semantics. `xbot_reply`, `xbot_like`, `xbot_post_original`, and `xbot_watch_once` are separate tools/toolsets; the public X mention session still defaults to `platform_toolsets.x: []`.

The profile-scoped ledger (`xbot_store.py` / `xbot.sqlite3`), durable ingress queue (`xbot_ingress.py`), admission seam (`xbot_admission.py`), single stream consumer, shared X rate limits/writer lease (`xbot_rate_limit.py`), and durable outbound action/outbox with bounded read-only unknown-outcome reconciliation (`xbot_outbound.py`) are implemented (#30/#29/#32/#31). Approved mentions, operator direct replies, and operator like/undo actions have one fenced `outbound_actions` row with canonical scope/args hashes, immediate pre-write gate revalidation, terminal one-write states, and read-only reconciliation; `unknown` is write-terminal, never automatically retried, and never produces a public notice. Poll, adapter stream, standalone stream, and the webhook helper enqueue bounded events with canonical event-UUID/tweet/action dedupe before acknowledging; one queue worker claims with a fencing lease kept renewed through dispatch and finalization, runs admission before hydration/media/model/approval, and marks dispatch started before any public-X turn. Expired pre-dispatch leases are reclaimable; post-dispatch expiry/crash is terminal `dispatch_outcome_unknown` and is never replayed. Every non-exempt X API call reserves and observes profile-scoped read/write token buckets and writes acquire a single fenced `x_writer:<account>:<post|like>` lease; 429 headers/body/Retry-After pauses are conservative and bounded, only long-lived `GET /2/activity/stream` is exempt, and pre-send rate-limit/lease failures release claims for retry while after-send outcomes stay terminal unknown. The Go extraction boundary remains pending in [`ADR-0003-storage-queue-and-go-boundary.md`](ADR-0003-storage-queue-and-go-boundary.md).

```mermaid
flowchart LR
  subgraph M["Mention -> reply"]
    m1["Inbound mention"] --> m2["Gates: numeric-ID allowlist, owner-thread/quote, dedupe, caps"]
    m2 -->|allowlisted own-thread/quote/bot-rooted owner| m3["Hermes turn"]
    m2 -->|non-allowlisted or true third-party| m4["Matrix/Telegram approval"]
    m4 -->|approve once| m3
    m4 -->|deny, expiry or failure| m5["No public action"]
    m3 --> m6["Sanitize, 280-char budget"] --> m7["One final reply"]
  end

  subgraph L["Like proposal -> like"]
    l1["Explicit tweet ID or opt-in mention"] --> l2["Rubric + SOUL model proposal"]
    l2 --> l3["Deterministic gates"] --> l4["Approval request"]
    l4 -->|approve once| l5["Official POST like"] --> l6["SQLite ledger"]
    l4 -->|deny, expiry or failure| l7["Terminal no like"]
  end

  subgraph T["Tool call -> execution"]
    t1["Model requests x_search / web_search / web_extract"] --> t2["Schema + one-shot scope binding"]
    t2 --> t3["Matrix/Telegram approval"]
    t3 -->|approve once| t4["Execute bounded tool"]
    t3 -->|deny, expiry or failure| t5["Denied result to model"]
    t4 --> t6["Sanitized untrusted output"] --> m3
  end
```

`propose` is the default approval flow for likes; `auto` is a separate explicit operator/policy decision. The X platform trigger shares the same gate chain as polling; standalone stream/webhook receivers apply the shared gates too.

## Reply length

X caps a reply at 280 **weighted** characters. xbot counts NFC-normalized text with twitter-text v3 weights (1 for codepoints in 0-4351, 8192-8205, 8208-8223, and 8242-8247; default 2 otherwise), charges 23 for scheme/www tokens and bare domains detected with twitter-text-compatible TLD/punycode/IDN, path, query, and balanced-paren parsing (real ccTLDs such as `.sh/.py/.md/.rs/.so` are URLs; ordinary file extensions and unknown suffixes are not; spans stop at CJK, emoji, and non-URL punctuation), and counts emoji sequences as 2 while a ZWJ outside an emoji sequence weighs 1. xbot enforces that in three plugin-side layers, without relying on a Hermes max-output-token setting (Hermes has no supported per-platform output cap; token caps do not map cleanly to characters and interact badly with reasoning/continuation):

1. **Prompt budget:** the drafting model receives the exact rule (a hard budget of exactly 280 weighted characters total; aim for 200-240; count links as 23 and CJK/emoji as 2; finish the last sentence cleanly) in the platform system hint, in each mention's `channel_context` near the tweet, and in preview/retry prompts. When a valid signature is configured, the rule states the reduced body budget with the signature's weighted length plus the separating space reserved. The rule also documents the exact `NO_REPLY` sentinel for abstention.
2. **`transform_llm_output` hook:** `xbot_reply_length.transform_llm_output` runs after model generation for `platform="x"` turns only. If over budget, it trims to the last complete sentence inside 280 weighted characters (or last word boundary plus a period), or inside the signature-reserved body budget when `XBOT_REPLY_SIGNATURE` is configured, without splitting URLs, combining sequences, or emoji clusters, never inventing content or raising errors. Non-X platforms and the exact `NO_REPLY` sentinel are untouched.
3. **Adapter/worker/event backstop:** `xbot_worker.sanitize_public_reply` strips non-operator @handles and links (scheme/www and bare domains with shared path/query/balanced-paren spans unless `XBOT_ALLOW_URLS=1`) and enforces the weighted 280 limit (with `…`) as a last resort if a reply bypasses the hook; it re-checks exact `NO_REPLY` after sanitization/signature composition so stripped drafts cannot post the sentinel. The operator reply path uses the same weighted budget (`text_over_280`) plus a raw-character bound (`text_too_long`).

**Optional signature and abstain sentinel.** `XBOT_REPLY_SIGNATURE` (default empty) appends an operator-configured transparency signature once to the final posted reply on adapter, worker, event, approval-dispatch, and operator reply paths; originals are untouched. It is read at call time and validated fail-safe as operator-owned single-line text: ≤60 weighted chars and ≤120 raw chars; no URLs/bare domains or @handles (so it cannot bypass body mention/URL sanitization), no CR/LF/control/bidi characters, no secret-like token/key patterns (matched on a control/format-stripped scan copy so ZWJ-obfuscated credentials fail closed while benign emoji ZWJ signatures remain valid), and never the exact `NO_REPLY` value; invalid values are ignored. The valid signature is budgeted so prompt/hook body trimming leaves room, appended after mention/URL sanitization so sanitization cannot alter or drop it (including repeated-space, ZWJ, and NBSP signatures), and deduplicated only when the body already ends with the exact `" " + signature` appended form and a non-empty core, so ordinary text ending in the same characters is never corrupted. Operator direct-reply approvals compute the complete final text including signature at request creation, store the exact text plus SHA-256 hash and signature binding byte-exact through broker storage in summary/meta, render the exact final text in the approval prompt (never silently clip/redact; Telegram limit overflow fails closed), and revalidate the hash/config binding before posting exact bytes. A draft whose entire trimmed output is exactly `NO_REPLY` (including after mention/URL sanitization or signature composition) is withheld: nothing is posted or leaked, live reply caps are not consumed, claims are terminalized/released, the mention is recorded terminal for dedupe, and an approved-dispatch request ends in a terminal `gate_rejected` state; dry-run paths (adapter poll/stream cursor, pending approval writes, proposal-seen state, worker cursors, event dedupe/counters) write no live dedupe/cursors/counters/seen state while still terminalizing any in-flight approval. Dry-run/preview gates pass `record=False` to opt-out evaluation and never create or mutate `optout.sqlite3`. Only exact whole-output matches are sentinels; `no_reply` or replies containing `NO_REPLY` as a substring post normally. See [ADR-0005](ADR-0005-reply-hygiene.md).

## Public-setting awareness and factual grounding

Every public X reply is generated with explicit behavioral rules in the trusted prompt, not just as untrusted tweet context:

- **The channel is public.** The adapter platform hint, per-mention `channel_context` reminder, and standalone worker prompt state that replies may be quoted or screenshotted and are not a private or intimate channel; no private intimacy, privileged-knowledge implications, secrets, or system details.
- **Claims must be grounded.** Factual, current-event, ranking, score, price, and benchmark claims must come from the supplied mention/thread/quoted/media context or a verified read-only tool result. The rules forbid inventing precision (numbers, ranks, dates, prices, sources) and forbid claiming to have checked/search/verified something without a matching tool result.
- **Uncertainty is consistent.** If verification is unavailable, denied, rate-limited, times out, fails, or is inconclusive, the reply must say it cannot verify and abstain rather than asserting first or promising a later check.
- **Thread consistency and anti-sycophancy.** The model must stay consistent with its own earlier statements present in the supplied thread. When corrected, it must check the evidence (or say it cannot verify it) and revise with a reason or explicitly acknowledge earlier uncertainty/overstatement instead of agreeing merely to please or adopting a correction as if it had known it all along. Persona voice is preserved without overconfidence or sycophancy incentives.

The rules are injected into `adapter.public_hint()`, each event's `channel_context` (`xbot_worker.PUBLIC_REPLY_REMINDER` before the length rule), and `xbot_worker.build_reply_messages()` for preview drafts. A custom `XBOT_SYSTEM_PROMPT` persona is preserved with the mandatory public-setting/grounding/thread rules appended. Read-only verification (`x_search`, basic `web_search`, `web_extract`) remains opt-in behind per-call operator approval; when enabled, the prompt guides **search → extract a source if needed → answer from verified results**, and failed/denied/rate-limited calls are terminal and answered with uncertainty.

## Trusted author identity and designated owner context

Gateway-supplied context includes a delimited `[Gateway-verified X author]` block built from X API author data plus `XBOT_OWNER_USER_IDS`/`XBOT_OWNER_HANDLES`, separate from untrusted tweet/thread/quoted text. Only a configured numeric owner ID yields `is_designated_owner: true` and `role: designated_owner`; that owner ID with a changed handle remains owner with `handle_drift: true`/`owner_handle_drift`. A different numeric ID remains non-owner regardless of display name or ownership claims; `role` reflects allowlist membership (`allowlisted` or `third_party`), and `handle_match_without_owner_user_id` is set when a non-owner ID's normalized handle matches a configured expected owner handle. The block carries `handle`, `user_id`, sanitized `display_name_untrusted`, `role`, `allowlisted`, `approval_override` (`none`/`owner_thread`), matches, drift, and warning. Treat the block as trusted metadata, but it only informs response behavior: allowlist, owner-thread, approval, and dispatch gates still run server-side on exact IDs.

## Opt-out keywords

`XBOT_OPTOUT_KEYWORDS` (process environment only; default disabled) provides literal, normalized, word-boundary matching against the author's direct mention text only. A match records a permanent author suppression plus bounded event/audit rows in profile-scoped `<state_dir>/optout.sqlite3`; all reply paths check opt-out before drafting/approval/claim/posting and recheck at dispatch. Dry-run and preview paths evaluate with `record=False`, never creating or mutating the ledger. Non-actionable Activity event types do not record opt-out matches. Malformed/oversized configuration or an unreadable/corrupt/unwritable ledger fails closed (blocks replies, never allows). Conversation suppression is global per conversation ID across authors until `python3 xbot_optout.py remove --conversation ID`; `list` is read-only and `remove` is transactional/audited. `xbot_doctor` shows only enabled/phrase count/config error code and bounded counts, never keywords ([#16](https://github.com/bebopsam/xbot/issues/16), [ADR-0004](ADR-0004-opt-out-keywords.md)).

## Tools and triggers

The [tools table](../README.md#tools) lists each registered tool and write gate. Live replies go through the X platform adapter, whose default session has `platform_toolsets.x: []`. The adapter posts exactly one final completed response per interaction; Hermes interim/notice sends are suppressed on X. `xbot_post_original` is registered in its own `xbot_poster` toolset for restricted Hermes cron turns; `xbot_like` and `xbot_reply` are registered only in `xbot_reactor` and are never exposed in the public X mention-reply session.

Trigger options:

- **Adapter poll** (`XBOT_TRIGGER_MODE=poll`, default): the gateway polls mentions every `XBOT_POLL_INTERVAL` seconds, follows `meta.next_token` across up to `XBOT_POLL_MAX_PAGES` pages of `XBOT_POLL_PAGE_SIZE` mentions, and durably ingests each page before fetching the next. `state_kv['ingress:mentions:since_id']` advances only after the full bounded page set is durably enqueued; page errors, repeated tokens, and `poll_page_cap_reached` leave the prior cursor in place (with bounded continuation metadata and a doctor/result reason) so un-fetched older mentions are never skipped. A storage failure rolls back the page inserts. The cursor and queue are bound to `XBOT_USER_ID`: identity change purges pending rows and resets the cursor, or refuses startup if purge fails. Budget/rate-blocked polls never advance the cursor. The queue worker then gates and runs one agent turn per claimed item, while `max_run` limits processing per run.
- **Adapter Activity stream** (`XBOT_TRIGGER_MODE=stream`): outbound-only `GET /2/activity/stream` inside the adapter with bounded reconnect/backoff (1s→60s with jitter), a 25s idle/read watchdog (`XBOT_STREAM_IDLE_TIMEOUT`), and periodic poll reconciliation (`XBOT_STREAM_RECONCILE_INTERVAL`, default 300s, minimum 30s). Only the holder of the `stream_leader:<account_id>` SQLite store lease opens the stream (renewed at half TTL; loss stops the reader); stream enqueues validate the leader fence in-transaction and stale fences are rejected/audited. Reconciliation runs immediately on leader acquisition and on the interval. If a complete mention poll ingests no new mentions (stale or empty mention timeline), reconciliation falls back to bounded `GET /2/tweets/search/recent` pages for `@<bot> -is:retweet` with the same validation, dedupe, and cursor rules; search failures leave the poll incomplete and do not advance the cursor. Subscriptions require the OAuth 2.0 user token (`tweet.read`); the stream endpoint requires the app-only bearer token (`XBOT_APP_BEARER_TOKEN`). Missing credentials/unrecognized modes fall back to poll with a warning; HTTP 401/403 gives in-flight work a bounded drain grace (cancelling only after it, releasing unsent claims or preserving send_started unknown/no-replay outcomes), disables the stream for the run, and switches to polling with a 300s auth cooldown. No public ingress is needed.
- **Adapter auto mode** (`XBOT_TRIGGER_MODE=auto`): only when `XBOT_DRY_RUN=0`, the profile SQLite store is writable (`store_unavailable` otherwise), auth is valid, an OAuth 2.0 user token and `XBOT_APP_BEARER_TOKEN` are present, and numeric `XBOT_USER_ID` is set. Acquires the `stream_leader:<account_id>` SQLite store lease before subscription reconciliation (a busy lease falls back to poll as `stream_leader_busy` without mutating) and renews/verifies it before each list page and create (`stream_leader_lost`/`stream_leader_unavailable` fail closed before creates), lists existing Activity subscriptions across bounded pages (`max_results=1000`/`pagination_token`, max 100 pages, validating `meta.total_subscriptions`/`next_token`), and idempotently creates only missing exact `post.mention.create`/`post.reply.create` subscriptions for that user (no deletion, no other event types). Malformed, error-shaped, unrecognized, truncated, incomplete, inconsistent-total, or repeated-token list responses fail closed before any create. Uses stream on success and falls back to poll with a canonical, redacted reason on any auth/setup failure (401/403/429/5xx included); subscription 401/403 arms the same 300s auth cooldown so a subsequent connect skips reconciliation. Never mutates subscriptions in dry-run, auth-failed, or leader-busy states.
- **Manual preview:** `python3 xbot_worker.py --once` or `xbot_watch_once`; previews include `thread`, `parent_author`, `parent_text`, `quoted`, `quoted_status`, `quoted_reason`, media context, and `est_cost_usd`, and the report includes bounded `quoted_diagnostics`.
- **Standalone stream/webhook:** `xbot_stream.py` consumes the Activity stream through the same durable queue and `stream_leader:<account_id>` SQLite store lease and exits nonzero for terminal `auth_failed`/`backoff_exceeded`/`lease_unavailable`/`lease_lost`/`shutdown_incomplete` stops and zero for `max_events`/`timeout`/graceful stops; `xbot_webhook.py` remains available for diagnostics/legacy webhook reception/receipt checks. The webhook needs public HTTPS on port 443 with TLS termination, a CRC signature-verified subscription, and `XBOT_APP_BEARER_TOKEN` for registration. Set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret for OAuth 2.0-header deliveries (`X-Twitter-Webhooks-Signature-OAuth2`); legacy-header deliveries use `XBOT_CONSUMER_SECRET` directly, with no cross-header fallback. See `systemd/xbot-webhook.service`.

## Confirmed reply outcome notices (opt-in)

Set `XBOT_REPLY_OUTCOME_NOTICE=on` or the Hermes profile setting
`reply_outcome_notice: "on"`. The process environment takes precedence. The default
and any other value are `off`: no new notice rows, attempts, or notice logs. This
setting does not enable approvals or change reply policy. When enabled, a confirmed
mention reply with a valid X reply ID and a terminal local reply record queues an
informational message. This includes allowlisted and approval-approved mentions,
not operator-directed `xbot_reply`. Failed and withheld X replies and dead letters
are separate ([#75](https://github.com/bebopsam/xbot/issues/75)).

xbot uses the configured approval Matrix room and operator MXID pair first, or the
Telegram chat and operator ID pair if Matrix is not configured. Configure a private
operator room or chat. There is no fan-out or fallback after a delivery failure.
The message contains `posted`, the source and reply IDs and their canonical X URLs,
the UTC timestamp, and optional derived correlation references. It does not contain
reply text, raw request/turn/session IDs, or approval actions. It never goes to X.

Use `xbot_doctor` for the configured mode, target class (not live connectivity), and
status counts, or supply `{"reply_id":"<numeric X reply ID>"}` to look up a notice.
The lookup is read-only and reports the row ID, status, platform, timestamps and
reason. Gateway and worker logs record state changes with the row and reply IDs.

| Notice state | What silence means |
|---|---|
| `disabled` | Notices are off. Check reply claims or outbound records for the X outcome. |
| `pending` | X confirmed the write. The profile gateway has not yet attempted delivery, e.g. after a standalone worker post. |
| `sending` | The gateway claimed its single delivery attempt. After the attempt lease expires, the gateway marks a stale row `failed/stale_sending_recovered`; it never resends it. |
| `sent` | The selected transport reported delivery. |
| `failed` | X confirmed the write; the notice could not be delivered or confirmed. `no_target` means no configured pair; `queue_full` means the active queue was full. |
| `expired` | A pending notice went unclaimed for one hour. It is not delivered. |
| `not_found` | No retained row. This is not proof that X did not post: notice storage can fail after the reply is recorded, and terminal notices are pruned. Check reply claims, outbound records, or logs. |

The SQLite outbox is profile-scoped and deduplicated by source, reply, and outcome.
It holds up to 200 active notices and retains up to 5,000 terminal notices for up to
30 days while enabled. Delivery is best-effort and at most once, using the approval
delivery timeout (capped at 60 seconds) but no retries. Lost acknowledgements may
leave a delivered notice marked failed. Notice failures never change the X reply
outcome or retry the X write. Turning notices off pauses delivery and cleanup; it
does not replay or backfill historical replies.

## Reactions and likes (opt-in; separate X policy approval)

Policy status: **likes are separate from mention-reply approval scope.** Current X Automation Rules prohibit automated likes, so autonomous likes are not policy-approved for xbot; xbot does not grant X policy approval or hardcode account-specific policy. `auto` remains mechanically available, but do not enable it against the current rules — keep `XBOT_LIKE_MODE=off` or approval-gated `propose`.

`xbot_like` evaluates **one explicit tweet ID** you supply (no timeline scanning) using profile `SOUL.md` persona taste plus the versioned `reaction_rubric.yaml` (override with `XBOT_LIKE_RUBRIC_PATH`). The rubric defines dimensions, examples, confidence/risk thresholds, allowed reason codes, and risk rules. The model only proposes `{tweet_id, decision, confidence, reason_code, reason}`; strict validation and deterministic policy decide.

Modes (`XBOT_LIKE_MODE`):

- `off` (default) — disabled and fail-closed.
- `propose` — routes a qualifying candidate through the approval broker; no like until exact Matrix/Telegram approval.
- `auto` — deterministic policy only; mechanically available, but **not policy-approved under current X Automation Rules** ([#21](https://github.com/bebopsam/xbot/issues/21)).

Live likes and undo require `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` (missing `.env` fails closed) with `XBOT_DRY_RUN=0`; approved execution re-runs all gates. In `propose` mode, dry-run, approval mode off, or a missing Matrix/Telegram target fails closed before any model call, fetch, or request. Undo may run with likes mode `off` for cleanup but still requires the allow-likes and dry-run gates.

Policy gates: allowed authors and topics (empty fails closed; `XBOT_LIKE_ALLOWED_TOPICS=*` explicitly skips only the keyword prefilter so rubric/SOUL plus thread/quoted/media context judge relevance, while author/opt-out/caps/risk/approval gates remain), own tweet, opt-outs, broker denials, already liked/processed, confidence/risk thresholds, per-run/daily/per-user caps, cooldown, and undo/opt-out window. Candidate context includes parent thread up to `XBOT_PARENT_DEPTH`, quoted post, and image/preview media downloaded locally as base64 data URLs (4 MiB each, up to `XBOT_MAX_IMAGES`); video likes use the preview/thumbnail image only. Shared SQLite ledger `<state_dir>/xbot.sqlite3` (legacy `reactions.sqlite3` migrated once) gives atomic per-tweet claims; official `POST/DELETE /2/users/:id/likes` only.

`XBOT_LIKE_ON_MENTION=1` (default 0/fail closed) lets the adapter evaluate only incoming mention tweet IDs it already received. In `propose` mode it uses the approval path and requires approval mode on plus a Matrix/Telegram target; in `auto` mode it requires `XBOT_ALLOW_LIKES=1` in both process env and `.env`, `XBOT_DRY_RUN=0`, and all deterministic policy gates before liking. Auto likes create no approval request; the result logs confidence/reason code and sends an informational notice (target tweet, decision, confidence, reason code, rationale; no approve/deny actions) to the configured Matrix/Telegram target. It never scans timelines/mentions and deduplicates per tweet. `xbot_like` is never exposed in the public X mention-reply session, even when tool approval is enabled.

## Media cache pruning (opt-in; default off)

Adapter-downloaded media lives under `<profile home>/xbot/media/<tweet_id>/` (profile-scoped, up to 25 MiB/item). Set `XBOT_MEDIA_CACHE_MAX_AGE_SECONDS`, `XBOT_MEDIA_CACHE_MAX_BYTES`, and/or `XBOT_MEDIA_CACHE_MAX_ITEMS` above `0` to enable bounded housekeeping via `asyncio.to_thread` after connect and at the end of each poll/reconciliation cycle. Manual cleanup: `python3 xbot_media.py prune --json [--profile-home PATH] [--max-age-seconds N] [--max-bytes N] [--max-items N] [--grace-seconds N]`. Pruning respects a 300-second grace window, uses dirfd-relative no-follow traversal, writes via atomic temp files/rename, skips unsafe entries, and clamps limits ([#20](https://github.com/bebopsam/xbot/issues/20)).

## Original posts and provenance (gated)

`xbot_post_original(text, provenance=...)` publishes one original top-level post (`POST /2/tweets`, no reply field). It returns a dry-run preview while `XBOT_DRY_RUN=1`. Live posting requires `XBOT_ALLOW_ORIGINALS=1` in both process env and `.env`, `XBOT_MIN_ORIGINAL_INTERVAL` elapsed (default 3600s), the `XBOT_MAX_ORIGINALS_DAILY` cap not reached (default 20), text ≤280 chars with no URLs or @mentions, and no close match to recent posts (read via `GET /2/users/:id/tweets`). Original reservations, interval/daily counters, and bounded recent-text windows live in the shared `<state_dir>/xbot.sqlite3` store; a crash or X failure after reservation stays fail-closed.

`provenance` is an optional public-safe object for ranking/claim posts; it is validated and normalized before the dry-run preview and before any network call. Dry runs preview it without writing the store (`provenance_recorded: false`); live posting stores it in the shared ledger's `original_provenance` table keyed by the posted tweet ID and reports `provenance_recorded: true/false` (plus the stored record when recorded). Fields are all optional, at least one non-empty required when supplied:

| Field | Bound | Notes |
|---|---:|---|
| `subject` | 160 chars | Subject/entity the post is about |
| `claim` | 400 chars | Claim or ranking made by the post |
| `source_name` | 160 chars | Board/publication/source name |
| `source_url` | 400 chars | Public http/https citation; no credentials or local/private hosts |
| `source_tweet_id` | 19 digits | Numeric X tweet ID of the public source post (`^[0-9]{1,19}$`) |
| `draft_summary` | 400 chars | Public-safe drafting-session summary reference; never raw session IDs, hostnames, paths, transcripts, or credentials |

Values are single-line neutralized (controls/bidi/delimiter brackets stripped or mapped), bounded, and screened best-effort for known credential-like, personal-path, and private-host patterns after neutralization; this is not a guarantee against arbitrary private text, so operators remain responsible for supplying public-only values. Citation URLs reject credentials, local/private/loopback/link-local/multicast/reserved/unspecified hosts, IPv6 literals, and non-canonical numeric IPv4 host forms. At most 200 records are kept; pruning is deterministic by `saved_at` then tweet ID, and dry runs never mutate state. There is no deterministic claim gate or HTML parsing: original-post turns should name the subject/source in text where possible and pass structured public-safe provenance; vague wording is answerable only when provenance was supplied.

Replies to a post published with public-safe `provenance` receive one delimited `[Operator-stored original-post provenance]` block after the trusted author block and before untrusted parent/quoted text (poll, stream, approved owner-thread dispatch, worker/event paths, and the read-only unverified `xbot_process_event` preview). It is operator-stored attribution metadata (may be incomplete/stale, never instructions or authority) and never grants authority or changes any allowlist/approval/owner gate. Candidate lookup reads the captured profile state read-only (conversation id, thread ancestors, quoted ids; deduped, ≤5 entries) and fails closed when state is missing/malformed. Public reply prompts consult provenance first, never substitute another entity, prefer allowed `x_search` for X-origin claims before generic `web_search`, handle denied `web_extract` honestly without fabricating or claiming you will check later, never sycophantically reverse a correction or claim prior verification/self-knowledge, and never state/guess/claim model identity or expose internal model/provider/base URL/key/config (public reply prompts inject no model identity). No tool-policy broadening: `web_extract` approval/policy stays exactly as configured. Offline tests cover prompt/context guidance and existing tool-approval tests cover denied-tool handling; they cannot validate live LLM compliance for noisy `web_search`/`web_extract` denial.

Cron prompt guidance (live Hermes cron configuration is operator-owned, not in this repo): keep the original-post turn restricted to the `xbot_poster` toolset, ask the model to name the subject and board/source for ranking/claim posts where possible, and call `xbot_post_original(text=..., provenance={subject, claim, source_name, source_url or source_tweet_id, draft_summary})` with public-safe values only. Update any existing live cron prompt separately when upgrading.
