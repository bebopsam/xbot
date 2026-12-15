# Features and behavior

## Architecture mental model

Hermes loads xbot as a `kind: platform` plugin, registers the `xbot` platform adapter and tools, and starts the configured trigger (poll or in-adapter Activity stream). Incoming mentions pass through one shared gate chain (`xbot_events`/adapter): allowlist, self/bot, dedupe/claims, caps, owner-thread/quote, media validation, optional approval, and one-shot reply claims. Passing mentions become one Hermes turn with the tweet, ancestor chain, quoted post, and downloaded media as **untrusted data**. The adapter suppresses interim/notice sends and posts exactly one final sanitized reply.

Approval-gated paths share one durable SQLite broker (`approvals.sqlite3`), exact Matrix/Telegram operator identity, delivered-prompt binding, CAS decisions, bounded pending/audit windows, bounded-retry/requeue pre-decision prompt delivery, and terminal dispatch/failure semantics. `xbot_reply`, `xbot_like`, `xbot_post_original`, and `xbot_watch_once` are separate tools/toolsets; the public X mention session still defaults to `platform_toolsets.x: []`.

The target profile-scoped ledger (`xbot_store.py` / `xbot.sqlite3`), durable ingress queue, single stream consumer, webhook acknowledgement contract, shared X rate limits, and Go extraction boundary are specified in [`ADR-0003-storage-queue-and-go-boundary.md`](ADR-0003-storage-queue-and-go-boundary.md). That ADR is decision-only; the files described in this section remain current until the sequenced implementation issues land.

```mermaid
flowchart LR
  subgraph M["Mention -> reply"]
    m1["Inbound mention"] --> m2["Gates: allowlist, owner-thread/quote, dedupe, caps"]
    m2 -->|allowlisted own-thread/quote| m3["Hermes turn"]
    m2 -->|non-allowlisted or third-party| m4["Matrix/Telegram approval"]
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

X caps a reply at 280 characters. xbot enforces that in three plugin-side layers, without relying on a Hermes max-output-token setting (Hermes has no supported per-platform output cap; token caps do not map cleanly to characters and interact badly with reasoning/continuation):

1. **Prompt budget:** the drafting model receives the exact rule (a hard budget of exactly 280 characters total; aim for 200-240; count every character; finish the last sentence cleanly) in the platform system hint, in each mention's `channel_context` near the tweet, and in preview/retry prompts.
2. **`transform_llm_output` hook:** `xbot_reply_length.transform_llm_output` runs after model generation for `platform="x"` turns only. If over budget, it trims to the last complete sentence inside 280 characters (or last word boundary plus a period), never inventing content or raising errors. Non-X platforms are untouched.
3. **Adapter backstop:** `xbot_worker.sanitize_public_reply` strips non-operator @handles/links and enforces the hard 280-character limit (with `…`) as a last resort if a reply bypasses the hook.

## Opt-out keywords

`XBOT_OPTOUT_KEYWORDS` (process environment only; default disabled) provides literal, normalized, word-boundary matching against the author's direct mention text only. A match records a permanent author suppression plus bounded event/audit rows in profile-scoped `<state_dir>/optout.sqlite3`; all reply paths check opt-out before drafting/approval/claim/posting and recheck at dispatch. Non-actionable Activity event types do not record opt-out matches. Malformed/oversized configuration or an unreadable/corrupt/unwritable ledger fails closed (blocks replies, never allows). Conversation suppression is global per conversation ID across authors until `python3 xbot_optout.py remove --conversation ID`; `list` is read-only and `remove` is transactional/audited. `xbot_doctor` shows only enabled/phrase count/config error code and bounded counts, never keywords ([#16](https://github.com/bebopsam/xbot/issues/16), [ADR-0004](ADR-0004-opt-out-keywords.md)).

## Tools and triggers

The [tools table](../README.md#tools) lists each registered tool and write gate. Live replies go through the X platform adapter, whose default session has `platform_toolsets.x: []`. The adapter posts exactly one final completed response per interaction; Hermes interim/notice sends are suppressed on X. `xbot_post_original` is registered in its own `xbot_poster` toolset for restricted Hermes cron turns; `xbot_like` and `xbot_reply` are registered only in `xbot_reactor` and are never exposed in the public X mention-reply session.

Trigger options:

- **Adapter poll** (`XBOT_TRIGGER_MODE=poll`, default): the gateway polls mentions every `XBOT_POLL_INTERVAL` seconds, gates each one, and runs one agent turn.
- **Adapter Activity stream** (`XBOT_TRIGGER_MODE=stream`): outbound-only `GET /2/activity/stream` inside the adapter with reconnect/backoff and periodic poll reconciliation (`XBOT_STREAM_RECONCILE_INTERVAL`, default 300s, minimum 30s). Subscriptions require the OAuth 2.0 user token (`tweet.read`); the stream endpoint requires the app-only bearer token (`XBOT_APP_BEARER_TOKEN`). Missing credentials/unrecognized modes fall back to poll with a warning. No public ingress is needed.
- **Manual preview:** `python3 xbot_worker.py --once` or `xbot_watch_once`; previews include `thread`, `parent_author`, `parent_text`, `quoted`, `quoted_status`, `quoted_reason`, media context, and `est_cost_usd`, and the report includes bounded `quoted_diagnostics`.
- **Standalone stream/webhook:** `xbot_stream.py` and `xbot_webhook.py` remain available for diagnostics/legacy; the webhook needs public HTTPS on port 443 with TLS termination, a CRC signature-verified subscription, and `XBOT_APP_BEARER_TOKEN` for registration. Set `XBOT_WEBHOOK_SECRET` to the OAuth 2.0 client secret for OAuth 2.0-header deliveries (`X-Twitter-Webhooks-Signature-OAuth2`); legacy-header deliveries use `XBOT_CONSUMER_SECRET` directly, with no cross-header fallback. See `systemd/xbot-webhook.service`.

## Reactions and likes (opt-in; separate X policy approval)

Policy status: **likes are separate from mention-reply approval scope.** Current X Automation Rules prohibit automated likes, so autonomous likes are not policy-approved for xbot; xbot does not grant X policy approval or hardcode account-specific policy. `auto` remains mechanically available, but do not enable it against the current rules — keep `XBOT_LIKE_MODE=off` or approval-gated `propose`.

`xbot_like` evaluates **one explicit tweet ID** you supply (no timeline scanning) using profile `SOUL.md` persona taste plus the versioned `reaction_rubric.yaml` (override with `XBOT_LIKE_RUBRIC_PATH`). The rubric defines dimensions, examples, confidence/risk thresholds, allowed reason codes, and risk rules. The model only proposes `{tweet_id, decision, confidence, reason_code, reason}`; strict validation and deterministic policy decide.

Modes (`XBOT_LIKE_MODE`):

- `off` (default) — disabled and fail-closed.
- `propose` — routes a qualifying candidate through the approval broker; no like until exact Matrix/Telegram approval.
- `auto` — deterministic policy only; mechanically available, but **not policy-approved under current X Automation Rules** ([#21](https://github.com/bebopsam/xbot/issues/21)).

Live likes and undo require `XBOT_ALLOW_LIKES=1` explicitly in both process env and `.env` (missing `.env` fails closed) with `XBOT_DRY_RUN=0`; approved execution re-runs all gates. In `propose` mode, dry-run, approval mode off, or a missing Matrix/Telegram target fails closed before any model call, fetch, or request. Undo may run with likes mode `off` for cleanup but still requires the allow-likes and dry-run gates.

Policy gates: allowed authors and topics (empty fails closed; `XBOT_LIKE_ALLOWED_TOPICS=*` explicitly skips only the keyword prefilter so rubric/SOUL plus thread/quoted/media context judge relevance, while author/opt-out/caps/risk/approval gates remain), own tweet, opt-outs, broker denials, already liked/processed, confidence/risk thresholds, per-run/daily/per-user caps, cooldown, and undo/opt-out window. Candidate context includes parent thread up to `XBOT_PARENT_DEPTH`, quoted post, and image/preview media downloaded inside the cell as base64 data URLs (4 MiB each, up to `XBOT_MAX_IMAGES`); video likes use the preview/thumbnail image only. SQLite ledger `<state_dir>/reactions.sqlite3` gives atomic per-tweet claims; official `POST/DELETE /2/users/:id/likes` only.

`XBOT_LIKE_ON_MENTION=1` (default 0/fail closed) lets the adapter evaluate only incoming mention tweet IDs it already received, through the same propose path, only when `XBOT_LIKE_MODE=propose`, approval mode is on, and a Matrix/Telegram target is configured. It never scans timelines/mentions, never claims or likes before approval, and deduplicates per tweet. `xbot_like` is never exposed in the public X mention-reply session, even when tool approval is enabled.

## Media cache pruning (opt-in; default off)

Adapter-downloaded media lives under `<profile home>/xbot/media/<tweet_id>/` (profile-scoped, up to 25 MiB/item). Set `XBOT_MEDIA_CACHE_MAX_AGE_SECONDS`, `XBOT_MEDIA_CACHE_MAX_BYTES`, and/or `XBOT_MEDIA_CACHE_MAX_ITEMS` above `0` to enable bounded housekeeping via `asyncio.to_thread` after connect and at the end of each poll/reconciliation cycle. Manual cleanup: `python3 xbot_media.py prune --json [--profile-home PATH] [--max-age-seconds N] [--max-bytes N] [--max-items N] [--grace-seconds N]`. Pruning respects a 300-second grace window, uses dirfd-relative no-follow traversal, writes via atomic temp files/rename, skips unsafe entries, and clamps limits ([#20](https://github.com/bebopsam/xbot/issues/20)).

## Original posts (gated)

`xbot_post_original(text)` publishes one original top-level post (`POST /2/tweets`, no reply field). It returns a dry-run preview while `XBOT_DRY_RUN=1`. Live posting requires `XBOT_ALLOW_ORIGINALS=1` in both process env and `.env`, `XBOT_MIN_ORIGINAL_INTERVAL` elapsed (default 3600s), `XBOT_MAX_ORIGINALS_DAILY` cap not reached (default 20), text ≤280 chars with no URLs or @mentions, and no close match to recent posts (read via `GET /2/users/:id/tweets`). State is recorded under `originals` in `state.json`.
