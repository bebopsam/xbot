# Approvals and operator-directed replies

## Mention approvals and third-party overrides (opt-in)

Set `XBOT_APPROVAL_MODE=on` (default `off`) and configure at least one exact prompt-delivery target:

- Matrix room/DM ID + operator MXID: `XBOT_APPROVAL_MATRIX_ROOM_ID`, `XBOT_APPROVAL_MATRIX_USER_ID`
- Telegram chat ID + operator user ID: `XBOT_APPROVAL_TELEGRAM_CHAT_ID`, `XBOT_APPROVAL_TELEGRAM_USER_ID`

Prompts go only through Hermes' connected Matrix/Telegram handlers: Matrix room/DM text with seeded ✅ approve / ❌ deny reactions (sender, room, and observed event ID must match), or Telegram inline Approve/Deny buttons with a plain-text Telegram fallback when inline buttons cannot be sent. `XBOT_APPROVAL_CLI_UID` is optional and independent of delivery: it authorizes local `xbot_approval.py approve|deny` decisions on reply/like requests only; the CLI cannot deliver prompts or decide tool requests. `list` and `show` are read-only.

Allowlisted own-thread/quote mentions follow the normal direct path. Non-allowlisted mentions and mentions in third-party conversation roots create a durable approval request with a one-shot `override_scope` where applicable (`gate=owner_thread`, tweet id, conversation id, author id/username/allowlist status, reason; operator direct replies also include thread-root identity). Prompts label the override scope and show the untrusted tweet/author/id/text.

On approve, the gateway adapter re-fetches the tweet, re-runs all gates (approval enabled, non-empty allowlist, dry-run off, dedupe/claims, caps, self, identity, owner-thread/quote), atomically claims the mention, and dispatches one restricted X turn with single-event `role_authorized` verification. Denial, expiry, delivery failure, gate rejection, forged/mismatched scope, or X failure is terminal and never replayed. See [`ADR-0001-approvals-and-reactions.md`](ADR-0001-approvals-and-reactions.md).

## Read-only tool approvals (opt-in)

`XBOT_TOOL_APPROVAL_MODE=off` is the default. The public X mention session keeps `platform_toolsets.x: []`, and the plugin's `pre_tool_call` hook blocks every tool call on X if a tool is exposed accidentally.

To opt in:

1. Set `XBOT_TOOL_APPROVAL_MODE=on` with `XBOT_APPROVAL_MODE=on` and an exact Matrix or Telegram target.
2. Add only `x_search`, basic `web_search`, and/or `web_extract` to `platform_toolsets.x` in Hermes config.
3. Keep shell/files/MCP/browser/account-write/xbot tools blocked; the hook allows only `x_search`/`web_search`/`web_extract` plus read-only `tool_search`/`tool_describe` discovery metadata while tool approval is on.

Each model request is schema-validated (`x_search`: query ≤500 chars, handles/dates/image-video flags; `web_search`: query ≤500 chars, limit 1-10; `web_extract`: 1–5 http/https URLs with no credentials or local/private-address hosts, optional `char_limit` 2000–50000; `web_search` is intentionally narrower than Hermes' full schema), hashed over canonical arguments, bound to tweet id/turn id/tool-call id/session key/tool name/arguments hash, and paused at Hermes' human-approval gate. The X adapter turns the gate token into a durable `kind=tool` broker request showing untrusted tweet/thread context, tool name, canonical argument hash, bounded/redacted arguments, and reason.

Only exact operator approval authorizes one execution; the gateway resolves Hermes' gate with `once`, never a session/permanent grant. CLI approval is disabled for tool requests. Denial, expiry (`XBOT_TOOL_APPROVAL_TTL_SECONDS`, default 300), delivery failure, timeout, gate rejection, forged/stale/mismatched scope, or kill-switch off (`XBOT_APPROVAL_MODE`/`XBOT_TOOL_APPROVAL_MODE`) fails closed and returns a denied result to the agent; nothing is replayed. Approved outputs are treated as untrusted data: secret-redacted, stripped of Unicode control/bidi formatting, bounded (`XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS`, default 8000), delimiter-escaped, and wrapped with a cannot-grant-authority instruction. If another hook modifies arguments after xbot's pre-hook, xbot detects the hash mismatch and withholds output (see [#19](https://github.com/bebopsam/xbot/issues/19)). Public X still posts only one finished final reply; no tool chatter or interim messages are posted. See [`ADR-0002-read-only-tool-approval.md`](ADR-0002-read-only-tool-approval.md).

## Operator-directed replies (opt-in)

`XBOT_ALLOW_OPERATOR_REPLIES=0` is the default and fails closed. `xbot_reply` is registered only in the `xbot_reactor` toolset, for operator-controlled sessions (for example a Matrix session with `xbot_reactor` enabled); it is never exposed in the public X mention-reply session. Live use requires `XBOT_APPROVAL_MODE=on` with an exact Matrix/Telegram target and `XBOT_DRY_RUN=0`.

Two-step flow:

1. Call `xbot_reply(tweet_id=...)` (numeric id or x.com/twitter.com status URL) with **no text**. It returns `status=context_only` with the target tweet, parent chain up to `XBOT_PARENT_DEPTH` nearest-first, quoted post, and validated media URLs/alt metadata as untrusted data. It creates **no approval request** and posts nothing, even for third-party roots or when caps/cooldown are set.
2. Compose your own reply from that context and call `xbot_reply(tweet_id=..., text=...)` with the exact reply text. A text call validates the target author against `XBOT_ALLOWLIST`, rejects self/bot targets on target or root, strips non-operator handles and URLs unless `XBOT_ALLOW_URLS=1`, enforces ≤280 chars, checks duplicate/claim/cooldown/caps/dry-run, and creates a durable `kind=reply` request.

Prompts are labeled `X operator direct reply` for operator-authored roots, or `X operator direct reply — third-party thread override` with an exact one-shot scope bound to target/root identity for third-party roots. On approval, dedicated execution re-validates the profile-scoped stored request, summary/meta agreement, operator flag, approval mode/target, allowlist, dry-run, self check, text sanitization, dedupe/claims, caps, cooldown, and target/root/text drift before posting one official reply. Denial, expiry, forged/mismatched scope, root/author/text changes, gate rejection, or X failure is terminal with no replay.
