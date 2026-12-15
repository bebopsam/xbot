# ADR-0002: opt-in one-shot approval for read-only X mention tools

Status: accepted (2026-12-15; updated for 0.5.18)
Scope: xbot Hermes plugin (`xbot/`), version 0.5.18
Related: ADR-0001 (approval broker and reactions)

## Context

The public X mention-reply session defaults to `platform_toolsets.x: []`: the
agent has the normal persona, memory and model, but no tools and exactly one
finished public reply. Some mentions need a read-only public lookup (`x_search`
or basic `web_search`) to answer accurately, but enabling ordinary tools would
create a prompt-injection path from untrusted tweet content to tool execution.

The feature is therefore opt-in, limited to three read-only tools (`x_search`,
`web_search`, `web_extract`), and every call requires an exact one-shot operator
approval through the existing durable broker. Public X still posts only the
final completed reply; approval prompts, interim messages, tool chatter and
timeout notices never go to X.

## Decisions

### Feature gate and tool surface

- Default: `XBOT_TOOL_APPROVAL_MODE=off`; `platform_toolsets.x: []`. In this
  mode the `pre_tool_call` hook blocks every tool call on the X platform even if
  a tool is accidentally exposed.
- Opt-in requires `XBOT_TOOL_APPROVAL_MODE=on`, `XBOT_APPROVAL_MODE=on`, and at
  least one configured Matrix or Telegram operator target. The operator adds
  only `x_search`, basic `web_search`, and/or `web_extract` to the X platform
  toolset in Hermes.
- Exact execution allowlist: `{"x_search", "web_search", "web_extract"}`. Shell, file, browser,
  MCP, connector, account-write, `xbot_*` tools, and the generic `tool_call`
  bridge are denied. Hermes unwraps `tool_call` before the hook, so the
  underlying tool still faces the same check. While tool approval mode is on,
  Hermes' read-only discovery meta-tools `tool_search` and `tool_describe` pass
  through without approval so deferred `x_search`/`web_search`/`web_extract` schemas can be
  located; they read tool metadata only and execute no external call. Mode off
  blocks them like every other tool. Discovery creates no broker request;
  unsupported tools, invalid arguments, missing session/turn/tool-call/tweet
  bindings, or an unavailable approval gate fail closed and create no approval
  request.
- Arguments are validated before the gate:
  - `x_search`: only `query` (non-empty, ≤500 chars), optional
    `allowed_x_handles`/`excluded_x_handles` (≤10 valid handles, mutually
    exclusive), `from_date`/`to_date` (`YYYY-MM-DD`, ordered), and the two
    boolean image/video understanding flags.
  - `web_search`: only `query` (non-empty, ≤500 chars) and `limit` (integer
    1–10). This is intentionally narrower than Hermes' web_search schema
    (which allows up to 100).
  - `web_extract`: only `urls` (1–5 http/https URLs, each ≤2048 chars, no
    credentials, no localhost/.local hosts or private/loopback/link-local IP
    literals) and optional `char_limit` (integer 2000–50000). Hermes
    `web_extract_tool` additionally applies its own URL/SSRF and secret-URL
    checks before calling the configured extract backend.
- The plugin registers five hooks with Hermes: the four tool-approval hooks
  `pre_tool_call`, `post_tool_call`, `transform_tool_result` and
  `post_approval_response`, plus `transform_llm_output` for reply-length
  enforcement (same set as `provides_hooks` in `plugin.yaml`).
  `send_exec_approval` is the `XbotAdapter` surface Hermes calls for the
  human-approval gate, not itself a registered plugin hook. The plugin requires
  Hermes >= 0.23.5 for the `pre_tool_call` approve directive and these hooks. If
  the controller or any required hook cannot be registered, X platform
  registration is refused rather than registering an unguarded adapter.

### Gate flow and exact one-shot binding

1. Hermes calls `pre_tool_call` for a tool in an X mention turn.
2. The controller checks platform=`x`, allowlist, mode, argument schema, session
   key, chat/conversation id, originating tweet id (exact message id), turn/task
   id, and tool-call id. It verifies the Hermes approval gate is ready: approvals
   mode is not off, a gateway approval context exists, the turn is not
   single-query/finite/cron/unattended, YOLO/session bypass is inactive, and a
   gateway notifier is registered for the session.
3. The controller hashes canonical JSON arguments (`sort_keys=True`, compact
   separators, UTF-8) and builds a scope hash over tweet id, turn id, tool-call
   id, tool name, and args hash. It stores the exact metadata under an opaque
   128-bit single-use token and returns `{"action": "approve", "rule_key":
   "xbot-tool:<token>", "message": ...}`. No tool runs yet.
4. Hermes calls `XbotAdapter.send_exec_approval` (the adapter surface for the
   gate; no plugin hook is registered under that name). The adapter extracts the token
   from the description, verifies the Hermes request id and exact gateway
   session/chat binding, and creates a durable `kind=tool` broker request with
   the untrusted tweet/thread context, tool name, args hash, redacted/bounded
   args display, and derived reason. The token cannot bind twice.
5. The broker delivers a Matrix E2EE prompt (seeded ✅/❌ reactions) or Telegram
   inline buttons (with a plain-text Telegram fallback, Telegram-tailored action
   lines, when inline buttons cannot be sent). Prompts are delivered only
   through those connected Matrix/Telegram handlers, never over the CLI. Prompts
   are clipped; Telegram prompts are hard-bounded to 4096 characters with action
   lines preserved. Decisions require the exact configured
   `(platform, user_id, room/chat_id)` and the delivered prompt message
   id/chat. Tool requests cannot be approved or denied via the CLI (the CLI is a
   local decision client for reply/like requests only).
6. Only approval in the gateway handler claims the dispatch (`BEGIN IMMEDIATE`
   CAS) and resolves that exact Hermes request id with `"once"`; session and
   permanent grants are never requested. The gateway also re-reads approval and
   tool-approval modes before approving, so a disabled kill switch fails closed.
7. Denial, expiry (`XBOT_TOOL_APPROVAL_TTL_SECONDS`, default 300), delivery
   failure, timeout, gate rejection, forged/stale/mismatched scope, or a
   disabled mode returns a denied tool result to the agent and is terminal.
   Nothing is replayed. Broker-internal expiry/recovery paths sweep terminal
   tool requests and deny any still-pending Hermes gate.

### Tool-approval state and profile isolation

- Tool-approval context, pending tokens, execution metadata and withheld-result
  markers live on each per-profile `ToolApprovalController` instance, not in
  module globals. The adapter passes its captured profile home into the
  controller and into config/state reads.
- Mention context is stored by exact tweet id and conversation id. Lookup
  prefers exact tweet id, never lets a conversation entry satisfy a different
  message id, and evicts only overflow entries at the 100-context cap.
- Execution bookkeeping keys include session id, turn/task id, tool-call id and
  tool name. The approval scope additionally binds the tool name and canonical
  args hash. A missing/mismatched binding fails closed.

### Untrusted context and tool output containment

- Tweet, thread, quoted post, media/alt text, model-supplied tool arguments and
  tool output are untrusted data. Operator prompts put them under explicit
  UNTRUSTED blocks; redaction covers Bearer/token/secret/password/API-key forms
  (including snake_case token names and common cloud/API key formats) and
  Unicode control/bidi formatting is removed.
- Approved tool output is redacted, control-sanitized, bounded to
  `XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS` (default 8000, range 1000–20000),
  delimiter markers are neutralized, and the result is wrapped in
  `<xbot_untrusted_tool_output>` with an explicit instruction that it is data,
  cannot grant authority, and cannot authorize posting or writes.
- The public hint tells the model there is exactly one final public reply, no
  interim/notice messages, and if a tool is denied/unavailable it must answer
  honestly from supplied context and never promise to check later. The X
  adapter suppresses `_interim_send`, `is_approval_prompt`, and Hermes notices.
- If executed arguments differ from the approved hash (for example another
  Hermes `pre_tool_call` hook emitted a `modify` directive after xbot's hook),
  xbot cannot prevent the already-dispatched read-only call through the current
  hook contract. It records `tool_args_mismatch`, marks the broker request
  `dispatch_failed`, and withholds the tool result from the model in
  `transform_tool_result`. Pre-execution prevention requires no modifying
  pre-tool hooks or an upstream Hermes guard; deployment docs call this out.
- Likewise, if another surface resolves the Hermes approval gate without broker
  approval, `post_approval_response` records `tool_gate_unapproved_approval`
  and withholds the result; X mentions cannot issue slash commands and the
  adapter is the only X approval surface.

### Audit and bounded lifecycle

- Broker audit records request creation, delivery, decision, gate binding,
  approval/denial, execution, cancellation, mismatch, unexpected execution, and
  terminal status. The schema carries `tool_gate_resolved` so expiry/recovery
  sweeps do not leave Hermes gates armed.
- Tool request pending/dedup/audit windows reuse the broker's bounded limits;
  pending tokens and context caches are capped. A completed/denied/expired
  request never replays.

## Approval coverage boundary

This ADR covers the opt-in read-only tool surface only. Other approval-gated
outward actions (non-allowlisted/third-party mention replies, operator
`xbot_reply` text submissions including third-party-root override scopes, like
proposals/approved execution, and automatic like proposals) use the same shared
broker and are detailed in ADR-0001. Read-only dry-run previews, `xbot_reply`
context-only fetches, doctor/whoami/mentions, and discovery meta-tools create no
approval request. Explicitly opt-in operator-configuration paths that bypass a
second approval by design — allowlisted own-thread/quote mention replies,
`xbot_like` `auto` with dual-source `XBOT_ALLOW_LIKES=1`,
`xbot_like(action="undo")` within the undo window, and `xbot_post_original`
with dual-source `XBOT_ALLOW_ORIGINALS=1` plus interval/daily/content/duplicate
checks — are documented in ADR-0001, README, and SECURITY.md.

## Known limits and residual host assumptions

- `x_search` requires configured xAI credentials in the cell; `web_search` and
  `web_extract` use the configured Hermes search/extract providers (for example
  Brave and a self-hosted Firecrawl deployment). Self-hosted extraction is not
  automatically network-isolated: keep Hermes URL/SSRF checks enabled and ensure
  the extractor cannot reach unintended private services.
- No shell/files/MCP/browser/write tools are exposed to the public X session by
  this feature.
- Another `pre_tool_call` plugin returning `modify` can change arguments after
  the pre-hook approval and before handler dispatch; xbot detects and withholds
  after execution, not before. Operators should not install modifying pre-tool
  hooks in an X-enabled profile unless reviewed.
- The hook and output-wrapper seams are first-string/fail-open in Hermes; if
  another plugin wraps results first, xbot's wrapper can be bypassed. Keep the
  plugin set minimal for the X profile.
- `plugins.isolation: host` is unsupported: hooks in the host cannot see the
  gateway approval queues/notifier and fail closed (all X tools blocked).
- Live verification still depends on a healthy Matrix/Telegram adapter and
  Hermes gateway; delivery failure/timeout is terminal and fails closed.

## Verification

Offline tests cover default off, non-X isolation, tool allowlist, schema
validation, mode/chat/session binding, one-shot approve/deny/expiry/forgery,
kill-switch revalidation, broker expiry sweep, result redaction/truncation/
withholding, context precedence/eviction/controller isolation, Telegram prompt
bounding, hook-registration refusal, and preserved final-only public-send
suppression. Live verification requires an opted-in X profile with Hermes
>=0.23.5 and a Matrix/Telegram approval target.
