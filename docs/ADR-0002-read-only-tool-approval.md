# ADR-0002: opt-in one-shot approval for read-only X mention tools

Status: accepted (2026-12-15; updated for 0.6.2)
Scope: xbot Hermes plugin (`xbot/`), version 0.6.2
Related: ADR-0001 (approval broker and reactions)

## Context

The public X mention-reply session requires an **explicit** `platform_toolsets.x: []`
plus `known_plugin_toolsets.x` listing every plugin toolset in Hermes config:
the agent has the normal persona, memory and model, but no tools and exactly one
finished public reply. This is not a Hermes default: an unset plugin platform
resolves to the core `hermes-<platform>` bundle (`hermes-x`), Hermes auto-enables
plugin toolsets missing from `known_plugin_toolsets.x`, and the plugin's
fail-closed `pre_tool_call` still blocks every X tool call while approval mode is
off. Some mentions need a read-only public lookup (`x_search`
or basic `web_search`) to answer accurately, but enabling ordinary tools would
create a prompt-injection path from untrusted tweet content to tool execution.

The feature is therefore opt-in, limited to three read-only tools (`x_search`,
`web_search`, `web_extract`), and every call requires an exact one-shot operator
approval through the existing durable broker. Public X still posts only the
final completed reply; approval prompts, interim messages, tool chatter and
timeout notices never go to X.

## Decisions

### Feature gate and tool surface

- Default deployment: `XBOT_TOOL_APPROVAL_MODE=off` with an explicit
  `platform_toolsets.x: []` plus `known_plugin_toolsets.x` listing every plugin
  toolset (`xbot`, `xbot_poster`, `xbot_reactor`, and any other enabled
  plugin's toolsets; `hermes tools` writes this list). In this mode the
  `pre_tool_call` hook blocks every tool call on the X platform even if a tool
  is accidentally exposed. An unset `platform_toolsets.x` is not empty: Hermes
  falls back to the core `hermes-<platform>` bundle (`hermes-x`), and Hermes
  auto-enables plugin toolsets missing from `known_plugin_toolsets.x`; the hook
  still blocks while mode is off.
- Opt-in requires `XBOT_TOOL_APPROVAL_MODE=on`, `XBOT_APPROVAL_MODE=on`, and at
  least one configured Matrix or Telegram operator target. Hermes
  `platform_toolsets` resolves **toolset names**, not individual tool names:
  the operator explicitly sets `platform_toolsets.x` to `[web]` (exposes
  `web_search` + `web_extract`), `[search]` (exposes `web_search` only), and/or
  `[x_search]` (exposes `x_search`) **plus `no_mcp`** (for example
  `platform_toolsets: {x: [web, x_search, no_mcp]}`). Hermes merges every
  enabled MCP server into a non-empty list without `no_mcp`; the `hermes tools`
  picker drops `no_mcp` on save, so add it back by hand, and keep
  `known_plugin_toolsets.x` listing plugin toolsets so they are not
  auto-enabled. `xbot_doctor` resolves the real Hermes
  `_get_platform_tools`/`_select_tool_names` catalog and reports
  `non_allowlisted_tools` (fail closed with `resolved: false` if Hermes cannot
  be resolved). Listing individual tool names such as `web_search` in
  `platform_toolsets.x` does not expose those tools.
- Exact execution allowlist: `{"x_search", "web_search", "web_extract"}`. Shell, file, browser,
  MCP, connector, account-write, `xbot_*` tools, and the generic `tool_call`
  bridge are denied. Hermes unwraps `tool_call` before the hook, so the
  underlying tool still faces the same check. Hermes discovery meta-tools
  `tool_search` and `tool_describe` are exempt from approval only while mode is
  on **and** the session tool catalog is verified free of hosted connector
  access (`manage_connections`, the `connections` toolset, and `connectors__*`
  tools absent, and the Hermes X platform toolset resolution + last-resolved
  catalog verifiable). In that limited local-only case they read local deferred
  metadata so `x_search`/`web_search`/`web_extract` schemas can be located. When
  connectors/`manage_connections` are in scope (for example the unset `x` core
  bundle, `connections`, or `connectors__*` tools), Hermes' bridge can issue
  hosted connector metadata searches/describes through the hosted gateway, so
  the plugin blocks these discovery meta-tools fail-closed instead of granting
  an unapproved external metadata call. An unverifiable catalog also fails
  closed. Mode off blocks them like every other tool. Discovery creates no
  broker request; unsupported tools, invalid arguments, missing
  session/turn/tool-call/tweet bindings, or an unavailable approval gate fail
  closed and create no approval request.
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
- The plugin registers six hooks with Hermes: the four tool-approval hooks
  `pre_tool_call`, `post_tool_call`, `transform_tool_result` and
  `post_approval_response`, plus `transform_llm_output` for reply-length
  enforcement and `pre_gateway_dispatch` for approval-inbox command suppression
  in the exact configured approval room/chat (fail-open; not a security gate;
  same set as `provides_hooks` in `plugin.yaml`).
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
   through those connected Matrix/Telegram handlers, never over the CLI. Tool
   requests use the shared approval inbox notification policy (`hybrid` cards/
   editable digest, `cards`, or `digest`) with urgent/high metadata; cards and
   digests label untrusted context, escape/clip/redact content, preserve
   binding/actions under Telegram's <4096 hard cap, and carry separate
   per-request message bindings (digest reactions never decide; reply-bound
   `xbot` commands accept exactly one bound request ID from the exact operator).
   Decisions require the exact configured `(platform, user_id, room/chat_id)`
   and the delivered prompt message id/chat. Tool requests cannot be approved or
   denied via the CLI, and CLI requeue refuses tool-resolved requests (the CLI
   is a local decision client for reply/like requests only).
6. Only approval in the gateway handler claims the dispatch (`BEGIN IMMEDIATE`
   CAS) and resolves that exact Hermes request id with `"once"`; session and
   permanent grants are never requested. The gateway also re-reads approval and
   tool-approval modes before approving, so a disabled kill switch fails closed.
7. Denial, expiry (`XBOT_TOOL_APPROVAL_TTL_SECONDS`, default 300), delivery
   failure, timeout, gate rejection, forged/stale/mismatched scope, or a
   disabled mode returns a denied tool result to the agent and is terminal.
   Nothing is replayed. Prompt-delivery failure on an unexpired undecided tool
   request follows bounded pre-decision delivery retry/backoff and leaves the
   Hermes gate pending during backoff; only terminal delivery failure (attempt
   cap exhausted/expiry) resolves the gate deny, while a later successful
   delivery keeps the gate pending until the operator decides. Once a tool gate
   is resolved (denied/resolved) it is terminal for requeue and startup recovery;
   broker-internal expiry/recovery paths sweep terminal tool requests and deny
   any still-pending Hermes gate.

### Tool-approval state and profile isolation

- Tool-approval context, pending tokens, execution metadata and withheld-result
  markers live on each per-profile `ToolApprovalController` instance, not in
  module globals. The adapter passes its captured profile home into the
  controller and into config/state reads.
- Mention context stored for approval prompts is bounded display data; the
  model still receives the full mention/thread/quoted prompt context and the
  canonical args hash binds the exact full arguments.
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
  Unicode control/bidi formatting is removed. When a quoted post cannot be
  resolved, the model receives a neutral instruction to answer honestly from
  supplied context, never invent or guess the quoted content, and never promise
  to check, look up, resolve, download, or inspect it later. Quoted-context
  failures surface only as bounded canonical `quoted_status`/`quoted_reason`
  diagnostics (for example in previews, event results, `xbot_reply` context,
  reaction proposals/audits, or approved-dispatch `quoted_context` audit); raw
  URLs, tokens, exceptions, and response bodies are never logged or audited.
  Quoted media/download failures remain distinct from quote resolution status.
- Approved tool output, and failed/error tool results that still reach the
  transform hook, are redacted, control-sanitized, bounded to
  `XBOT_TOOL_APPROVAL_MAX_RESULT_CHARS` (default 8000, range 1000–20000),
  delimiter markers are neutralized, and the result is wrapped in
  `<xbot_untrusted_tool_output>` with an explicit instruction that it is data,
  cannot grant authority, and cannot authorize posting or writes. Unavailable,
  rate-limited, error, denied, or expired calls are terminal for that request
  and are not replayed.
- The public hint tells the model there is exactly one final public reply, no
  interim/notice messages, and if a tool is denied/unavailable/rate-limited/
  failed or a quoted post could not be resolved it must state uncertainty and
  answer honestly from supplied context, never invent/guess the quote, and
  never promise to check/look up/resolve/download/inspect later. The X adapter
  suppresses `_interim_send`, `is_approval_prompt`, and Hermes notices.
- Public reply prompts also carry public-setting awareness (public/permanent,
  quotable or screenshottable, not private/intimate), factual/ranking/score/
  current-event grounding in supplied context or verified tool results, no
  invented precision, consistent uncertainty/abstention when verification is
  unavailable/denied/rate-limited/inconclusive, consistency with the model's
  own earlier thread statements, and evidence-checked corrections instead of
  sycophancy. The adapter platform hint, per-mention `channel_context`
  reminder, and worker/preview system prompt all carry these rules; custom
  `XBOT_SYSTEM_PROMPT` personas get the mandatory rules appended. These are
  prompt-level controls with residual model dependence, not deterministic
  truth enforcement.
- Sequential verification (for example `web_search` → `web_extract` → answer,
  or `x_search` → extract → answer) is supported: each call gets its own
  scope-bound token, one-shot broker request, TTL, and output wrapper, and the
  plugin adds no per-turn tool-call cap beyond Hermes `agent.max_turns`
  (default `null`/unlimited; a finite cap of 16 still permits 2–3 calls) and
  the broker's bounded pending queue. Defaults: approval TTL 300s per call,
  result cap 8000 chars (1000–20000), prompt context/args display caps 1000
  chars each (200–2000; display-only), pending tokens/contexts bounded.
- INV-19 (post-approval argument integrity): for an xbot-gated tool call in an
  X mention session, the argument object executed by Hermes must equal
  (canonical JSON SHA-256) the argument object the operator approved. Any
  divergence after xbot's `pre_tool_call` binding must prevent execution or
  block before dispatch. `XBOT_TOOL_APPROVAL_GUARD_POLICY` selects the fail
  behavior: `warn` (default, preserves v0.6.0) gates as today and retains
  post-tool re-hash containment; `strict` rejects gated calls in `pre_tool_call`
  before token/approval-request creation when the guard status is not
  `verified` (no approval request, no gate, no tool execution; audit
  `tool_blocked` reason `args_integrity_guard_unverified`). Unknown/invalid
  policy values fail safe to `strict`. `detect_args_binding_guard()` returns
  `{"status": "verified"|"unavailable"|"unknown", "contract": "<shape>"|"",
  "source": "documented-api"}`; today it honestly returns `status=unavailable`
  with an empty contract because Hermes exposes no documented upstream guard,
  without inspecting private Hermes modules, registries, files, or environment.
  Future documented contract shapes are named constants (`modify_rejection`,
  `final_args_binding`, `pre_dispatch_hook`); no contract adapter or fake
  `verified` status is implemented in Step 1.
- If executed arguments differ from the approved hash (for example another
  Hermes `pre_tool_call` hook emitted a `modify` directive after xbot's hook),
  under `warn` xbot cannot prevent the already-dispatched read-only call through
  the current hook contract. It records `tool_args_mismatch`, marks the broker
  request `dispatch_failed`, and withholds the tool result from the model in
  `transform_tool_result` only when its hooks run (best-effort; host hook order
  and result wrapping are first-string/fail-open). `strict` instead blocks the
  call before approval while the guard is unverified. Pre-execution prevention
  also requires no modifying pre-tool hooks and/or an upstream Hermes guard;
  deployment docs call this out.
- Likewise, if another surface resolves the Hermes approval gate without broker
  approval, `post_approval_response` records `tool_gate_unapproved_approval`
  and withholds the result; X mentions cannot issue slash commands and the
  adapter is the only X approval surface.

### Pre-tool hook readiness and mutation limitation

- `xbot_tool_approval.assess_tool_approval_readiness(settings=None,
  profile_home=None, *, introspector=None)` and `xbot_doctor`'s
  `tool_approval.readiness` report best-effort `pre_tool_call` hook visibility.
  The `_hermes_pre_tool_call_hook_inventory()` seam returns `None` today because
  Hermes exposes no supported public hook inventory; xbot deliberately does not
  inspect private Hermes internals, plugin directories, config files, or
  environment variables. Therefore with tool approval on, the expected default
  readiness is `status=unknown`, `checked=false`,
  `reason=hook_introspection_unavailable`, `introspection=unavailable` until
  Hermes provides a supported inventory seam; `clean` and
  `other_pre_tool_hooks_detected` require an available inventory.
- Readiness carries `args_binding_guard` from
  `detect_args_binding_guard()` and derives `upstream_guard` from its status
  (`unavailable` today; the static `UPSTREAM_GUARD_STATUS` claim is removed),
  plus `post_tool_mismatch_containment: best_effort_not_verified`, and a fixed
  limitation stating that xbot cannot prevent another `pre_tool_call` hook or
  middleware from changing arguments after approval; it records
  `tool_args_mismatch` after execution, marks the request `dispatch_failed`,
  and withholds the result only when its own `post_tool_call`/
  `transform_tool_result` hooks run. Hook ordering and result wrapping are
  host-controlled (Hermes hooks are first-string/fail-open), so containment is
  best-effort and not verified. No field claims approved argument integrity, a
  present guard, or pre-execution prevention. `xbot_doctor` exposes
  `tool_approval.guard_policy` and `tool_approval.args_binding_guard`, and
  emits a clear top-level warning when mode is on, policy is `warn`, and the
  guard is not verified (no secrets/account details in the warning).
- Status semantics:
  - `clean` (`reason=only_xbot_pre_tool_hook_detected`, `checked=true`) only
    means xbot's exact raw `xbot` owner was the sole owner in a supported
    inventory. Padded/whitespace/control labels (for example `" xbot "`),
    case variants (for example `XBot`), and duplicate `xbot` entries count as
    other owners, so they cannot report clean. Empty and whitespace-only labels
    make the inventory invalid. It is best-effort diagnostics, never a
    prevention or approval claim.
  - `other_pre_tool_hooks_detected` (`reason=other_pre_tool_hooks_registered`)
    means at least one additional owner was present (including padded,
    case-variant, or duplicate `xbot` labels). Distinct raw other labels are
    counted separately without stripping or case-folding. Owner labels are
    displayed only when the raw label matches `^[A-Za-z][A-Za-z0-9_.-]*$`;
    unsafe/padded labels still count but are omitted from display, safe labels
    are clipped to 64 characters with `...`, names are sorted and capped at 8,
    and truncation is reported.
  - `unknown` covers tool approval disabled (`checked=false`,
    `introspection=not_checked`, no introspector call), config read failure
    (`reason=tool_approval_config_failed`, `checked=false`; `xbot_doctor` still
    returns `tool_approval.mode=null`, `config_error=tool_approval_config_failed`,
    and this readiness instead of aborting), introspection
    unavailable/failed/invalid (`checked=false`), or a valid inventory that did
    not show xbot (`checked=true`, `reason=xbot_pre_tool_hook_not_detected`).
    An empty inventory is `unknown`.
- Operators should use `XBOT_TOOL_APPROVAL_GUARD_POLICY=strict` if they want
  fail-closed refusal while no guard is verified, and must keep a dedicated X
  profile, audit enabled plugins, avoid argument-modifying `pre_tool_call`
  hooks/middleware, keep the read-only allowlist (`x_search`, `web_search`,
  `web_extract`), and re-check doctor/readiness after plugin installs or
  gateway restarts ([#19](https://github.com/bebopsam/xbot/issues/19)).

### Upstream Hermes risk register (checked 2026-12-16)

Policy: no Hermes fork and no speculative adapter/guard code until an upstream
contract lands. xbot ships only truthful documented-API detection (`unavailable`
/ not verified) plus the existing containment and optional `strict` refusal.
Upstream argument PRs [#121005](https://github.com/NousResearch/hermes-agent/pull/121005),
[#151697](https://github.com/NousResearch/hermes-agent/pull/151697), and
[#32719](https://github.com/NousResearch/hermes-agent/pull/32719) are open and
unmerged. Notice-safety issue
[#117800](https://github.com/NousResearch/hermes-agent/issues/117800) and PRs
[#117811](https://github.com/NousResearch/hermes-agent/pull/117811),
[#85727](https://github.com/NousResearch/hermes-agent/pull/85727), and
[#85832](https://github.com/NousResearch/hermes-agent/pull/85832) are open and
unmerged; earlier #117858 and #127397 closed unmerged.

| Risk | Blast radius | Current Hermes behavior | Upstream state (checked 2026-12-16) | Integration trigger | xbot mitigation | Owner |
|---|---|---|---|---|---|---|
| **INV-19 stale approval surface:** operator approves one argument snapshot while modified args execute | Consent for A may execute B; xbot public session is read-only (`x_search`/`web_search`/`web_extract`), so impact is altered read-only search until a write surface exists | `pre_tool_call` directives aggregate before execution; one plugin can request approval while another modifies args, so approval prompt/reason can describe stale input (related issue #134849 closed unfixed) | PR #121005 `fix: bind plugin approval to final tool arguments` — open, not merged; last updated 2026-12-04 | Merge of a PR exposing final-args binding to plugins/approval gates; xbot then adds a contract adapter and flips from unverified | Default `warn`: canonical JSON SHA-256 at `pre_tool_call` → approval gate → post-tool re-hash; mismatch records `tool_args_mismatch`, marks broker `dispatch_failed`, withholds result when xbot hooks run, audits, and `xbot_doctor` warns (`best_effort_not_verified`). `strict` blocks gated calls in `pre_tool_call` before approval token creation (`args_integrity_guard_unverified`). Read-only allowlist + dedicated X profile. | Hermes upstream maintainers; xbot maintainer/operator |
| **Post-approval `modify` / mutable callback args:** another `pre_tool_call` callback changes args after approving callback evaluated them (including in-place mutation) | Same gated-call blast radius; in-process plugin boundary only, not OS boundary | `approve` + `modify` can approve the original message/rule key then dispatch modified args; callbacks share mutable argument objects (PR explicitly excludes later middleware rewrites) | PR #151697 `fix(plugins): reject approvals for modified hook arguments` — open, not merged; last updated 2026-11-09 | Merge of #151697 or a combined final-args contract exposing `PLUGIN_APPROVAL_ARGUMENTS_FINAL`/modify rejection; xbot then detects the contract | Same `warn` post-tool hash check/withholding/audit and `strict` pre-gate refusal; avoid argument-modifying hooks/middleware and keep the X profile minimal | Hermes upstream maintainers; xbot maintainer/operator |
| **Pre-dispatch enforcement bypass:** `pre_tool_call` can be skipped or bypassed by direct registry dispatch; no host-level enforcement point | Potential altered/unauthorized tool dispatch outside the normal hook path; xbot public surface remains read-only allowlisted | `pre_tool_call` is skipped via `skip_pre_tool_call_hook=True` and bypassed by direct `registry.dispatch()` callers; PR adds `ToolRegistry.set_enforcement_fn(fn)` inside `dispatch()` with an `EnforcementDenied` contract (known gap: tools intercepted before registry) | PR #32719 `feat(tools): add pre-dispatch enforcement hook to ToolRegistry` — open, not merged (`needs-decision`, P3); last updated 2026-09-12 | Merge of a registry pre-dispatch enforcement primitive; xbot must bind the approved hash to its denial decision | Keep default `warn` containment and `strict` pre-gate block; no private registry introspection; read-only tools only; doctor reports `unavailable`/not verified | Hermes upstream maintainers; xbot maintainer/operator |
| **Notice-safety / operator-detail leak:** first-contact home-channel setup notice (`/sethome`, cron/cross-platform details) or model-config/group notices reach public users or multi-user group chats | Public contacts/groups see operator infrastructure concepts and admin commands; relevant to any public X gateway deployment | `gateway/run_turn.py` sends "No home channel is set..." to every new contact when no home channel is configured; group first activation can also deliver home-channel/model-config notices | Issue #117800 open; PRs #117811 (explicit `allow_admin_from` gating), #85727 (skip home prompt for unsupported plugins), #85832 (keep operator notices out of groups) open/unmerged; earlier #117858 and #127397 closed unmerged | Merge of explicit admin-identity gating or suppression of unsupported/group notices; verify gateway notice delivery in the xbot X profile | Use a dedicated minimal X profile; configure an explicit home channel and scoped operator/admin policy so setup notices suppress/route to the operator; keep public chat notices off; monitor gateway logs; never copy setup/admin instructions into xbot prompts or tool results | Hermes gateway maintainers; xbot operator/maintainer |

Adjacent upstream work checked 2026-12-16 (open, not merged): PRs #156631
(interim delivery metadata), #170193 (warning-policy bypass hardening), and
#161638 (terminal notices out of prompt queue). None gate recipient identity;
no Hermes fork or speculative code is added before a contract lands.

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
context-only fetches, doctor/whoami/mentions, and local-only discovery
meta-tools (only when the session catalog is verified free of hosted connector
access; blocked fail-closed otherwise) create no approval request. Explicitly opt-in operator-configuration paths that bypass a
second approval by design — allowlisted own-thread/quote mention replies,
`xbot_like` `auto` with dual-source `XBOT_ALLOW_LIKES=1`,
`xbot_like(action="undo")` within the undo window, and `xbot_post_original`
with dual-source `XBOT_ALLOW_ORIGINALS=1` plus interval/daily/content/duplicate
checks — are documented in ADR-0001, README, and SECURITY.md.

## Known limits and residual host assumptions

- `x_search`, `web_search`, and `web_extract` require Hermes-configured
  credentials/backends and deployment egress; see the README
  [Provider prerequisites and egress](../README.md#provider-prerequisites-and-egress-x_search-web_search-and-web_extract)
  checklist. `xbot_doctor` does not verify reachability or provider presence.
  Self-hosted extraction is not automatically network-isolated: keep Hermes
  URL/SSRF checks enabled and ensure the extractor cannot reach unintended
  private services.
- No shell/files/MCP/browser/write tools are exposed to the public X session by
  this feature.
- Another `pre_tool_call` plugin returning `modify` (or middleware) can change
  arguments after the pre-hook approval and before handler dispatch; under
  default `warn`, xbot detects and withholds after execution (only when its own
  hooks run; best-effort, not verified), not before; `strict` blocks gated calls
  before approval while the guard is unverified. `xbot_doctor` readiness is
  best-effort visibility only, upstream Hermes guard PRs
  #121005/#151697/#32719 remain open/unmerged, and operators should keep a
  dedicated X profile and not install modifying pre-tool hooks unless reviewed
  ([#19](https://github.com/bebopsam/xbot/issues/19)).
- The hook and output-wrapper seams are first-string/fail-open in Hermes; if
  another plugin wraps results first, xbot's wrapper can be bypassed. Keep the
  plugin set minimal for the X profile.
- `plugins.isolation: host` is unsupported: hooks in the host cannot see the
  gateway approval queues/notifier and fail closed (all X tools blocked).
- Live verification still depends on a healthy Matrix/Telegram adapter and
  Hermes gateway; delivery failure/timeout is terminal and fails closed.
- Prompt-level public-setting/grounding/thread/anti-sycophancy rules cannot
  deterministically prove a model's free-text truthfulness or tone. Keep the
  deterministic controls (allowlist, approval, tool allowlist, redaction,
  bounding, sanitization, length cap) as the security boundary, and review the
  gateway model/persona choice.
- `platform_hints.x.replace` in Hermes config overrides the plugin platform
  hint; prefer `platform_hints.x.append`. The adapter still injects the
  per-mention `channel_context` public-reply reminder, with untrusted
  thread/quoted/media text wrapped in escaped `<untrusted_tweet_data>` tags
  outside that trusted reminder/length rule.
- An unset `platform_toolsets.x` is not an empty toolset: Hermes resolves the
  core `hermes-x` bundle, and Hermes auto-enables plugin toolsets missing from
  `known_plugin_toolsets.x`. Operators must set `platform_toolsets.x: []` plus
  `known_plugin_toolsets.x` explicitly for the default-off X session and set
  toolset names plus `no_mcp` explicitly to opt in.

## Verification

- Offline tests cover default off, non-X isolation, tool allowlist (including
  blocked shell/file/browser/MCP/HTTP/write/xbot tools), schema validation,
  mode/chat/session binding, one-shot approve/deny/expiry/forgery, kill-switch
  revalidation, broker expiry sweep, result redaction/truncation/withholding
  (including a positive matching-approval execution control), sequential
  search → extract → lookup calls each with separate approval,
  unavailable/rate-limited error wrapping and terminal status, context
  precedence/eviction/controller isolation, Telegram prompt bounding,
  hook-registration refusal, preserved final-only public-send suppression,
  self-mention rejection, delimiter-injection escaping in live channel context,
  discovery meta-tool blocking when fake connector/manage_connections tool defs
  are in scope or the catalog cannot be verified, prompt-level
  public-setting/grounding/thread/anti-sycophancy rules across adapter hint,
  channel context, worker default prompt, and custom `XBOT_SYSTEM_PROMPT`, and
  readiness diagnostics (`clean`, exact-owner/case-variant/duplicate handling,
  unsafe/bidi/zero-width label omission, length and name-cap boundaries, settings
  and config-failure modes, missing xbot, unavailable/failed/invalid inventories,
  mode off, and doctor embedding/fallback with `upstream_guard=unavailable` and
  `post_tool_mismatch_containment=best_effort_not_verified`, plus guard-policy
  config/validation, strict pre-gate blocking with audit reason
  `args_integrity_guard_unverified`, warn behavior preservation, truthful
  `detect_args_binding_guard()` (`unavailable`, documented-API only, no private
  introspection), and doctor `guard_policy`/`args_binding_guard`/warning without
  secrets). Live verification requires an opted-in X profile with Hermes
  >=0.23.5 and a Matrix/Telegram approval target, plus a `xbot_doctor` readiness
  check acknowledging it is best-effort hook visibility, not pre-execution
  prevention.
