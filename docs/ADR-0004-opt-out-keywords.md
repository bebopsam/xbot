# ADR-0004: automatic opt-out keyword detection and suppression ledger

Status: accepted (2026-12-15)
Scope: xbot Hermes plugin, reply paths (worker, events, adapter, approval broker,
operator direct replies, diagnostics)
Related: [ADR-0001](ADR-0001-approvals-and-reactions.md), issue #16

## Context

Allowlist removal is an operator control, but public replies need a deterministic,
auditable way to honor a direct "stop" / "do not reply" request from a mention
author and permanently suppress that author across every reply path. This must
not let untrusted tweet text or model output alter gates, must stay separate from
the reaction/like opt-out controls, and must fail closed on bad configuration or
ledger/state failures.

## Decision

### Configuration (process environment only)

`XBOT_OPTOUT_KEYWORDS` is read only from the process environment at call time
(`os.environ`, or an explicitly injected mapping in tests). It is never read
from `.env`, Hermes profile settings, state files, or the ledger, and it is not
added to `xbot_settings.CONFIG_KEYS` or `plugin.yaml` `config_schema`. An
`.env` file may only be a deployment-time mechanism that a launcher, sandbox,
or systemd injects into the process environment; the plugin runtime itself does
not read it for this setting.

Parsing rules:

- Comma-separated phrases; reject forbidden control/format characters on each
  raw entry before trimming (so edge U+2028/U+2029/U+000B/U+000C cannot be
  stripped away into a valid phrase), trim each entry, ignore empty entries,
  dedupe after normalization.
- Normalize text: Unicode NFKC, casefold, collapse whitespace runs to one space,
  strip. Normalize a configured phrase the same way and additionally `lstrip('#')`.
- Bounds: at most 100 unique phrases (dedupe before the cap check), 128 characters
  per raw-trimmed and normalized phrase (including NFKC/casefold expansion),
  32768 raw environment characters.
- Unset, empty, whitespace-only, or commas-only disables the feature.
- Malformed control/NUL input, `#`-only phrases, or bound violations fail closed
  with a fixed redacted `config_error`; no raw input, keyword, or path is echoed
  and no ledger is created.

Matching is literal on normalized phrases using Unicode word-boundary checks:
the characters before/after a match must not be `\w` or a Unicode mark category
(M*) — combining marks continue a word even though Python's `\w` excludes them.
Accents are not folded. Punctuation, mentions, and hashtag `#` act as boundaries
(`stop`, `STOP!`, `stop.`, `#stop`, `@bot stop`, `stop\u00a0now`), while
`unstoppable`, `stops`, `stop_now`, `xstop`, `stopbot`, `stopé`, and
`stop\u0308` do not match. Only the direct mention text is evaluated;
parent/thread/quoted text is never scanned for opt-out keywords.

### Suppression ledger

SQLite at `<state_dir>/optout.sqlite3` (default `<profile home>/xbot`, file mode
600; newly created state directories use mode 700, while xbot does not tighten
an existing state directory — verify/restrict existing dirs; WAL best-effort,
5 s timeout/busy timeout, foreign keys on). Schema version is stored in
`PRAGMA user_version = 1`; a version > 1,
unknown/zero-version populated DB, empty/zero-byte file, or SQLite corruption
raises `OptOutLedgerError` and fails closed.

Tables:

- `optout_authors` — primary key `author_key` (normalized username lower/lstrip
  `@`, else `id:<author_id>`), `author_id`, `author_username`, first tweet/
  conversation ids, source keyword/tweet id, created timestamp, plus an
  `author_id` index. Permanent; never auto-pruned.
- `optout_events` — autoincrement `id`, nullable unique `tweet_id`,
  `conversation_id`, author fields, source keyword/tweet id, created timestamp,
  conversation/author indexes. Bounded to the newest 10000 rows (oldest pruned
  deterministically by id).
- `optout_audit` — autoincrement `id`, timestamp, action (`optout_keyword`,
  `optout_remove`), bounded/redacted actor/tweet/conversation/keyword fields and
  `safe_error` detail. Bounded to the newest 1000 rows.

The ledger is checked for missing vs inaccessible paths (EACCES/I/O or
unreadable/unwritable mode bits fail closed as `ledger_error`, never treated as
absent); `prepare()` verifies schema v1 and performs a rolled-back
same-value-header SQLite write probe so a read-only/unavailable ledger blocks
reply paths even when the mention text would not match. Suppression writes run
in `BEGIN IMMEDIATE`: insert the author record if absent
(cap 10000 — hitting the cap raises a ledger error and fails closed, never
allows or auto-prunes authors), `INSERT OR IGNORE` one event per tweet id so
duplicate tweets never duplicate events, prune events/audit, and append an
`optout_keyword` audit row with a bounded/redacted detail. A matched keyword
with no username/id still records tweet/conversation events when present.

Operator CLI (local only, no network, never in `xbot_tools`/`provides_tools` or
a public toolset):

```
python3 xbot_optout.py [--state-dir DIR] [--json] list [--limit N]
python3 xbot_optout.py [--state-dir DIR] [--json] remove <handle-or-author-id>
python3 xbot_optout.py [--state-dir DIR] [--json] remove --tweet ID
python3 xbot_optout.py [--state-dir DIR] [--json] remove --conversation ID
```

`list` is read-only, bounded to 1000 rows per section, and redacted. `remove`
deletes the selected author/tweet/conversation suppression transactionally,
audits, and prunes. Exit 0 on success, 1 on not found/error. There is no agent
tool to remove suppressions; only the local operator can remove them.

### Gate contract and ordering

`evaluate_suppression` returns a fixed-shape result with `blocked`,
`suppressed`, `code` (`keyword|author|tweet|conversation|config_error|
ledger_error|''`), fixed redacted `reason`, clipped/redacted `keyword`, and
fixed `error` code. Order:

1. Parse configuration; any error blocks as `config_error`.
2. If disabled, no existing ledger file, and no injected ledger, allow without
   creating a file. Otherwise open/verify/query the ledger; errors block as
   `ledger_error` and never allow.
3. Check author (by key or author_id), then tweet, then conversation.
4. If keyword checking is enabled and direct text matches, record suppression
   transactionally, then block. Recording failure or author cap blocks as
   `ledger_error`, never allows.

`record=False` (diagnostic preview) performs a side-effect-free equivalent of
the ledger preparation check: it validates an existing ledger's schema and file
writability, and when keywords are enabled checks that the state directory (or
nearest existing ancestor) is writable/creatable without creating or altering
anything. Permission, schema, corruption, or config failures block the preview
with the same `ledger_error`/`config_error` as the recording gate. All dry-run
and preview paths pass `record=False` (`worker` `collect_actionable`/`run_once`
when dry-run, `events` `approval_candidates`/`handle_event` when dry-run,
`adapter` dry-run `send`/poll/stream previews, `operator_reply` dry-run and
context-only target checks, and `xbot_process_event`), so previews never create
or mutate `optout.sqlite3`.

Every reply path wires the same fields (direct text, author username/id, tweet
id, conversation id):

- `xbot_worker`: `collect_actionable` checks before allowlist/owner/caps and
  records skips; `run_once` checks configuration before fetch/draft and checks
  each tweet before allowlist/approval and again before dry-run/post.
- `xbot_events`: `approval_candidates` skips suppressed mentions before owner/
  allowlist and creates no request; `handle_event` checks after state load and
  before `is_actionable`, and rechecks before posting.
- `xbot_approval.submit_reply_request`: last-line lazy check before creating a
  request; suppressed/config/ledger errors create no approval row.
- `adapter`: early config checks in poll/stream/approved dispatch; bounded
  in-memory direct mention context remembered by `_build_event`; checks in
  stream/poll dispatch before claim and in `send` before dry-run and again
  inside `_send_lock` before claim/post; approved dispatch rechecks after fetch
  and after the owner-thread check before claim.
- `xbot_operator_reply`: `_optout_target_rejection(check_keywords=False)`
  after `_validate_target` in both tool request and approved execution, including
  context-only calls; rechecks before request creation/claim/post; target tweet
  text is not keyword-scanned (operator-authored targets are not auto-suppressed
  by their own text).
- `xbot_tools`: `xbot_doctor` reports only enabled/phrase_count/config_error
  code and author/event counts (never keywords/secrets), exception-safe;
  `xbot_process_event` runs the opt-out gate with `record=False` as a
  side-effect-free preview (config/existing suppressions/keyword detection and
  ledger permission/schema checks without creating or altering the ledger) and
  reports suppressed with a redacted reason before any draft. Real reply paths
  still record permanently.

Opt-out only ever suppresses/denies; it never grants authority or bypasses any
existing gate. Like/reaction opt-outs (`XBOT_LIKE_OPTOUT_*`) and gates are
untouched.

## Consequences and limits

- Failure behavior is intentionally conservative: a corrupt/unwritable ledger
  or malformed keyword env blocks all applicable reply paths until fixed or
  removed, and operator removal is deliberately local CLI only.
- Direct mention text only means a keyword hidden in a parent/quoted post does
  not opt anyone out; the author's own direct mention must contain the phrase.
- Author records are permanent up to the hard cap; operators must remove them
  with the CLI when needed. Events/audit are bounded by deterministic oldest-row
  pruning.
- Author cap saturation is bounded by design: at 10,000 authors, a new author's
  keyword match raises `author_cap_reached`, rolls back the event/audit write,
  and blocks that interaction as a `ledger_error`. The new author is not
  recorded, so later non-matching mentions from that unrecorded author are not
  permanently suppressed; operators must remove existing author suppressions
  with the local CLI to make room. The runtime never allows the matched reply
  and never auto-prunes authors.
- Conversation suppression is global per `conversation_id` across authors: a
  matching direct mention records its conversation id, which suppresses later
  replies in that conversation for every author until the operator runs
  `python3 xbot_optout.py remove --conversation ID`. This is deny-only and
  operator-removable, but a participant in a conversation can suppress replies
  for the whole conversation; treat it as an accepted policy limit and review
  the ledger when diagnosing unexpected conversation-wide suppressions.
