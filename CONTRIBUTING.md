# Contributing to xbot

xbot is small and safety-critical. The bar is simple: keep it that way.

## Ground rules

- **Official X API only.** No scraping, no browser automation, no reverse-engineered endpoints.
- **Standard library only.** Adding a dependency needs a strong reason; the point is a plugin you can audit.
- **Python 3.11+** (the version Hermes Agent requires).
- **Writes fail closed.** Never add a path that can post without the gates.
- **No secrets anywhere but `~/.hermes/.env`.** Not in tests, issues, commits, or example config.

## Local setup

```bash
git clone <repo> xbot
cd xbot
./run_tests.sh                      # offline test suite, no network, no credentials
python3 showcase.py                 # offline demo of all tools
hermes plugins doctor .             # manifest, import, registration
hermes plugins validate .           # catalog admission gate
```

Nothing in the test suite touches the network or needs real credentials. Keep it that way.

## Where things live

| Area | File |
|---|---|
| Plugin entrypoint and hook/platform registration | `__init__.py`, `adapter.py` |
| Client tool registration and handlers | `xbot_tools.py` |
| Manifest | `plugin.yaml` |
| X API client (OAuth 2.0 preferred) | `xbot_xapi.py` |
| OAuth 2.0 token store and refresh | `xbot_oauth2.py` |
| PKCE login for the bot account | `xbot_auth.py` |
| Mention polling cycle | `xbot_worker.py` |
| Gated original posts | `xbot_original.py` |
| Original-post provenance validation/store/context helper | `xbot_provenance.py` |
| Event normalization, allowlist, summon preflight, and dispatch | `xbot_events.py`, `xbot_allowlist.py`, `xbot_summon.py`, `xbot_dispatch.py` |
| Durable ingress queue, admission seam, rate limits, and outbound actions | `xbot_ingress.py`, `xbot_admission.py`, `xbot_rate_limit.py`, `xbot_outbound.py` |
| Quoted-post resolver, runtime snapshot, and optional moderation | `xbot_quoted.py`, `xbot_runtime.py`, `xbot_moderation.py` |
| Author identity classification and trusted metadata block | `xbot_identity.py` |
| Stream and webhook triggers | `xbot_stream.py`, `xbot_webhook.py` |
| Activity subscriptions and webhook registration | `xbot_activity.py` |
| Canonical SQLite store, leases, counters, originals, migration/backup | `xbot_store.py` |
| Legacy state path helpers (migration/export only) | `xbot_state.py` |
| Profile-aware opt-in settings | `xbot_settings.py` |
| Opt-out keywords, suppression ledger, CLI | `xbot_optout.py` |
| Approval broker + CLI | `xbot_approval.py` |
| Gateway approval delivery/handlers/dispatch | `xbot_approval_gateway.py` |
| Reaction rubric/policy/likes | `xbot_reactions.py`, `reaction_rubric.yaml` |
| Per-tool-call approval + untrusted output containment | `xbot_tool_approval.py` |
| Operator-directed replies + overrides | `xbot_operator_reply.py` |
| Safe media URL/fetch helper | `xbot_media.py` |
| X reply-length prompt + `transform_llm_output` hook | `xbot_reply_length.py` |
| Confirmed mention-reply operator notices | `xbot_reply_notice.py` |
| Design/ADR | `docs/ADR-0001-approvals-and-reactions.md` through `docs/ADR-0005-reply-hygiene.md` |
| Bundled Hermes skill | `skills/operate/SKILL.md` |

## Changing behavior safely

- **New trigger:** turn its payload into the normalized event shape and call `xbot_events.handle_event`. Do not reimplement the gates; three copies is how they drift.
- **New gate:** wire it into `is_actionable`/`handle_event` and, where it applies, `xbot_worker.run_once`. Add a test that fails when the gate is removed — a one-line mutation on a copy is enough to prove it.
- **New tool:** register it in `xbot_tools.py`, add it to `provides_tools` in `plugin.yaml`, and extend the registration test.
- **New hook:** register it in `__init__.py` and add it to `provides_hooks` in `plugin.yaml`; `hermes plugins validate .` checks that declared and registered hooks match.
- **New setting:** read it from the environment at call time, document it in `.env.example`, and never give it a secret default.

## Tests

- `unittest` only; run everything with `./run_tests.sh`.
- Test gates, parsing, signing, and cost math — not wiring you just wrote.
- Tests must be deterministic, offline, and independent of each other.
- Never use real tokens in tests: point `XBOT_TOKEN_FILE` at a temporary directory.

## Style

- Small modules, explicit names, comments that explain *why*.
- Type hints where they clarify; plain functions where classes would add nothing.
- Prefer deleting code to abstracting it.

## Issues

Search existing issues before opening a new one. Use an issue for a reproducible bug,
a documentation gap, or a concrete feature proposal.

Bug reports should include:

- xbot version from `plugin.yaml` and the Hermes Agent version
- Operating system and Python version
- Configured trigger mode (`poll` or `stream`) and relevant non-secret settings
- Minimal reproduction steps, expected behavior, and actual behavior
- Relevant log excerpts with tokens, handles, and personal data redacted

Feature proposals should describe the workflow or problem, the proposed behavior, and
how it fits the safety model (official X API only, allowlist, dry-run, caps, and owner
thread/quote gates).

Owner-thread/approval changes must preserve the documented policy: allowlisted
operator replies in bot-rooted owner threads follow the direct path only under exact
bot identity verification (`XBOT_USER_ID` plus consistent `XBOT_BOT_USERNAME` when
set; username-only/conflicting identity fails closed) with loop protections intact;
non-allowlisted bot-rooted mentions use `approval_reason=non_allowlisted_mention`
with no override scope or third-party label; true third-party roots keep the
one-shot `third_party_thread_override` scope; adapter poll/stream suppress
contradictory `xbot skip` lines for pending/active approvals (creation logs
`xbot approval pending`; duplicate pending/active logs neither new pending nor
skip; terminal skips still log; standalone worker/event paths record without
adapter skip logs); legacy bot-rooted third-party-scope rows remain safely
dispatchable.

Never paste `.env`, `oauth2.json`, `xbot.sqlite3`, legacy `state.json`, API keys, cookies, or other secrets into
an issue. Do not report security vulnerabilities in public issues; follow `SECURITY.md`
for private vulnerability reporting.

### Issue triage labels

Every open issue must carry exactly one priority label (`p0`–`p3`) and exactly one blocking status (`blocking` or `non-blocking`). Add the optional orthogonal `blocked` label when waiting on an external dependency, upstream fix, policy decision, or date; name the blocker and unblock condition in the issue comment.

**Priority labels:**

| Label | Meaning | When to use |
|---|---|---|
| `p0` | Critical / immediate | Active security, safety, or compliance incident; live outage; or a release/operation blocker that must be fixed before anything else |
| `p1` | High | Required before dependent work or the next scheduled milestone; important bug or prerequisite |
| `p2` | Medium | Important improvement or defect with an existing workaround; schedule after `p1` |
| `p3` | Low | Nice-to-have, cleanup, documentation polish, or future maintenance; may be deferred |

**Blocking status:**

| Label | Meaning |
|---|---|
| `blocking` | Blocks a release, safety boundary, another issue/PR, or safe operation until resolved |
| `non-blocking` | Does not block other work or safe operation; can be scheduled independently |

**Working matrix:**

| | `blocking` | `non-blocking` |
|---|---|---|
| `p0` | Security/safety/compliance or release/operation blocker; act immediately | Critical risk or prerequisite that should be scheduled next |
| `p1` | Important prerequisite blocking a workflow or dependent PR; schedule next | High-value follow-up; schedule next |
| `p2` | Significant defect blocking a workflow; fix before dependent release | Important improvement with a workaround |
| `p3` | Rare; only when a low-priority chore blocks a specific task | Nice-to-have, cleanup, or future maintenance |

`blocked` is orthogonal to both labels: an issue can be `p0` + `blocking` + `blocked` while waiting on an upstream fix, or `p2` + `non-blocking` + `blocked` while waiting on a policy decision. Always state the blocker and the condition that unblocks the issue.

Apply or update these labels when opening, triaging, or closing issues, and reflect priority and blocking status in triage comments. The canonical label set uses lowercase `p0`, `p1`, `p2`, `p3` (legacy `priority: *` labels are retired).

## Pull requests

- Work on a topic branch and open a pull request; never commit directly to `main`, push
  to `main`, or merge your own PR immediately. Wait for review and approval before
  merging.
- Keep each PR focused on one idea. Put docs and version bumps in separate commits from
  behavior changes.
- Use a conventional commit message, `type(scope): summary` (for example
  `fix(events): enforce daily ceiling`), with an imperative, lowercase summary under
  about 72 characters.
- Describe the behavior change, link the related issue when there is one, and summarize
  how you verified it. Include the commands you ran and their results.
- Gate changes need a test that fails when the guard is removed — a one-line mutation on
  a copy is enough to prove it. Tests must be deterministic, offline, and independent.
- Update `README.md`, `.env.example`, and `skills/operate/SKILL.md` when behavior, settings,
  or safety rules change. Update `SECURITY.md` when the threat model changes.
- Never include credentials, tokens, real account IDs, state files, `.env` files, or
  generated caches in a PR. Point `XBOT_TOKEN_FILE` at a temporary directory in tests.
- A PR is ready when: no new dependencies, no hidden network calls, no gate bypasses,
  docs updated, `./run_tests.sh` passes, and `hermes plugins doctor .` and
  `hermes plugins validate .` pass.

## Releases

- Bump `version` in `plugin.yaml` (SemVer, for example `0.6.6`) in the release PR.
- After squash-merge to `main`, the `release` job in `.github/workflows/ci.yml` runs
  only when `test` and `package` pass. It validates `plugin.yaml`, skips if tag
  `v<version>` already exists, then builds `xbot-<version>.tar.gz` plus
  `xbot-<version>.tar.gz.sha256` and creates the GitHub Release `v<version>` with
  generated notes.
- Release jobs never commit or edit files; a main commit that does not bump the
  version is a no-op. Deploying the release to a live instance remains a
  separate, explicit operator step.

## Review bar

A change is ready when: no new dependencies, no hidden network calls, no gate bypasses,
docs updated, and the tests above pass.

## Security

Do not report vulnerabilities here. See `SECURITY.md` for the private channel.
