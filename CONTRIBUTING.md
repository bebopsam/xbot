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
| Tool registration and handlers | `__init__.py` |
| Manifest | `plugin.yaml` |
| X API client (OAuth 2.0 preferred) | `xbot_xapi.py` |
| OAuth 2.0 token store and refresh | `xbot_oauth2.py` |
| PKCE login for the bot account | `xbot_auth.py` |
| Mention polling cycle | `xbot_worker.py` |
| Gated original posts | `xbot_original.py` |
| Event normalization and gates | `xbot_events.py` |
| Stream and webhook triggers | `xbot_stream.py`, `xbot_webhook.py` |
| Activity subscriptions and webhook registration | `xbot_activity.py` |
| Cursor, dedupe, counters | `xbot_state.py` |
| Profile-aware opt-in settings | `xbot_settings.py` |
| Approval broker + CLI | `xbot_approval.py` |
| Gateway approval delivery/handlers/dispatch | `xbot_approval_gateway.py` |
| Reaction rubric/policy/likes | `xbot_reactions.py`, `reaction_rubric.yaml` |
| Design/ADR | `docs/ADR-0001-approvals-and-reactions.md` |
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

Never paste `.env`, `oauth2.json`, `state.json`, API keys, cookies, or other secrets into
an issue. Do not report security vulnerabilities in public issues; follow `SECURITY.md`
for private vulnerability reporting.

### Issue triage labels

Every open issue must carry:

- **Exactly one priority label:**
  - `priority: high` — compliance, security, safety-boundary, or prerequisite work that must be scheduled next.
  - `priority: medium` — important improvement with a workaround; schedule after high-priority work.
  - `priority: low` — nice-to-have or future maintenance; may be deferred.
- **Exactly one blocking status:**
  - `blocking` — blocks a release, safety boundary, another issue/PR, or safe operation until resolved.
  - `non-blocking` — does not block other work or safe operation; can be scheduled independently.

Add the optional `blocked` label when the issue cannot proceed until an external dependency, upstream fix, policy decision, or date resolves. Name the blocker and the unblock condition in the issue comment; `blocked` is orthogonal to `blocking` (an issue can be both `blocking` and `blocked`).

Apply or update these labels when opening, triaging, or closing issues, and reflect priority and blocking status in triage comments.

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

- Bump `version` in `plugin.yaml` (SemVer, for example `0.5.17`) in the release PR.
- After squash-merge to `main`, the `release` job in `.github/workflows/ci.yml` runs
  only when `test` and `package` pass. It validates `plugin.yaml`, skips if tag
  `v<version>` already exists, then builds `xbot-<version>.tar.gz` plus
  `xbot-<version>.tar.gz.sha256` and creates the GitHub Release `v<version>` with
  generated notes.
- Release jobs never commit or edit files; a main commit that does not bump the
  version is a no-op. Deploying the release to a live cell remains a separate,
  explicit operator step.

## Review bar

A change is ready when: no new dependencies, no hidden network calls, no gate bypasses,
docs updated, and the tests above pass.

## Security

Do not report vulnerabilities here. See `SECURITY.md` for the private channel.
