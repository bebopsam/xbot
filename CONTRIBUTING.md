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
python3 xbot_approval.py list       # optional approval CLI (same broker; default off)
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
| Approval broker, config, state machine, coordinator | `xbot_approvals.py` |
| Approval Matrix/Telegram hooks and live adapter delivery | `xbot_approval_transport.py` |
| Approval CLI (same broker contract) | `xbot_approval.py` |
| Design record / approval ADR | `docs/adr-0001-mention-approval-flow.md` |
| Cursor, dedupe, counters | `xbot_state.py` |
| Bundled Hermes skill | `skills/operate/SKILL.md` |

## Changing behavior safely

- **New trigger:** turn its payload into the normalized event shape and call `xbot_events.handle_event`. Do not reimplement the gates; three copies is how they drift.
- **New gate:** wire it into `is_actionable`/`handle_event` and, where it applies, `xbot_worker.run_once`. Add a test that fails when the gate is removed — a one-line mutation on a copy is enough to prove it.
- **New tool:** register it in `xbot_tools.py`, add it to `provides_tools` in `plugin.yaml`, and extend the registration test.
- **Approval changes:** keep Hermes core untouched; use guarded public plugin seams (`register_hook`, `register_platform_handler`) and fail closed when a seam or live adapter is unavailable. Add tests for forged/wrong-operator decisions, expiry/replay/races, delivery failure, and post-approval gate failures when applicable.
- **New setting:** read it from the environment at call time, document it in `.env.example`, and never give it a secret default.
- **New approval channel:** route prompts and decisions through `xbot_approvals` and the same exact-identity broker contract; do not instantiate a second Matrix/Telegram client, add public ingress, or dispatch without the post-approval gate re-check and atomic claim. Keep the X adapter's public `send()` guard and never send approval prompts/decisions to X. Update the ADR if the state machine or trust boundaries change.

## Tests

- `unittest` only; run everything with `./run_tests.sh`.
- Test gates, parsing, signing, and cost math — not wiring you just wrote.
- Tests must be deterministic, offline, and independent of each other.
- Never use real tokens in tests: point `XBOT_TOKEN_FILE` at a temporary directory.

## Style

- Small modules, explicit names, comments that explain *why*.
- Type hints where they clarify; plain functions where classes would add nothing.
- Prefer deleting code to abstracting it.

## Commits and pull requests

- One idea per commit, message `type(scope): summary` (for example `fix(events): enforce daily ceiling`).
- Describe the behavior change and how you verified it.
- Gate changes need a test that would fail without the change.

## Review bar

A change is ready when: no new dependencies, no hidden network calls, no gate bypasses, docs updated, and the tests above pass.

## Security

Do not report vulnerabilities here. See `SECURITY.md` for the private channel.
