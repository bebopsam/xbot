# Security policy

## Supported versions

| Version | Supported |
|---|---|
| 0.4.x | Yes |
| older | No — upgrade |

## Reporting a vulnerability

Use GitHub's private vulnerability reporting: **Security → Advisories → Report a vulnerability**. Do not open a public issue.

Include the version or commit, a reproduction, and the impact. Redact tokens, account ids, and anything from `~/.hermes/.env`.

You can expect an acknowledgement within 7 days and a fix or mitigation plan within 90. Disclosure is coordinated; tell us if you want credit.

## Threat model

What can go wrong, and what xbot does about it:

- **Credentials.** OAuth 2.0 client secrets are read from the environment at call time and never logged. User access and refresh tokens live in `~/.hermes/xbot/oauth2.json` (mode 600) unless overridden; refresh uses Basic auth at the token endpoint. The legacy OAuth 1.0a signer signs only `oauth_*` and query parameters; JSON bodies are not signed, which is correct for X API v2 posts.
- **Refresh token.** The refresh token is equivalent to posting power for the bot. Rotating it means revoking the app's access for that account and running `xbot_auth.py login` again. X allows one live grant per app and user, so a second login revokes the first.
- **Posting power.** A leaked token can post as the bot account. The gates limit abuse: dry run by default, allowlist, dedupe, and daily/per-user ceilings. An empty allowlist means nobody.
- **Webhook deliveries.** The CRC handshake and delivery signatures are HMAC-SHA256 and compared in constant time. The receiver binds `127.0.0.1` by default and answers 200 before processing, off-thread.
- **Untrusted input.** Mention text is passed to the model as data; the draft is then sanitized and length-capped. A model can still be manipulated, which is why the allowlist and caps exist — they bound who can be answered and how often.
- **State.** `~/.hermes/xbot/state.json` holds the cursor, replied ids, and counters. It contains no secrets.

## Out of scope

- Reply tone, quality, or offensiveness — that is the operator's model and allowlist choice.
- X account suspensions, API policy decisions, and API costs.
- Vulnerabilities in X, Hermes Agent, your model server, or your reverse proxy.
- Social engineering of the operator.

## Operator hardening checklist

- Use a dedicated bot account, labeled "Automated", with the operator disclosed in the bio.
- Create a separate X app with read + write permission; do not reuse your main account's app.
- Keep `~/.hermes/.env` and `~/.hermes/xbot/oauth2.json` at mode `600`. Rotate tokens if they were ever pasted into a chat or issue.
- Run the trigger processes as an unprivileged user; expose the webhook only through a TLS terminator.
- Start with dry run and a small allowlist. Read the previews before flipping `XBOT_DRY_RUN=0`.

## Safe harbor

Good-faith testing against your own instance is welcome. Do not test against other people's bots, accounts, or infrastructure.
