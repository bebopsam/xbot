# OpenHands loop canary (2026-12-20)

Do not merge; this is a non-production automation canary.

- Tracking issue: bebopsam/xbot#147
- Purpose: verify the isolated OpenHands factory loop end to end after the
  pipeline moved onto the new per-owner rootless container stack.
- Stages under test:
  1. spec authored (`## Implementation Spec` comment on the issue)
  2. human `spec: approved`
  3. `factory-triage`
  4. draft pull request
  5. human `factory: revise`
- Scope: this file only. No runtime module, test, manifest, environment file,
  or agent policy file is touched, and no live X post, like, release, or
  deploy is implied by this file.

Generated: 20261220T120241Z
Revision canary: verified on 2026-12-20.
