# OpenHands loop canary

This file is a docs-only canary for the bebopsam delivery automation.

It verifies the human-gated OpenHands loop against this repository:

`spec authored` → `spec: approved` → `factory-triage` → `draft PR`

- Tracking issue: bebopsam/xbot#145
- Scope of the canary: this file only. No code, tests, configuration, credentials, or
  agent policy files were modified.
- The loop was exercised in dry-run/draft form. No live X post, like, release, or deploy
  is implied by this file.
- The same loop was also verified through a `factory: revise` pass: that pass added a
  commit to this same draft PR on its existing branch (`factory/issue-145`) instead of
  opening a new pull request, and merged nothing.
