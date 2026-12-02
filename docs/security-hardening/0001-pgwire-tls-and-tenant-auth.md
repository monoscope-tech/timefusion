# Proposal: TLS and per-tenant auth for the pgwire listener

Status: **draft — needs decision.** From the 2026-12 security review.

## Problem
The pgwire server (`src/server/mod.rs`) binds `0.0.0.0:5432` with **no TLS** and a **single shared
cleartext-password superuser** (`AuthConfig`). HAProxy publishes 5432 in `mode tcp` with no TLS and
no IP allowlist (`deploy/`). So the one credential and all tenant data cross the wire in cleartext,
and TimeFusion has no tenant identity of its own — monoscope's `scopeUserSql` lexer is the only
tenant boundary (hardened app-side in monoscope PRs #1170 and timefusion #502/#503/#504).

## Proposed change (two independent tracks)
**A. Transport (mostly deployment, some code):**
- Terminate TLS at HAProxy (`mode tcp` + `ssl`), or add rustls to the pgwire `ServerOptions`
  (`src/main.rs`) so SSLRequest is honoured in production, not only in tests.
- Keep 5432 off the public internet (firewall / Cloudflare Access TCP route already exists for CI).

**B. Per-tenant identity (code):**
- Move from one shared superuser to per-tenant pgwire roles (user = project, password in the config
  DB), and enforce `project_id` server-side on every statement for non-superuser roles, so the app
  lexer is defence-in-depth rather than the sole boundary. This is a substantial change to
  `CleartextPasswordAuthStartupHandler` + the scan/dml guards.

## Decisions needed
- **Track A:** TLS at HAProxy (ops-only, fastest) vs rustls in-process (code)? Confirm 5432 is
  firewalled in prod (the review could not verify this from the repo — it's a CapRover env fact).
- **Track B:** is per-tenant server-side enforcement in scope, or do we keep the app as the tenant
  boundary and treat TF as trusted-network-only? This decides whether the shared-superuser model stays.

## Risk / rollout
Track A (TLS) is low-risk and high-value; it can ship independently. Track B is a large change with
connection-pooling and migration implications and should be staged behind a flag.
