# pgwire TLS and per-tenant auth

From the 2026-12 security review. **Track A (TLS) is implemented in this PR; Track B is deferred.**

## Problem
The pgwire server (`src/server/mod.rs`) binds `0.0.0.0:5432` with **no TLS** and a **single shared
cleartext-password superuser** (`AuthConfig`). HAProxy publishes 5432 in `mode tcp` with no TLS and
no IP allowlist (`deploy/`). So the one credential and all tenant data cross the wire in cleartext,
and TimeFusion has no tenant identity of its own — monoscope's `scopeUserSql` lexer is the only
tenant boundary (hardened app-side in monoscope PRs #1170 and timefusion #502/#503/#504).

## Track A — transport (implemented here)
In-process TLS on the pgwire listener, opt-in and off by default:

- Two new config values, `PGWIRE_TLS_CERT_PATH` + `PGWIRE_TLS_KEY_PATH` (PEM cert + PKCS#8 key).
  Both unset ⇒ unchanged (plaintext behind the trusted network). Both set ⇒ TimeFusion terminates
  TLS itself and honours `SSLRequest` in production, not only in tests.
- **Fail-fast, no silent downgrade.** `datafusion-postgres` only `warn!`s and falls back to
  cleartext if a cert/key fails to load — a misconfigured pair would run production unencrypted
  while looking configured. `validate_pgwire_tls` (in `main`) builds the TLS acceptor exactly as
  the server will, up front, so a missing / empty / non-PEM / mismatched pair **aborts startup**.
  Setting only one of the two paths also aborts.

Remaining ops (independent of this code, not blocking):
- Keep 5432 off the public internet (firewall / the Cloudflare Access TCP route already used by CI).
  The review could not verify the prod firewall from the repo — it is a CapRover env fact to confirm.
- Terminating TLS at HAProxy (`mode tcp` + `ssl`) instead of, or in addition to, in-process remains
  an option; the in-process path needs no HAProxy change.

## Track B — per-tenant identity (deferred)
Moving from one shared superuser to per-tenant pgwire roles with server-side `project_id`
enforcement — making the app lexer defence-in-depth rather than the sole boundary — is **out of
scope for now**. TimeFusion stays trusted-network-only with the application as the tenant boundary.
It is a large change (auth + scan/dml guards, connection-pooling and migration implications) and
should be staged behind a flag in its own PR if revisited.
