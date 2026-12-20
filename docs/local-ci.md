# Running CI on your own machine

Run checks locally before pushing. Use `make ci-signoff` to run the CI checks and publish passing results for GitHub to reuse.
The final status output shows which checks still need a remote run.

GitHub runs checks without matching attestations on standard GitHub-hosted runners.
Remote workflows use GitHub runners. Production builds and deployment can also run locally.

A signoff records passing checks for specific file contents. It does not bypass failed checks or approve different contents.
Repository push access identifies who can publish these records. A Git `Signed-off-by` trailer does not replace CI results.

## The short version

```bash
make ci-signoff     # checks, passing records, and a tested production image
make ci                      # everything CI runs
make ci CHECKS="fmt clippy"  # just these
make ci-status               # what CI would run right now, without running it
make ci-down                 # stop the MinIO service
```

`make prepush` is still the right thing for the fast inner loop. `make ci` is the
whole gate, and unlike `prepush` its results are **published**, so CI can reuse
them.

## Before pushing

1. Run `make ci-signoff`.
2. Read the final status output for checks that still need GitHub.
3. Commit the checked changes and push them.
4. In the PR description, record the local commands, results, and any checks left for GitHub.

If you edit check inputs after signoff, run signoff again. GitHub only reuses results with matching content fingerprints.
If local checks fail, fix the failure before pushing.
If services or tools are unavailable, record the missing checks and let GitHub run them.

`CHECKS="..."` limits the local run. The final output still covers every check.
`CI_NO_ATTEST=true` prevents publication. Without published results, GitHub must repeat the checks.
If publication fails, the final output shows that GitHub still needs those results.

## How it works

`ci/checks.tsv` is the one definition of what CI is; both `.github/workflows/ci.yml`
and `make ci` read it. Each check declares:

- **inputs** — the paths whose content the result depends on. Every check also
  implicitly depends on `ci/checks.tsv`, `ci/compose.yml`, `scripts/ci/`, and
  `ci.yml`, so changing what a check *does* invalidates it everywhere.
- **requires** — the capabilities the environment must have for the result to
  mean anything (`rust`, `protoc`, `nextest`, `minio`, `docker`).

A check's **fingerprint** is a SHA-256 over the git blob hashes of its inputs. It
is computed from the *working* tree, not from `HEAD`, so you can run `make ci`
before committing and the attestation still matches the commit you make from it.

A passing check is published as an empty commit at

```
refs/ci-attest/v1/<check>/<fingerprint>/<platform>/<capabilities>/<date>
```

Everything the gate needs is in the ref name, so deciding costs one `ls-remote`
and no object fetches. They are not branches or tags, so they never appear in
either list and a normal `git fetch` ignores them.

The gate reuses an attestation only when the fingerprints match **and** the
recorded capabilities are a superset of what the check requires — an environment
that lacked MinIO can never satisfy a check that needs it.

Attestations are ordinary pushed refs, so producing one requires push access.
Fork PRs can't create them, and can't be affected by them.

## Why this is unusually faithful here

`rust-toolchain.toml` pins the channel and components, and `ci.yml` installs
exactly that. So `cargo` on your machine **is** the compiler CI uses — there is
no container to reproduce. That is why `make ci` runs the checks natively and
only supplies the one thing CI starts by hand: MinIO, from the same pinned image
with the same buckets (`ci/compose.yml`).

The lint definition lives in the `cargo lint` alias in `.cargo/config.toml`, so
the workflow, the autofix job and `make ci` all invoke the identical flags. There
is no second copy to drift.

Two differences worth knowing:

- **CI splits `test` across two runners** with `--partition hash:N/2`, purely for
  wall-clock. Locally you get the whole suite. A partitioned run proves only its
  slice, so CI records the check once, from a job that runs only after **both**
  shards are green — a half-passing run can never let a later run skip the suite.
- **`e2e` on GitHub starts a MinIO container per test** via testcontainers, so
  it needs Docker. It runs at two threads everywhere: locally, against the
  shared MinIO, four or more threads made different tests fail on each run.

## Where the time goes, and what keeps it short

Every run appends each check's wall time to `.ci/timings.tsv`, and nextest
writes per-test durations to `target/nextest/ci/junit.xml`. Read those before
guessing. What they showed on 2026-09-29 (a 65-minute signoff) and what fixed it:

- **Unoptimized dependencies.** The long suite tests are single-threaded
  DataFusion/Delta planning; in debug builds of those crates one fixture took
  172s. `[profile.dev.package."*"] opt-level = 1` makes it 46s. This crate
  stays unoptimized, so its edit-compile loop is unchanged; debug assertions
  stay on everywhere.
- **A two-slot test group** held the ~40 `rollup_noop_skip_tests` fixtures to
  two at a time: a 28-minute tail with 16 cores idle. They are now
  `priority = 100` (with `dedup_compaction`), so the longest start first.
- **The same crate compiled four ways.** `e2e` recompiled the crate with its
  feature, and pg-smoke's `cargo build` recompiled most dependencies, because
  dev-dependencies change tokio's features. Every check that builds now uses
  one feature set (`BUILD` in `ci.sh`), and pg-smoke runs the server binary the
  test build produced.
- **Cold worktrees.** sccache cannot share dependencies across worktrees:
  proc-macro dylibs are uncacheable and build-script `OUT_DIR`s are per target
  dir, so the misses cascade to nearly every crate. `make ci` first runs
  `scripts/ci/warm_target.py`, which clones an idle sibling worktree's
  `target/debug` copy-on-write (seconds, no disk) when this one has none, and
  otherwise merges in the dependencies an identically configured sibling
  (same `Cargo.lock` and `Cargo.toml`) already built. So a lock or profile
  change is compiled by the first worktree and copied by the rest. Run
  `make warm` before your first build in a worktree to get the same.
- **`CARGO_INCREMENTAL=0`.** sccache rejects only `=1`; leave the variable
  unset and cargo builds just this crate incrementally, which sccache passes
  through. A one-line change then rebuilds in ~40s instead of ~3 minutes.
  `ci.sh` no longer forces it locally, since switching modes rebuilds the
  whole crate.

## PostgreSQL smoke networking

The PostgreSQL 18 client runs in Docker against the local native server.
It uses `host.docker.internal` with Docker’s `host-gateway` mapping on Linux
and macOS. No environment setting is needed. Both platforms run the same
smoke assertions.

## macOS: root certificates

`make ci` exports `SSL_CERT_FILE=/etc/ssl/cert.pem` when it is unset and that
file exists. Without it the AWS SDK's rustls provider reads native roots from the
keychain, fails to parse any, and panics:

```
TrustStore configured to enable native roots but no valid root certificates parsed!
```

The panic comes from inside TLS setup, so the test that dies looks unrelated to
certificates — it surfaced as `variant_column` and `variant_functions` failing,
neither of which touches TLS. Linux CI is unaffected (native roots work there and
the bundle lives at a different path), so this only ever fires locally.

## One test is sensitive to a busy machine

`database::tests::test_batch_queue_under_load` has a 30-second internal deadline.
Run on its own it finishes in ~10s; run as part of the full local suite (918
tests at `num-cpus` threads) it can exceed 30s and fail, twice in a row, with

```
Error: Test timed out after 30 seconds
```

That is contention, not a regression — confirm with

```bash
cargo nextest run -E 'test(test_batch_queue_under_load)'
```

CI does not hit it today only because it splits the suite across two runners, so
each box carries half the load. That makes it latent there too: a slower runner
or a heavier suite would trip it. The durable fix is a deadline that scales with
available parallelism rather than a fixed 30s, but that is a change to the test
and is left to whoever owns it.

## Knobs

| Variable | Effect |
|---|---|
| `CHECKS="a b"` | restrict `make ci` / `make ci-status` to these checks |
| `CI_FORCE=true` | re-run even when an attestation already exists |
| `CI_KEEP_GOING=true` | don't stop the sweep at the first failure |
| `CI_ALLOW_DEGRADED=true` | run checks whose capabilities are missing, unattested |
| `CI_NO_ATTEST=true` | run, publish nothing |
| `CI_PARTITION=hash:1/2` | run one slice of `test` (what CI's shards use) |
| `TIMEFUSION_TEST_S3_ENDPOINT` | reuse a persistent MinIO instead of the compose one |
| `CI_ATTEST_DISABLED=true` | ignore all attestations — set as a repo variable to force full CI runs |

## When you need to invalidate everything

The fingerprint covers repository content, not the toolchain. If a check's
behaviour changes without its inputs changing — a new clippy release, say — two
escape hatches:

- bump `EPOCH` in `scripts/ci/ci.sh` — invalidates every attestation at once;
- set the repo variable `CI_ATTEST_DISABLED=true` — the gate ignores all
  attestations until you unset it, with no code change.

Note that `rust-toolchain.toml` **is** an input to every check, so a toolchain
bump already invalidates everything by itself.

## Changing a check

Edit `ci/checks.tsv` and the matching case in `run_body` (`scripts/ci/ci.sh`).
`make ci-selftest` checks the two stay in sync, along with the fingerprint and
capability logic, and that every declared input path exists — a typo there
silently narrows what a check depends on, which is how an untested change ships.

Narrow a check's `inputs` only where it is provably sound: a too-wide set costs a
rerun, a too-narrow one ships an untested change. `fmt` is the one clear case —
rustfmt reads `.rs` files and `rustfmt.toml`, not `Cargo.lock` and not `proto/`.

## Production images

`make ci-signoff` runs local checks, cross-compiles the production Linux
amd64 image, checks that it reaches PGWire, and publishes a candidate to GHCR.
The image is built and smoke-tested beside the checks (log in `.ci/image.log`)
and pushed only after every check passes; only a smoked image carries the
candidate tag, so an interrupted build is never published.
Docker must have registry push access. This command does not update `latest`
or restart production. The build uses an archived source snapshot, so edits
during compilation cannot change the published candidate.

The candidate tag contains a fingerprint of the Dockerfile, Rust manifests,
source, schemas, vendor code, image helper, and smoke recipe. On master, deployment first
looks for this candidate. If found, it skips compilation and promotes the
image. Otherwise it builds in GitHub as before. Both paths resolve a digest
and smoke-test it before the existing handoff and readiness checks.

### Candidate signing

A tag is a pointer anyone with package write access can move, and its labels say whatever the
pusher wrote. Publishing resolves the immutable pushed index to its Linux amd64 manifest and
signs that digest with cosign, naming the input fingerprint
(`io.timefusion.source-fingerprint`). `production-image.py resolve`, which both the master workflow
and `make deploy` use, returns a candidate only when `cosign verify` passes against the committed
public key `ci/cosign.pub` for the current inputs. An unsigned candidate, or one signed for other
inputs, is never promoted: GitHub builds the image itself instead, and CI deploys the digest it
verified or built, not a re-read tag. A missing `cosign` or `ci/cosign.pub` fails the deploy.

One-time setup, with cosign v3 on the publishing machine:

```bash
mkdir -p ~/.config/timefusion && cd ~/.config/timefusion
cosign generate-key-pair                   # cosign.key stays here (chmod 600), never in the repo
cp cosign.pub <repo>/ci/cosign.pub         # commit the public key only
```

Publishing reads the private key from `~/.config/timefusion/cosign.key`, or from `COSIGN_KEY` (a path
or `env://COSIGN_PRIVATE_KEY`), and its password from `COSIGN_PASSWORD`. GitHub needs no new secret
because it only verifies. Signatures also go to the public Sigstore transparency log (cosign's default).

The compiler runs on the builder CPU. On an ARM64 laptop it produces Linux
x86-64 code with target C libraries; amd64 container execution is required
for the final smoke test. ARM64 Docker hosts automatically use a native QEMU
emulator with an x86-64 guest address offset. The unchanged production image
must stay running and pass its PGWire protocol probe. Measured 2026-09-29 on
an 18-CPU laptop with a 96 GB Docker VM and `CARGO_BUILD_JOBS=16`: a
source-only change rebuilds the crate in ~6 minutes; a `Cargo.toml` or
`Cargo.lock` change re-cooks every dependency first (~6.5 more, from the
persisted registry/git caches). Peak VM memory was 10.6 GB. At the old 2 jobs
the same two steps took 15 and 11 minutes.
Local cross-compilation, image publication, CI reuse, and production rollout
have passed verification. After the checked change is merged,
`make deploy` runs the shared handoff, rollout, recovery, and readiness soak
from a clean checkout of the current master commit. It requires PGURL,
CAPROVER_SERVER, CAPROVER_APP, and CAPROVER_TOKEN in the environment.
A verified local rollout measured 2,423 ms of continuous unavailability,
zero WAL recovery time, and 55 passing readiness probes. A repeated invocation
recognized the same image and boot, passed its soak, and did not restart it.

Local and GitHub rollouts share a Git lease. A completed digest and live
boot receipt avoids a duplicate restart. Failure after handoff begins
retains the lease because the remote state may be unresolved. Inspect the
rollout and release only the recorded owner after recovery. Diagnostics stay
under .ci/deploy with private directory permissions.
