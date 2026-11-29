# DataFusion fork: upstreaming plan

Status: **not started** — parked until there is bandwidth. Written 2026-11-29.

TimeFusion builds against a DataFusion fork (`tonyalaribe/datafusion`), pinned by
commit in `Cargo.toml` (`rev = "a8fcf6a5…"`, all `datafusion-*` crates). Every patch
we carry there must be re-applied on each DataFusion upgrade. Goal: shrink that set
to zero by landing each patch upstream (or deleting it once upstream fixes the same
thing), and stop adding new fork code unless there is no TimeFusion-side option.

## What the pin carries

The pinned commit is **3 commits ahead of upstream `55.1.0`** and 0 behind:

| Commit | What |
|---|---|
| `2f17a2380` | "timefusion DataFusion 55 / Arrow 59 upgrade port" — one squashed commit holding patches 1–5 below (+552/−164, 19 files) |
| `1f06ab1bd` | patch 6 (+149/−9, 4 files) |
| `a8fcf6a51` | patch 7 |

| # | Patch | Main files | Target | Size / risk |
|---|---|---|---|---|
| 1 | **Shared sort-buffer reservations** — sort and spill share one memory reservation instead of over-reserving per stream | `physical-plan/src/sorts/sort.rs`, `physical-plan/src/spill/mod.rs`, `common/src/utils/memory.rs` | datafusion | medium; changes memory accounting → issue first |
| 2 | **Cheap output metrics** — size batches with `get_array_memory_size` instead of a `to_data()` + SipHash walk per batch per operator (was ~8% of prod CPU, 2026-09-15). Spill accounting keeps the exact walk | `physical-plan/src/stream.rs`, `physical-expr-common/src/metrics/baseline.rs` | datafusion | small; clear perf case |
| 3 | **Positional Parquet scan protection** — sort pushdown must not reorder a scan whose consumers rely on physical row positions | `datasource-parquet/src/source.rs`, `physical-plan/src/execution_plan.rs`, `physical-optimizer/.../sort_pushdown.rs`, `core/tests/physical_optimizer/*` | datafusion | medium; ordering semantics → issue first |
| 4 | **`DEALLOCATE ALL`** | `expr/src/logical_plan/statement.rs`, `sql/src/statement.rs`, `core/src/execution/{context,session_state}.rs` | datafusion | small; SQL feature with tests |
| 5 | **`UPDATE … FROM`** | `sql/src/relation/join.rs`, `expr/src/planner.rs`, `session/src/planner.rs`, `core/tests/sql/sql_api.rs` | datafusion | medium; new syntax → issue first |
| 6 | **Aggregate alias resolution + correlated `UNNEST`** (`1f06ab1bd`) | sql planner, `sqllogictest/test_files/unnest.slt` | datafusion | small; correctness fix with tests |
| 7 | **Boolean interleave fast path** (`a8fcf6a51`) — arrow 59 has no Boolean arm in `interleave`, so Boolean columns go through `MutableArrayData` (one `extend` per run; SPM runs are mostly one row). ~2% of prod CPU during heavy maintenance | `physical-plan/src/sorts/builder.rs` | **arrow-rs** (`arrow-select/src/interleave.rs`) | small; equivalence test exists |

Re-derive this table before starting (it drifts with every upgrade):

```bash
gh api "repos/apache/datafusion/compare/<upstream-tag>...tonyalaribe:datafusion:<pinned-rev>" \
  -q '"ahead \(.ahead_by) behind \(.behind_by)", (.commits[] | "\(.sha[:9]) \(.commit.message | split("\n")[0])")'
gh api repos/tonyalaribe/datafusion/commits/<sha> -q '.files[] | "\(.additions)+ \(.deletions)- \(.filename)"'
```

## Path to upstream

1. **Check upstream `main` first.** Upstream was at `55.3.0` on 2026-11-29. Drop any
   patch that `main` already covers (re-run our tests against it).
2. **Split the squashed port commit** into one branch per concern, each off upstream
   `main`, each with its own test. These are PR branches, separate from the pin line.
3. **Open PRs, easiest first:**
   - #7 → arrow-rs: add a Boolean arm to `interleave` (two `BooleanBuffer::collect_bool`
     passes; validity only when an input has nulls). Once released, delete our copy.
   - #2 → datafusion: metrics sizing.
   - #4, #6 → datafusion: SQL fixes with sqllogictest cases.
4. **Open issues before PRs** for #1, #3, #5 — they change memory accounting, ordering
   guarantees, or syntax, so agree the design with maintainers first.
5. **On each DataFusion upgrade**, rebase the fork's patch line onto the release; patches
   that landed upstream fall away. Record which remain in this file.

Opening PRs/issues on apache repos is public — get an explicit go-ahead before submitting.

## Fork branch hygiene (decide before the next upgrade)

The fork has **74 branches and 183 tags** (2026-11-29). Today each pin lives on its own
one-off branch stacked on the previous one (`fix/aggregate-alias-orderby-20261025` holds
`1f06ab1bd`; `perf/bool-interleave` holds `a8fcf6a51` on top of it). Cargo can fetch a
pinned `rev` only while some branch or tag reaches it, so none of these can be deleted
blindly.

Recommended:

- One integration branch, `timefusion`, fast-forwarded to each new pin.
- A tag per pinned commit (e.g. `tf-pin-2026-11-26`), so older TimeFusion commits stay
  buildable after the integration branch is rebased onto a new DataFusion release.
- Feature branches deleted once their commit is on `timefusion`.
- `git log <upstream-tag>..timefusion` is then the full patch list for this file.

Migration: create `timefusion` at the current pin (it already contains the whole chain),
tag `a8fcf6a51` and `1f06ab1bd`, then delete one-off branches whose commits are reachable
from `timefusion` or a tag. Check that no other repo (monoscope, datafusion-postgres) pins a
commit only a one-off branch reaches.

## Related deferred TimeFusion-side work

Measured during the 2026-11-26 CPU/memory pass (PRs #478–#485), not done:

- **Skip merge-forward on sealed days.** After the day seals, backfill rebuilds every
  merged/carried output to restore physical row ordinals (needed by exact `hashes`
  histograms), so a merge on a sealed partition is redone minutes later. Rebuild directly
  instead. The rollover hour re-indexed ~83M rows in 55 min (2026-11-27).
- **Carry row ordinals through compaction** to avoid that rebuild entirely — large.
- **`rollup_slice_coverage` as an ordered map** keyed by (project, source) — ~0.09 cores at
  steady state, ~60 call sites; the one place an ordered map (bbtree / `BTreeMap`) fits.
- **Foyer L1 size** (`TIMEFUSION_FOYER_MEMORY_MB`, 6 GB) is ~61% of the heap; the only real
  memory lever. A cache-hit-rate trade-off, not a leak.
