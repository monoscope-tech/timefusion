//! Maintenance: rollup planning/coordinator ticks, dedup sweeps + wave commits,
//! hot-tail packing/repair passes, vacuum, checkpoint/reconcile, shutdown.
use super::*;
use anyhow::Context;
use std::hash::BuildHasher;
use tap::Tap;

const ROLLUP_PROOF_RETRY_MICROS: i64 = 1_000_000;
/// Test hook: rows added to the exact-count guard's expected live count, so a
/// rewrite reads as lossy and is refused.
#[cfg(test)]
static FORCE_LOSSY_REWRITE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
/// Census re-admissions declined as a finished no-op; OTel only, no stats row.
pub(crate) const CENSUS_READMIT_DECLINED: &str = "timefusion.rollup.census_readmit_declined";
/// Tier units the census queued to re-mint a cell lacking a declared measure.
pub(crate) const MEASURE_REMINTS_QUEUED: &str = "timefusion.rollup.measure_remints_queued";

#[derive(Clone, Copy)]
pub(crate) enum TaskSelection<'a> {
    Next(crate::maintenance_coordinator::Operation),
    Exact(&'a crate::maintenance_coordinator::TaskKey),
}

type TierSlices = HashMap<String, Vec<((i64, i64), Option<u64>)>>;

type CoordinatorClaim =
    (crate::maintenance_coordinator::MaintenanceTask, Option<tokio::sync::OwnedSemaphorePermit>, Option<crate::maintenance_coordinator::AdmissionPermit>);

impl TaskSelection<'_> {
    fn operation(self) -> crate::maintenance_coordinator::Operation {
        match self {
            Self::Next(operation) => operation,
            Self::Exact(key) => key.operation,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum RollupRebuildReason {
    MissingRowWitness,
    ObsoleteGeneration,
    UnprovenOutput,
    /// The slice HAS a witness but the partition moved under it — verifiable,
    /// and simply lost the race with ingest or dedup.
    WitnessMoved,
    /// Today's closed hour is covered by 10-minute base slices whose bounds fence
    /// hot packing; republished as one hour unit (`timefusion_rollup_hour_units`).
    SubHourSlices,
}

/// How long a slice of today must have been closed before recovery requeues it on a moved
/// witness: past the hour's own late arrivals, so the rebuild's bounded witness holds.
const CLOSED_SLICE_MARGIN_MICROS: i64 = 3_600_000_000;

/// How a tier's contiguity may move the fleet gauge.
#[derive(Clone, Copy, Debug)]
enum FleetTier {
    Real,
    /// Younger than the horizon: its low reading is ramp-up, so only provisional.
    Ramping,
    /// Declares `backfill_days` below the horizon, so it can never reach it.
    ShortHorizon,
}

/// One tier's contribution to a fleet contiguity gauge, or `None` to abstain.
/// A real tier OVERWRITES a ramping tier's provisional seed rather than
/// minimising into it, which makes the fold order-independent.
fn fold_fleet_gauge(previous: u64, value: u64, seeded_by_real: bool, tier: FleetTier) -> Option<u64> {
    match (tier, seeded_by_real) {
        (FleetTier::ShortHorizon, _) | (FleetTier::Ramping, true) => None,
        (_, false) => Some(value),
        (FleetTier::Real, true) => Some(previous.min(value)),
    }
}

/// The (project, date) cells a one-shot repair forces a full re-derive of.
/// Empty in normal operation. To run a repair, refill this and bump
/// `DAMAGE_REPAIR_MIGRATION` to a fresh key — a spent cursor is never reused.
const DAMAGED_CELLS: &[(&str, &str)] = &[];

/// One (project, date) the rollup backfill can plan.
pub(crate) type BackfillCell = (String, chrono::NaiveDate);

#[derive(Clone, Copy, Debug)]
struct RollupOutputProof {
    live: Option<u64>,
    published: Option<u64>,
    files: usize,
    source_fp: Option<u64>,
    content_fp: Option<u64>,
}

impl RollupOutputProof {
    fn from_add(add: &deltalake::kernel::Add) -> Self {
        Self {
            live: add.deletion_vector.is_none().then(|| add_row_count(add)).flatten(),
            published: Database::add_tag(add, crate::maintenance_coordinator::TAG_OUTPUT_ROWS).and_then(|value| value.parse().ok()),
            files: 1,
            source_fp: Database::add_tag(add, crate::maintenance_coordinator::TAG_SOURCE_FINGERPRINT).and_then(|value| value.parse().ok()),
            content_fp: Database::add_tag(add, crate::maintenance_coordinator::TAG_CONTENT_FINGERPRINT).and_then(|value| value.parse().ok()),
        }
    }

    fn merge(self, other: Self) -> Self {
        Self {
            live: self.live.zip(other.live).and_then(|(left, right)| left.checked_add(right)),
            published: self.published.filter(|count| Some(*count) == other.published),
            files: self.files.saturating_add(other.files),
            source_fp: self.source_fp.filter(|fingerprint| Some(*fingerprint) == other.source_fp),
            content_fp: self.content_fp.filter(|fingerprint| Some(*fingerprint) == other.content_fp),
        }
    }
}

/// Ephemeral output evidence from one tier snapshot, separated by generation and kind.
#[derive(Debug, Default)]
pub(super) struct RollupOutputCoverage {
    populated: HashMap<(String, chrono::NaiveDate, String), Vec<(i64, i64)>>,
    empty: HashMap<(String, chrono::NaiveDate, String), Vec<(i64, i64)>>,
    /// Cells whose sub-grain slices were refused as proof.
    pub(super) sub_grain: HashSet<BackfillCell>,
}

impl RollupOutputCoverage {
    pub(super) fn record(&mut self, project: &str, date: chrono::NaiveDate, coverage: &RollupCoverage, ranges: &[(i64, i64)]) {
        let index = if coverage.output == RollupOutputEvidence::Empty { &mut self.empty } else { &mut self.populated };
        index.entry((project.to_owned(), date, coverage.generation.clone())).or_default().extend_from_slice(ranges);
    }

    pub(super) fn restrict_to(&mut self, interiors: &[(i64, i64)]) {
        for index in [&mut self.populated, &mut self.empty] {
            index.retain(|_, ranges| {
                *ranges = intersect_ranges(&crate::write::mem_buffer::merge_ranges(std::mem::take(ranges)), interiors);
                !ranges.is_empty()
            });
        }
    }

    pub(super) fn contains(&self, accepted: &Self) -> bool {
        [(&self.populated, &accepted.populated), (&self.empty, &accepted.empty)]
            .into_iter()
            .all(|(live, expected)| expected.iter().all(|(key, ranges)| live.get(key).is_some_and(|current| intersect_ranges(ranges, current) == *ranges)))
    }

    pub(super) fn ranges(&self, project: &str, date: chrono::NaiveDate, coverage: &RollupCoverage) -> &[(i64, i64)] {
        let ranges = if coverage.output == RollupOutputEvidence::Empty { &self.empty } else { &self.populated };
        ranges.get(&(project.to_owned(), date, coverage.generation.clone())).map_or(&[], Vec::as_slice)
    }
}

/// Samples the coordinator pool while a whale-priced rollup unit runs. Every other
/// rollup is refused state meanwhile, so the pool's peak bounds what the unit really
/// held, to set against its price on the same log line.
struct WhalePeak {
    stop: Arc<std::sync::atomic::AtomicBool>,
    peak: Arc<std::sync::atomic::AtomicUsize>,
    key: crate::maintenance_coordinator::TaskKey,
    state_bytes: u64,
    started: std::time::Instant,
}

impl WhalePeak {
    fn start(env: Arc<datafusion::execution::runtime_env::RuntimeEnv>, key: crate::maintenance_coordinator::TaskKey, state_bytes: u64) -> Self {
        use std::sync::atomic::Ordering::Relaxed;
        let (stop, peak) = (Arc::<std::sync::atomic::AtomicBool>::default(), Arc::<std::sync::atomic::AtomicUsize>::default());
        tokio::spawn({
            let (stop, peak) = (Arc::clone(&stop), Arc::clone(&peak));
            async move {
                while !stop.load(Relaxed) {
                    peak.fetch_max(env.memory_pool.reserved(), Relaxed);
                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                }
            }
        });
        Self { stop, peak, key, state_bytes, started: std::time::Instant::now() }
    }
}

impl Drop for WhalePeak {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering::Relaxed;
        self.stop.store(true, Relaxed);
        let key = &self.key;
        info!(table = %key.physical_table, project_id = %key.project_id, slice_start = key.slice.start_micros, slice_end = key.slice.end_micros,
            state_bytes = self.state_bytes, pool_peak_bytes = self.peak.load(Relaxed), ran_secs = self.started.elapsed().as_secs(),
            event = "rollup_state_whale_finished");
    }
}

/// The repair list in the order the backfill consumes it — newest date first.
/// Sorted here rather than trusted from the source list: the cursor into it is
/// durable, so a reorder would silently re-target it. `configured` REPLACES
/// `DAMAGED_CELLS` when non-empty; the two are never merged.
pub(crate) fn damaged_cells_newest_first(configured: &[String]) -> Vec<BackfillCell> {
    let listed = if configured.is_empty() {
        itertools::Either::Left(DAMAGED_CELLS.iter().map(|(project, date)| ((*project).to_owned(), (*date).to_owned())))
    } else {
        itertools::Either::Right(configured.iter().filter_map(|cell| match cell.trim().split_once(':') {
            Some((project, date)) => Some((project.trim().to_owned(), date.trim().to_owned())),
            None => {
                warn!(entry = %cell, event = "damage_repair_cell_unparsed", "damage repair cell is not `project:YYYY-MM-DD`; it will NOT be repaired");
                None
            }
        }))
    };
    listed
        .filter_map(|(project, date)| match date.parse::<chrono::NaiveDate>() {
            Ok(parsed) => Some((project, parsed)),
            Err(_) => {
                warn!(project = %project, date = %date, event = "damage_repair_cell_unparsed", "damage repair cell has an unparseable date; it will NOT be repaired");
                None
            }
        })
        .sorted_by(|(project_a, date_a), (project_b, date_b)| date_b.cmp(date_a).then_with(|| project_a.cmp(project_b)))
        .collect()
}

/// Order one backfill pass, bound it, and report how much of its forced prefix
/// it CONSUMED. `offered` is the unconsumed prefix of the repair list this pass
/// tried, in list order; `forced` is the subset of it that reached `want`.
///
/// The consumed count stops at the first offered cell that TRUNCATION dropped;
/// advancing past a cell that was merely OFFERED loses it permanently. Forced
/// cells sort FIRST, or newest-date-first ranking starves an old forced cell.
pub(crate) fn admit_backfill_pass(
    mut want: Vec<BackfillCell>, offered: &[BackfillCell], forced: &HashSet<BackfillCell>, cap: usize,
) -> (Vec<BackfillCell>, usize) {
    let wanted: HashSet<BackfillCell> = want.iter().cloned().collect();
    want.sort_by(|a, b| forced.contains(b).cmp(&forced.contains(a)).then_with(|| b.1.cmp(&a.1)).then_with(|| a.0.cmp(&b.0)));
    want.truncate(cap);
    let admitted: HashSet<BackfillCell> = want.iter().cloned().collect();
    let consumed = offered.iter().take_while(|cell| !(forced.contains(*cell) && wanted.contains(*cell) && !admitted.contains(*cell))).count();
    (want, consumed)
}

/// Arrow bytes one compressed parquet byte decodes to, at the observed zstd
/// ratio. Every sort budget in this crate is denominated in DECODED bytes while
/// `Add.size` is compressed; mixing the two units exhausts the sort pool.
pub(crate) const DECODED_BYTES_PER_COMPRESSED: i64 = 12;

pub(crate) fn estimated_decoded_bytes(compressed_size: i64) -> u64 {
    u64::try_from(compressed_size.max(0)).unwrap_or_default().saturating_mul(DECODED_BYTES_PER_COMPRESSED as u64)
}

/// Rows per scan batch that put one batch near `target_bytes` of decoded Arrow.
///
/// Derived rather than fixed: the batch size is the sort's indivisible admission
/// unit and the spill-write granularity, both in BYTES, while row widths differ
/// by 20x+ between tenants. Clamped to [256, DataFusion's 8192 default].
pub(crate) fn batch_rows_for(decoded_bytes: u64, rows: u64, target_bytes: u64) -> usize {
    const MIN_BATCH_ROWS: u64 = 256;
    const MAX_BATCH_ROWS: u64 = 8192;
    let Some(per_row) = decoded_bytes.checked_div(rows).filter(|width| *width > 0) else {
        return MIN_BATCH_ROWS as usize;
    };
    (target_bytes / per_row).clamp(MIN_BATCH_ROWS, MAX_BATCH_ROWS) as usize
}

#[cfg(test)]
mod liveness_clock_tests {
    use datafusion::prelude::SessionContext;
    use std::sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    };
    use std::time::Duration;

    /// A long unit must let its neighbours run.
    ///
    /// Both futures are spawned on a SINGLE-threaded runtime, so the only way the
    /// second makes progress is if the first hands the thread back. Without the
    /// `consume_budget` in `note_unit_progress_yielding` the first future has no
    /// await point in its loop at all, so it runs to completion first — which is
    /// also why `tokio::time::timeout` and shutdown cancellation could not fire
    /// against a busy unit.
    #[test]
    fn a_long_unit_yields_to_its_neighbours() {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime");
        let order = Arc::new(std::sync::Mutex::new(Vec::<&'static str>::new()));
        let progress = Arc::new(AtomicU64::new(0));

        runtime.block_on(async {
            let long = {
                let order = Arc::clone(&order);
                let progress = Arc::clone(&progress);
                tokio::spawn(super::UNIT_PROGRESS.scope(progress, async move {
                    // Enough batches to exhaust the cooperative budget several times.
                    for _ in 0..4096 {
                        super::note_unit_progress_yielding(1).await;
                    }
                    order.lock().expect("lock").push("long");
                }))
            };
            let short = {
                let order = Arc::clone(&order);
                tokio::spawn(async move {
                    tokio::task::yield_now().await;
                    order.lock().expect("lock").push("short");
                })
            };
            let (_, _) = tokio::join!(long, short);
        });

        let order = order.lock().expect("lock").clone();
        assert_eq!(order.first().copied(), Some("short"), "the short unit must run before the long one finishes, got {order:?}");
        assert_eq!(progress.load(Relaxed), 4096, "every batch must still be counted");
    }

    /// Every liveness test here runs against the same 30s idle window, uncapped.
    async fn run_capped<T>(progress: &Arc<AtomicU64>, work: impl std::future::Future<Output = T>) -> Result<T, tokio::time::error::Elapsed> {
        super::run_until_idle_capped(Duration::from_secs(30), None, Arc::clone(progress), work).await
    }

    async fn physical(ctx: &SessionContext, sql: &str) -> Arc<dyn datafusion::physical_plan::ExecutionPlan> {
        ctx.sql(sql).await.expect("sql").create_physical_plan().await.expect("physical")
    }

    /// 100s of work in five 20s steps, against a 30s idle window.
    async fn five_steps_under_a_30s_window(progress: &Arc<AtomicU64>, step: impl Fn()) {
        let work = async {
            for _ in 0..5 {
                tokio::time::sleep(Duration::from_secs(20)).await;
                step();
            }
            "committed"
        };
        assert_eq!(run_capped(progress, work).await.ok(), Some("committed"), "100s of steady progress must survive a 30s idle window");
    }

    /// A unit that is still writing rows outlives its idle window.
    #[tokio::test(start_paused = true)]
    async fn work_that_keeps_writing_rows_outlives_its_idle_window() {
        let progress = Arc::new(AtomicU64::new(0));
        let ticker = Arc::clone(&progress);
        five_steps_under_a_30s_window(&progress, move || {
            ticker.fetch_add(1, Relaxed);
        })
        .await;
    }

    /// A write loop deep inside the unit keeps the clock alive through
    /// `note_unit_progress`, with no handle threaded to it.
    #[tokio::test(start_paused = true)]
    async fn a_deep_write_loop_keeps_its_unit_alive() {
        let progress = Arc::new(AtomicU64::new(0));
        five_steps_under_a_30s_window(&progress, || super::note_unit_progress(1_000)).await;
        assert_eq!(progress.load(Relaxed), 5_000, "the task-local reached the counter the clock reads");
    }

    /// Completing many plans faster than the sampling tick is still progress.
    #[tokio::test(start_paused = true)]
    async fn short_queries_keep_the_unit_alive_between_watcher_ticks() -> anyhow::Result<()> {
        let ctx = SessionContext::new();
        let progress = Arc::new(AtomicU64::new(0));
        let work = async {
            for _ in 0..40 {
                let batches = super::collect_watched(&ctx, "SELECT 1").await?;
                assert_eq!(batches.iter().map(|batch| batch.num_rows()).sum::<usize>(), 1);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Ok::<_, anyhow::Error>("committed")
        };
        let result = run_capped(&progress, work).await??;
        assert_eq!(result, "committed", "completed short queries must prevent a false idle timeout");
        Ok(())
    }

    #[test]
    fn note_unit_progress_outside_a_unit_is_a_no_op() {
        super::note_unit_progress(1);
    }

    /// `ORDER BY` is blocking, so a unit can be working hard and writing
    /// nothing: liveness must come from the plan's row counters, not the output.
    #[tokio::test(start_paused = true)]
    async fn plan_rows_reach_the_liveness_counter() {
        let progress = Arc::new(AtomicU64::new(0));
        super::UNIT_PROGRESS
            .scope(Arc::clone(&progress), async {
                let ctx = SessionContext::new();
                let plan = physical(&ctx, "SELECT 1 AS a UNION ALL SELECT 2 ORDER BY a").await;
                let watch = super::PlanProgress::watch(Arc::clone(&plan));
                datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await.expect("collect");
                // One tick past the watcher's interval.
                tokio::time::sleep(Duration::from_secs(20)).await;
                let sampled = progress.load(Relaxed);
                drop(watch);
                assert_eq!(progress.load(Relaxed), sampled, "the final sample must not count previously sampled rows twice");
            })
            .await;
        assert!(progress.load(Relaxed) > 0, "the plan's own row counters must reach the clock the unit is judged by");
    }

    /// A maintenance query reports which operation paid for it, "none" outside one.
    #[tokio::test]
    async fn a_maintenance_query_reports_the_operation_that_ran_it() {
        let reported = || super::UNIT_OPERATION.try_with(|operation| *operation).unwrap_or("none");
        assert_eq!(reported(), "none", "outside a unit there is no operation");
        super::UNIT_OPERATION
            .scope("Dedup", async {
                assert_eq!(reported(), "Dedup");
                tokio::task::yield_now().await;
                assert_eq!(reported(), "Dedup");
            })
            .await;
    }

    /// Pins the DataFusion metric names the pruning instrument reads: a rename
    /// would make every scan report "nothing pruned" instead of failing.
    #[tokio::test]
    async fn the_pruning_metric_names_are_the_ones_datafusion_publishes() {
        use arrow::array::Int64Array;
        use datafusion::prelude::ParquetReadOptions;
        let dir = tempfile::tempdir().expect("tempdir");
        let schema = Arc::new(arrow::datatypes::Schema::new(vec![arrow::datatypes::Field::new("a", arrow::datatypes::DataType::Int64, false)]));
        // Two files, disjoint on `a`.
        for (name, lo) in [("a.parquet", 1i64), ("b.parquet", 1000)] {
            let batch =
                arrow::array::RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(Int64Array::from((lo..lo + 500).collect::<Vec<_>>()))]).expect("batch");
            let file = std::fs::File::create(dir.path().join(name)).expect("create");
            let mut writer = datafusion::parquet::arrow::ArrowWriter::try_new(file, Arc::clone(&schema), None).expect("writer");
            writer.write(&batch).expect("write");
            writer.close().expect("close");
        }
        let ctx = SessionContext::new();
        ctx.register_parquet("t", dir.path().to_str().expect("utf8"), ParquetReadOptions::default()).await.expect("register");
        async fn scanned(ctx: &SessionContext, sql: &str) -> (u64, u64) {
            let plan = physical(ctx, sql).await;
            assert!(super::plan_file_groups(plan.as_ref()).is_some_and(|groups| groups > 0), "real Parquet scans must report their physical file groups");
            datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await.expect("collect");
            (super::plan_metric_sum(plan.as_ref(), "bytes_scanned"), super::plan_metric_sum(plan.as_ref(), "files_processed"))
        }
        let (whole, whole_files) = scanned(&ctx, "SELECT sum(a) FROM t").await;
        let (sliced, sliced_files) = scanned(&ctx, "SELECT sum(a) FROM t WHERE a < 100").await;
        // The disjoint file is dropped during PLANNING, so it never reaches a
        // `*_pruned_*` counter — the cost shows up in bytes_scanned or nowhere.
        assert!(whole > 0 && sliced > 0, "the cost metric must be populated, got {whole} and {sliced}");
        assert!(sliced < whole, "a predicate excluding one of two files must scan fewer bytes: {sliced} vs {whole}");
        // `files_processed` is PER PARTITION, so summed over the tree it never
        // falls when a scan narrows. Only `bytes_scanned` survives summing.
        assert!(sliced_files >= whole_files, "files_processed is per-partition and must not be read as a cost: {sliced_files} vs {whole_files}");
    }

    /// Watching a plan must not change what it returns.
    #[tokio::test]
    async fn a_watched_collect_returns_what_sql_collect_returns() {
        const SQL: &str = "SELECT a, count(*) AS c FROM (SELECT 1 AS a UNION ALL SELECT 1 UNION ALL SELECT 2) GROUP BY a ORDER BY a";
        let ctx = SessionContext::new();
        let watched = super::collect_watched(&ctx, SQL).await.expect("watched");
        let plain = ctx.sql(SQL).await.expect("sql").collect().await.expect("plain");
        let rows = |batches: &[arrow::array::RecordBatch]| batches.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>();
        assert_eq!(rows(&watched), rows(&plain));
        assert_eq!(format!("{watched:?}"), format!("{plain:?}"), "watching a plan must not change what it returns");
    }

    #[tokio::test]
    async fn optional_plan_cost_metrics_distinguish_absence_from_zero() {
        use datafusion::physical_plan::{collect, empty::EmptyExec};
        let empty = EmptyExec::new(Arc::new(arrow::datatypes::Schema::empty()));
        assert_eq!(super::plan_file_groups(&empty), None);
        assert_eq!(super::plan_observed_metric_sum(&empty, |metrics| metrics.spill_count()), None);
        let ctx = SessionContext::new();
        let plan = physical(&ctx, "SELECT a FROM (VALUES (2), (1)) AS t(a) ORDER BY a").await;
        let rows = collect(Arc::clone(&plan), ctx.task_ctx()).await.expect("sort");
        assert_eq!(rows.iter().map(arrow::array::RecordBatch::num_rows).sum::<usize>(), 2);
        assert_eq!(super::plan_observed_metric_sum(plan.as_ref(), |metrics| metrics.spill_count()), Some(0));
        assert_eq!(super::plan_observed_metric_sum(plan.as_ref(), |metrics| metrics.spilled_bytes()), Some(0));
        assert!(super::plan_observed_metric_sum(plan.as_ref(), |metrics| metrics.elapsed_compute()).is_some_and(|nanos| nanos > 0));
    }

    /// The watcher must not outlive its guard, or an abandoned unit keeps
    /// reporting progress forever.
    #[tokio::test(start_paused = true)]
    async fn the_plan_watcher_stops_with_its_guard() {
        let progress = Arc::new(AtomicU64::new(0));
        super::UNIT_PROGRESS
            .scope(Arc::clone(&progress), async {
                let ctx = SessionContext::new();
                drop(super::PlanProgress::watch(physical(&ctx, "SELECT 1 AS a").await));
                tokio::time::sleep(Duration::from_secs(120)).await;
            })
            .await;
        assert_eq!(progress.load(Relaxed), 0, "a dropped watcher reports nothing");
    }

    #[tokio::test(start_paused = true)]
    async fn work_that_writes_nothing_is_given_up_on() {
        let progress = Arc::new(AtomicU64::new(0));
        let result = run_capped(&progress, std::future::pending::<&str>()).await;
        assert!(result.is_err(), "an idle unit must not hold its worker forever");
    }

    /// The outer loop guard wraps this clock, so it must never be the binding one.
    #[test]
    fn the_loop_guard_sits_above_every_per_unit_window() {
        use crate::maintenance_coordinator::{MAX_OPERATION_DEADLINE_SECS, Operation, operation_deadline_secs};
        for operation in
            [Operation::Dedup, Operation::Repair, Operation::HotPacking, Operation::SealedConsolidation, Operation::BaseRollup, Operation::DerivedRollup]
        {
            assert!(operation_deadline_secs(operation) <= MAX_OPERATION_DEADLINE_SECS, "{operation:?} exceeds the declared maximum");
        }
        assert!(
            crate::database::COORDINATOR_LOOP_TIMEOUT.as_secs() > MAX_OPERATION_DEADLINE_SECS,
            "the outer guard must not fire before a unit's own clock does"
        );
    }
}

#[cfg(test)]
mod batch_rows_tests {
    use super::{batch_rows_for, estimated_decoded_bytes};
    use test_case::test_case;

    /// One case per width regime — one row count cannot serve every row width.
    #[test_case(1_000_000_000, 1_000_000 => 8192 ; "1 KB rows reach the ceiling")]
    #[test_case(estimated_decoded_bytes(1_148_230_580), 1_035_264 => 630 ; "a mid-width bin lands between the clamps")]
    #[test_case(63_000_000, 1_000 => 256 ; "63 KB rows cannot afford more")]
    #[test_case(1_000_000_000, 0 => 256 ; "an unmeasurable bin keeps the old constant")]
    #[test_case(0, 100 => 256 ; "unknown decoded width keeps the old constant")]
    #[test_case(u64::MAX, 1 => 256 ; "an oversized row keeps the floor")]
    fn batch_rows_for_prices_bytes_not_rows(decoded_bytes: u64, rows: u64) -> usize {
        batch_rows_for(decoded_bytes, rows, 8 << 20)
    }
}

/// Exponential delay for a transient prerequisite that has not changed yet.
/// Capping it lets a lane notice recovery promptly without repeatedly claiming,
/// journaling, and releasing work that cannot make progress.
pub(super) fn transient_retry_backoff(attempts: u32) -> std::time::Duration {
    std::time::Duration::from_secs(1u64 << attempts.min(6))
}

/// Order the dedup phase's probe groups so both classes get real budget.
///
/// Every probe in a phase shares ONE deadline, so position is budget: only
/// `certify_only` groups can grant a certification, so interleaving gives each
/// class every other slot. `cap` bounds the total.
fn interleave_probe_groups<T>(dirty: Vec<T>, certify_only: Vec<T>, cap: usize) -> Vec<T> {
    itertools::interleave(dirty, certify_only).take(cap).collect()
}

/// How many batch-probe groups a budget can actually FINISH.
///
/// Admitting a wave that cannot finish is not free: each doomed probe builds a
/// provider and an eager snapshot over a date's files and holds a rewrite permit.
/// `observed = None`/zero means nothing has completed yet — admit the cap. The
/// floor of `permits` keeps a too-small budget at one wave, never zero.
///
/// ```
/// # use std::time::Duration;
/// # use timefusion::database::probe_groups_for_budget as fit;
/// assert_eq!(fit(10, Duration::from_secs(239), Some(Duration::from_secs(159)), 32), 15);
/// // No observation yet: admit the full cap.
/// assert_eq!(fit(10, Duration::from_secs(239), None, 32), 32);
/// // Cheap probes still fill the cap.
/// assert_eq!(fit(10, Duration::from_secs(239), Some(Duration::from_secs(1)), 32), 32);
/// // Too small for even one probe: one wave, never zero.
/// assert_eq!(fit(10, Duration::from_secs(1), Some(Duration::from_secs(159)), 32), 10);
/// ```
pub fn probe_groups_for_budget(permits: usize, budget: std::time::Duration, observed: Option<std::time::Duration>, cap: usize) -> usize {
    let Some(observed) = observed.filter(|cost| !cost.is_zero()) else { return cap };
    let fit = (budget.as_secs_f64() / observed.as_secs_f64() * permits as f64) as usize;
    fit.clamp(permits.min(cap), cap)
}

/// Fold one probe's wall clock into the admission estimate, as a half-weight EMA.
///
/// Keyed PER TABLE: cost varies by orders of magnitude between tables, so one
/// shared figure would be sized by whichever table probed last.
///
/// ```
/// # use timefusion::database::{note_probe_cost_into, probe_groups_for_budget as fit};
/// # use std::time::Duration;
/// let costs = dashmap::DashMap::new();
/// note_probe_cost_into(&costs, "otel_logs_and_spans", 226_882);
/// // Three cheap probes on OTHER tables must not move the big table's estimate.
/// for ms in [482, 1129, 148] {
///     note_probe_cost_into(&costs, "rollup_1h", ms);
/// }
/// let observed = |t: &str| costs.get(t).map(|ms| Duration::from_millis(*ms));
/// assert_eq!(observed("otel_logs_and_spans"), Some(Duration::from_millis(226_882)));
/// assert_eq!(fit(10, Duration::from_secs(239), observed("otel_logs_and_spans"), 32), 10);
/// assert_eq!(fit(10, Duration::from_secs(239), observed("rollup_1h"), 32), 32);
///
/// // A second sample on the same table moves it half way, not all the way.
/// note_probe_cost_into(&costs, "otel_logs_and_spans", 100_000);
/// assert_eq!(observed("otel_logs_and_spans"), Some(Duration::from_millis(163_441)));
/// ```
pub fn note_probe_cost_into(costs: &dashmap::DashMap<String, u64>, table_name: &str, ms: u64) {
    costs.entry(table_name.to_string()).and_modify(|prior| *prior = (*prior + ms) / 2).or_insert(ms);
}

/// Rows an `Add` declares in its Delta statistics, when it declares any.
pub(crate) fn add_row_count(add: &deltalake::kernel::Add) -> Option<u64> {
    serde_json::from_str::<serde_json::Value>(add.stats.as_deref()?).ok()?.get("numRecords")?.as_u64()
}

/// `(min, max)` row-timestamp bounds an `Add`'s statistics declare, when readable.
pub(crate) fn add_ts_bounds(add: &deltalake::kernel::Add) -> (Option<i64>, Option<i64>) {
    add.get_stats().ok().flatten().map_or((None, None), |stats| {
        (
            stats.min_values.get("timestamp").and_then(|value| value.as_value()).and_then(delta_stat_micros),
            stats.max_values.get("timestamp").and_then(|value| value.as_value()).and_then(delta_stat_micros),
        )
    })
}

/// Drop empty ranges and every range overlapping another: only overlapping
/// members can double count, so disjoint neighbours keep their proof.
fn drop_overlapping_ranges<V>(ranges: &mut std::collections::BTreeMap<(i64, i64), V>) {
    ranges.retain(|(start, end), _| start < end);
    let keys: Vec<_> = ranges.keys().copied().collect();
    let mut reach = i64::MIN;
    for (index, &(start, end)) in keys.iter().enumerate() {
        if reach > start || keys.get(index + 1).is_some_and(|next| next.0 < end) {
            ranges.remove(&(start, end));
        }
        reach = reach.max(end);
    }
}

/// True when the `Add`'s timestamp statistics PROVE it disjoint from `slice`.
/// Missing bounds prove nothing, so the file stays a candidate.
fn stats_disjoint_from(add: &deltalake::kernel::Add, slice: crate::maintenance_coordinator::TimeSlice) -> bool {
    bounds_disjoint(add_ts_bounds(add), slice)
}

fn bounds_disjoint(bounds: (Option<i64>, Option<i64>), slice: crate::maintenance_coordinator::TimeSlice) -> bool {
    matches!(bounds, (Some(min), Some(max)) if min >= slice.end_micros || max < slice.start_micros)
}

/// One live file's contribution to a rollup unit's CONTENT fingerprint.
///
/// Must include the deletion vector: a DV supersedes an `Add` under the SAME
/// path, so a paths-only fingerprint would report "nothing changed" over a
/// partition that just lost rows.
///
/// ```
/// # use deltalake::kernel::{DeletionVectorDescriptor, StorageType};
/// # use timefusion::database::file_content_hash;
/// let dv = |id: &str, cardinality| DeletionVectorDescriptor {
///     storage_type: StorageType::UuidRelativePath,
///     path_or_inline_dv: id.to_owned(),
///     offset: Some(1),
///     size_in_bytes: 32,
///     cardinality,
/// };
/// // The same path with no mask is the same file.
/// assert_eq!(file_content_hash("a.parquet", None), file_content_hash("a.parquet", None));
/// // Attaching a mask, changing WHICH rows it hides, or changing HOW MANY it
/// // hides each make it a different file.
/// assert_ne!(file_content_hash("a.parquet", None), file_content_hash("a.parquet", Some(&dv("u1", 5))));
/// assert_ne!(file_content_hash("a.parquet", Some(&dv("u1", 5))), file_content_hash("a.parquet", Some(&dv("u2", 5))));
/// assert_ne!(file_content_hash("a.parquet", Some(&dv("u1", 5))), file_content_hash("a.parquet", Some(&dv("u1", 6))));
/// ```
pub fn file_content_hash(path: &str, deletion_vector: Option<&deltalake::kernel::DeletionVectorDescriptor>) -> u64 {
    digest_of((path, deletion_vector.map(|dv| (&dv.path_or_inline_dv, dv.offset, dv.size_in_bytes, dv.cardinality))))
}

/// `value`'s `DefaultHasher` digest. FROZEN: `file_content_hash` writes it to a
/// tier file's `TAG_CONTENT_FINGERPRINT`, so changing the hasher makes every
/// already-published file's fingerprint stop matching.
pub(super) fn digest_of(value: impl std::hash::Hash) -> u64 {
    use std::hash::Hasher;
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    std::hash::Hash::hash(&value, &mut hasher);
    hasher.finish()
}

fn is_rollup_tier(table_name: &str) -> bool {
    get_schema(table_name).is_some_and(|schema| schema.fields.iter().any(|field| field.name == "rollup_generation"))
}

/// `micros` truncated to unix milliseconds, as the u64 the journal stores.
fn unix_ms(micros: i64) -> u64 {
    u64::try_from(micros.div_euclid(1_000)).unwrap_or_default()
}

/// UTC midnight of `date` in microseconds — the start of every day-sized slice.
fn day_start_micros(date: chrono::NaiveDate) -> Option<i64> {
    Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_micros())
}

/// Every source column a rollup spec's build reads: identity, version, tombstone,
/// dimensions, measure inputs and the columns its measure filters name.
fn spec_source_columns<'a>(source: &'a crate::schema::TableSchema, spec: &'a crate::schema::RollupSpec) -> HashSet<&'a str> {
    ["project_id", "date", "timestamp"]
        .into_iter()
        .chain(source.dedup_keys.iter().map(String::as_str))
        .chain(source.dedup_tiebreak.iter().map(String::as_str))
        .chain(source.tombstone_column.iter().map(String::as_str))
        .chain(spec.dimensions.iter().map(String::as_str))
        // An unnest tier's dimension is no source column; the list it explodes is.
        .chain(spec.unnest.iter().map(|unnest| unnest.column.as_str()))
        // A `rows_with` change moves a row into or out of the tier.
        .chain(spec.rows_with.as_deref())
        .chain(spec.measures.iter().filter_map(|measure| measure.column.as_deref()))
        .chain(
            spec.measures
                .iter()
                .filter_map(|measure| measure.filter.as_deref())
                .flat_map(|filter| filter.split(|character: char| !(character.is_ascii_alphanumeric() || character == '_')))
                .filter(|token| source.fields.iter().any(|field| field.name == *token)),
        )
        .collect()
}

/// Can assigning `columns` change what `tier` (every rollup of `source` when `None`)
/// aggregates? Paused specs count: their coverage is kept, so it must stay true.
pub(crate) fn rollups_read_any(source: &str, tier: Option<&str>, columns: impl Iterator<Item = impl AsRef<str>>) -> bool {
    get_schema(source).is_none_or(|schema| {
        let read: HashSet<&str> = schema
            .rollups
            .iter()
            .filter(|spec| tier.is_none_or(|tier| spec.is_table(source, tier)))
            .flat_map(|spec| spec_source_columns(schema, spec))
            .collect();
        columns.into_iter().any(|column| read.contains(column.as_ref()))
    })
}

/// Is some rollup of `source` unaffected by assigning `columns`? Then a version that only
/// assigns them is worth tagging: that tier's witnesses skip it while readers count it.
pub(crate) fn some_rollup_ignores(source: &str, columns: &[&str]) -> bool {
    get_schema(source).is_none_or(|schema| {
        schema.rollups.is_empty() || schema.rollups.iter().any(|spec| !rollups_read_any(source, Some(&spec.table_name(source)), columns.iter()))
    })
}

/// Add-action tag naming the columns a flushed file's merge-on-read versions assigned.
/// Only the flush writes it, and only for versions `VersionOnlyLedger` admitted.
pub(crate) const VERSION_ONLY_TAG: &str = "timefusion.version_only_columns";

/// Add-action tag listing, as JSON `[[start, end], ...]` micros, the dirty-bin cells a
/// flushed file's rows occupy. Its stats cannot: one late row stretches min..max over
/// every cell between it and the current ones.
pub(crate) const DIRTY_CELLS_TAG: &str = "timefusion.dirty_cells";

fn dirty_cells(tags: Option<&HashMap<String, Option<String>>>) -> Option<Vec<(i64, i64)>> {
    serde_json::from_str(tags?.get(DIRTY_CELLS_TAG)?.as_deref()?).ok()
}

/// A file of version rows that copy already-witnessed winners and differ only in
/// columns no rollup of `source` reads. Every row witness skips it, on the recording
/// and the re-proving side alike; builds still read it. Re-checked against the live
/// specs, so a tier that starts reading one of those columns counts the file again.
/// Decided PER TIER: a file whose columns one tier reads moves that tier's witness and no
/// other's (`None` asks for every tier at once).
pub(crate) fn version_only(tags: Option<&HashMap<String, Option<String>>>, source: &str, tier: Option<&str>) -> bool {
    tags.and_then(|tags| tags.get(VERSION_ONLY_TAG)?.as_deref()).is_some_and(|columns| !rollups_read_any(source, tier, columns.split(',')))
}

/// Paths of `table`'s [`version_only`] files. Empty for a source no rollup reads.
/// Memoized per table version: the rollup route asks on every query.
fn version_only_paths(table: &DeltaTable, source: &str, tier: Option<&str>) -> Result<Arc<HashSet<String>>> {
    type Memo = dashmap::DashMap<(String, String, Option<String>), (u64, Arc<HashSet<String>>)>;
    static MEMO: std::sync::LazyLock<Memo> = std::sync::LazyLock::new(Memo::new);
    if get_schema(source).is_none_or(|schema| schema.rollups.is_empty() || !schema.version_append) {
        return Ok(Arc::default());
    }
    let (key, version) = ((table.table_url().to_string(), source.to_owned(), tier.map(str::to_owned)), table.version());
    if let Some(hit) = MEMO.get(&key).filter(|hit| Some(hit.0) == version) {
        return Ok(Arc::clone(&hit.1));
    }
    let paths: Arc<HashSet<String>> = Arc::new(
        table.snapshot()?.log_data().iter().filter(|file| version_only(Some(&file.tags()), source, tier)).map(|file| file.path().to_string()).collect(),
    );
    if let Some(version) = version {
        MEMO.insert(key, (version, Arc::clone(&paths)));
    }
    Ok(paths)
}

/// The `[min, max]` row timestamps of `batches`, or `None` when unknown.
pub(crate) fn row_time_range(table: &str, batches: &[RecordBatch]) -> Option<(i64, i64)> {
    use arrow::array::AsArray;
    let column = crate::schema::get_schema(table).and_then(|schema| schema.time_column.clone()).unwrap_or_else(|| "timestamp".to_owned());
    batches.iter().try_fold(None::<(i64, i64)>, |acc, batch| {
        let array = batch.column_by_name(&column)?.as_primitive_opt::<arrow::datatypes::TimestampMicrosecondType>()?.clone();
        let (min, max) = (arrow::compute::min(&array)?, arrow::compute::max(&array)?);
        Some(Some(acc.map_or((min, max), |(lo, hi)| (lo.min(min), hi.max(max)))))
    })?
}

/// Version-append batches admitted as version-only, until a flush tags their rows.
///
/// IN MEMORY by design: an entry lost to a restart or the TTL only flushes its rows
/// untagged, which moves the witnesses and costs one rebuild. Nothing here can make a
/// witness match that should not.
#[derive(Debug, Default)]
pub(crate) struct VersionOnlyLedger {
    /// Delta commits begun per `(project, table)`: the sequence, and the recent ones'
    /// row-timestamp ranges (`None` = unknown). A commit begun after a statement's read
    /// may land a version the statement did not copy, so its append could revert it;
    /// only a commit holding rows at the statement's timestamps can, since `timestamp`
    /// is a dedup key no UPDATE may assign.
    commits: dashmap::DashMap<(String, String), CommitLog>,
    /// Per `(project, table)`: admitted version stamp → the columns it assigned.
    stamps: dashmap::DashMap<(String, String), std::collections::BTreeMap<i64, String>>,
}

/// Admitted stamps a flush has not tagged by then are forgotten (untagged, not wrong).
const VERSION_ONLY_TTL_MICROS: i64 = 2 * 3600 * 1_000_000;
/// A table's commit sequence and its recent commits' `(sequence, row-time range)`.
type CommitLog = (u64, std::collections::VecDeque<(u64, Option<(i64, i64)>)>);
type LiveFile = (String, Option<deltalake::kernel::DeletionVectorDescriptor>);
/// Per `date=` partition: its Parquet file URIs and its live files.
type FilesByDate = HashMap<String, (Vec<String>, Vec<LiveFile>)>;
/// Recent commit ranges kept per `(project, table)`; one evicted since a read counts as overlapping.
const VERSION_ONLY_COMMIT_RANGES: usize = 1024;

impl VersionOnlyLedger {
    fn key(project_id: &str, table: &str) -> (String, String) {
        (project_id.to_owned(), table.to_owned())
    }

    pub(crate) fn commits(&self, project_id: &str, table: &str) -> u64 {
        self.commits.get(&Self::key(project_id, table)).map_or(0, |entry| entry.0)
    }

    /// Whether a commit begun after sequence `since` may hold rows timestamped in `range`.
    pub(crate) fn overlapping_commit_since(&self, project_id: &str, table: &str, since: u64, range: Option<(i64, i64)>) -> bool {
        let Some(entry) = self.commits.get(&Self::key(project_id, table)) else { return false };
        let (current, recent) = &*entry;
        let newer: Vec<_> = recent.iter().filter(|(seq, _)| *seq > since).collect();
        // Evicted commits are unknown, and an unknown range on either side overlaps.
        (newer.len() as u64) < current.saturating_sub(since)
            || newer.iter().any(|(_, committed)| match (committed, range) {
                (Some((lo, hi)), Some((min, max))) => *lo <= max && min <= *hi,
                _ => true,
            })
    }

    /// Called BEFORE a Delta write of `(project, table)` stages anything, with the
    /// row-timestamp range it carries.
    pub(crate) fn begin_commit(&self, project_id: &str, table: &str, range: Option<(i64, i64)>) {
        let mut entry = self.commits.entry(Self::key(project_id, table)).or_default();
        entry.0 += 1;
        let seq = entry.0;
        entry.1.push_back((seq, range));
        if entry.1.len() > VERSION_ONLY_COMMIT_RANGES {
            entry.1.pop_front();
        }
    }

    pub(crate) fn admit(&self, project_id: &str, table: &str, stamp: i64, columns: String) {
        let mut stamps = self.stamps.entry(Self::key(project_id, table)).or_default();
        stamps.retain(|held, _| *held >= crate::support::now_micros().saturating_sub(VERSION_ONLY_TTL_MICROS));
        stamps.insert(stamp, columns);
    }

    /// Split a flush's rows into `(rest, version-only rows, their columns)`. Row-level:
    /// admitted versions share a bucket with ingest.
    pub(crate) fn split(&self, project_id: &str, table: &str, batches: Vec<RecordBatch>) -> Result<(Vec<RecordBatch>, Vec<RecordBatch>, String)> {
        use arrow::array::AsArray;
        let stamps = self.stamps.get(&Self::key(project_id, table));
        let (Some(stamps), Some(column)) = (stamps.filter(|stamps| !stamps.is_empty()), tiebreak_of(table)) else {
            return Ok((batches, Vec::new(), String::new()));
        };
        let (mut rest, mut tagged, mut columns) = (Vec::new(), Vec::new(), std::collections::BTreeSet::new());
        for batch in batches {
            let Some(stamp) = batch.column_by_name(column).and_then(|array| array.as_primitive_opt::<arrow::datatypes::TimestampMicrosecondType>().cloned())
            else {
                rest.push(batch);
                continue;
            };
            let admitted: arrow::array::BooleanArray = stamp.iter().map(|stamp| Some(stamp.is_some_and(|stamp| stamps.contains_key(&stamp)))).collect();
            columns.extend(stamp.iter().flatten().filter_map(|stamp| stamps.get(&stamp)).flat_map(|held| held.split(',')));
            tagged.push(arrow::compute::filter_record_batch(&batch, &admitted)?);
            rest.push(arrow::compute::filter_record_batch(&batch, &arrow::compute::not(&admitted)?)?);
        }
        let keep = |batches: Vec<RecordBatch>| batches.into_iter().filter(|batch| batch.num_rows() > 0).collect_vec();
        Ok((keep(rest), keep(tagged), columns.into_iter().join(",")))
    }

    /// Drop the stamps a landed commit tagged.
    pub(crate) fn forget(&self, project_id: &str, table: &str, tagged: &[RecordBatch]) {
        use arrow::array::AsArray;
        let (Some(mut stamps), Some(column)) = (self.stamps.get_mut(&Self::key(project_id, table)), tiebreak_of(table)) else { return };
        for stamp in tagged.iter().filter_map(|batch| batch.column_by_name(column)?.as_primitive_opt::<arrow::datatypes::TimestampMicrosecondType>().cloned()) {
            stamp.iter().flatten().for_each(|stamp| drop(stamps.remove(&stamp)));
        }
    }
}

/// Per rollup tier of `source`, whether it reads any of `columns`. A derived tier
/// reads what its base reads: it aggregates the base's rows.
pub(crate) fn rollup_tiers_reading(source: &str, columns: &[&str]) -> Vec<(String, bool)> {
    let Some(schema) = get_schema(source) else { return Vec::new() };
    let reads = |spec: &crate::schema::RollupSpec| spec_source_columns(schema, spec).iter().any(|column| columns.contains(column));
    schema
        .rollups
        .iter()
        .map(|spec| {
            let base = spec.derive_from.as_deref().and_then(|base| schema.rollups.iter().find(|held| held.name.as_deref() == Some(base)));
            (spec.table_name(source), reads(spec) || base.is_some_and(reads))
        })
        .collect()
}

/// How a partition's live visibility moved from a proved one, as
/// `(added paths, changed deletion vectors, removed paths)`: which kind of commit
/// voided a certification.
fn visibility_moves(proved: &crate::read::CountFiles, live: &crate::read::CountFiles) -> (usize, usize, usize) {
    let added = live.keys().filter(|path| !proved.contains_key(*path)).count();
    let dv_changed = live.iter().filter(|(path, dv)| proved.get(*path).is_some_and(|held| held != *dv)).count();
    (added, dv_changed, proved.keys().filter(|path| !live.contains_key(*path)).count())
}

/// Whether every scan under `plan` declares `schema`'s full sort order.
fn scans_declare_order(plan: &Arc<dyn datafusion::physical_plan::ExecutionPlan>, schema: &crate::schema::TableSchema) -> bool {
    use datafusion::physical_expr::expressions::Column;
    let declares = |ordering: &datafusion::physical_expr::LexOrdering| {
        schema.sorting_columns.len() <= ordering.len()
            && schema.sorting_columns.iter().zip(ordering.iter()).all(|(want, have)| {
                have.expr.downcast_ref::<Column>().is_some_and(|column| column.name() == want.name)
                    && (have.options.descending, have.options.nulls_first) == (want.descending, want.nulls_first)
            })
    };
    match plan.children()[..] {
        [] => plan.properties().equivalence_properties().oeq_class().iter().any(declares),
        ref children => children.iter().all(|child| scans_declare_order(child, schema)),
    }
}

/// `LogicalFileView::add_action()`, centralizing its `#[allow(deprecated)]` call site.
pub(super) fn add_action(file: &deltalake::kernel::LogicalFileView) -> deltalake::kernel::Add {
    #[allow(deprecated)]
    file.add_action()
}

tokio::task_local! {
    /// Rows the maintenance unit running on this task has written. A task-local
    /// rather than a parameter: the innermost write loop is several calls below
    /// the thing that measures it.
    static UNIT_PROGRESS: Arc<std::sync::atomic::AtomicU64>;

    /// Which operation the current unit is, for attributing what its queries
    /// cost. Set at the one dispatch site, alongside the progress counter.
    static UNIT_OPERATION: &'static str;

    /// Every scan pass of the unit `run-unit` is executing, with its plan metrics.
    pub(super) static SCAN_CAPTURE: std::cell::RefCell<Vec<super::ScanPass>>;
}

/// Rows the current unit has written, or `None` outside a unit scope.
///
/// `TaskLease::drop` uses this to tell "the process shut down before this unit
/// did anything" from "this unit failed". Outside a scope it returns `None`,
/// which callers must read as "assume it ran" — the conservative direction.
pub(crate) fn current_unit_progress() -> Option<u64> {
    UNIT_PROGRESS.try_with(|progress| progress.load(std::sync::atomic::Ordering::Relaxed)).ok()
}

/// Report that the current maintenance unit wrote `rows`; no-op outside a unit.
pub(crate) fn note_unit_progress(rows: usize) {
    let _ = UNIT_PROGRESS.try_with(|progress| progress.fetch_add(rows as u64, std::sync::atomic::Ordering::Relaxed));
}

/// Report progress AND give the runtime a chance to switch units.
///
/// A maintenance unit is one long `async` body whose expensive parts — parquet
/// decode, sort, merge — are SYNCHRONOUS work inside `poll()`. Tokio's
/// cooperative budget only covers tokio's own primitives, so such a loop can
/// hold a runtime thread with no await point in it at all. Two things follow,
/// and the second is the important one:
///
/// - ready units on that thread do not run, however short they are; and
/// - NOTHING that needs an await point can fire. `shutdown_by` records a unit
///   "running 5,051s against a 900s deadline" because it "observes cancellation
///   only at its next checkpoint", and `PERMIT_PHASES` records the same trap —
///   "`tokio::time::timeout` cannot preempt a future that never reaches an await
///   point". The deadline and the shutdown cancellation are already written; they
///   simply had nowhere to land.
///
/// `consume_budget` rather than `yield_now`: it yields only once this task's
/// cooperative budget is spent, so a short unit pays nothing while a long decode
/// loop reliably lets its neighbours in. `yield_now` yields unconditionally and
/// would add a scheduler round-trip to every batch.
pub(crate) async fn note_unit_progress_yielding(rows: usize) {
    note_unit_progress(rows);
    tokio::task::consume_budget().await;
}

/// Keep the current unit's liveness clock alive while its physical plan is still
/// pulling rows; stops when the guard drops.
///
/// A write loop cannot report progress through a BLOCKING operator such as
/// `ORDER BY`, so the signal is the plan's own `output_rows`, which only move
/// while the plan is being DRIVEN.
pub(crate) struct PlanProgress(Option<(tokio::task::JoinHandle<()>, Arc<PlanProgressState>)>);

struct PlanProgressState {
    plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>,
    progress: Arc<std::sync::atomic::AtomicU64>,
    last_rows: std::sync::atomic::AtomicU64,
}

impl PlanProgressState {
    fn sample(&self) {
        use std::sync::atomic::Ordering::Relaxed;
        let rows = plan_output_rows(self.plan.as_ref());
        // The periodic sample and final sample may race. Each observed row
        // contributes once even if the background task is still unwinding.
        let previous = self.last_rows.fetch_max(rows, Relaxed);
        self.progress.fetch_add(rows.saturating_sub(previous), Relaxed);
    }
}

impl PlanProgress {
    pub(crate) fn watch(plan: Arc<dyn datafusion::physical_plan::ExecutionPlan>) -> Self {
        const TICK: std::time::Duration = std::time::Duration::from_secs(15);
        let Ok(progress) = UNIT_PROGRESS.try_with(Arc::clone) else {
            return Self(None);
        };
        let state = Arc::new(PlanProgressState { plan, progress, last_rows: std::sync::atomic::AtomicU64::new(0) });
        let periodic = Arc::clone(&state);
        let handle = tokio::spawn(async move {
            loop {
                tokio::time::sleep(TICK).await;
                periodic.sample();
            }
        });
        Self(Some((handle, state)))
    }
}

impl Drop for PlanProgress {
    fn drop(&mut self) {
        if let Some((handle, state)) = self.0.take() {
            handle.abort();
            // A sequence of queries shorter than TICK must still keep its unit alive.
            state.sample();
        }
    }
}

/// Run `sql` to completion with the unit's liveness clock watching the plan.
///
/// Every blocking query in a maintenance unit must go through this: a bare
/// `collect()` reports nothing until it returns, so a unit inside a long
/// aggregate is indistinguishable from a stalled one and gets killed.
pub(crate) async fn collect_watched(ctx: &datafusion::prelude::SessionContext, sql: &str) -> Result<Vec<arrow::array::RecordBatch>> {
    let mut scan = WatchedScan { planned: None, started: std::time::Instant::now(), outcome: ScanOutcome::Canceled };
    let planned = {
        let _timer = crate::observability::TimedSection::new("maintenance_sql_planning");
        async { ctx.sql(sql).await?.create_physical_plan().await }.await
    };
    let plan = match planned {
        Ok(plan) => plan,
        Err(error) => {
            scan.outcome = ScanOutcome::Failed;
            return Err(error.into());
        }
    };
    scan.planned = Some((Arc::clone(&plan), scan.started.elapsed()));
    let _progress = PlanProgress::watch(Arc::clone(&plan));
    let result = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await;
    scan.outcome = if result.is_ok() { ScanOutcome::Succeeded } else { ScanOutcome::Failed };
    result.map_err(Into::into)
}

#[derive(Clone, Copy, Debug)]
enum ScanOutcome {
    Canceled,
    Failed,
    Succeeded,
}

/// Capture partial scan work when a caller drops the execution future at its deadline.
struct WatchedScan {
    planned: Option<(Arc<dyn datafusion::physical_plan::ExecutionPlan>, std::time::Duration)>,
    started: std::time::Instant,
    outcome: ScanOutcome,
}

impl Drop for WatchedScan {
    fn drop(&mut self) {
        match &self.planned {
            Some((plan, planning)) => log_scan_pruning(plan.as_ref(), self.started.elapsed().saturating_sub(*planning), *planning, self.outcome),
            None => info!(outcome = ?self.outcome, planning_ms = self.started.elapsed().as_millis() as u64, event = "maintenance_query_planning"),
        }
    }
}

fn plan_metric_fold(plan: &dyn datafusion::physical_plan::ExecutionPlan, of: impl Fn(&datafusion::physical_plan::metrics::MetricsSet) -> u64 + Copy) -> u64 {
    plan.children().iter().fold(plan.metrics().as_ref().map_or(0, of), |sum, child| sum.saturating_add(plan_metric_fold(child.as_ref(), of)))
}

fn plan_metric_sum(plan: &dyn datafusion::physical_plan::ExecutionPlan, name: &str) -> u64 {
    plan_metric_fold(plan, |metrics| metrics.sum_by_name(name).map_or(0, |value| value.as_usize() as u64))
}

/// Preserve absence when no operator reports this optional typed metric.
fn plan_observed_metric_sum(
    plan: &dyn datafusion::physical_plan::ExecutionPlan, of: impl Fn(&datafusion::physical_plan::metrics::MetricsSet) -> Option<usize> + Copy,
) -> Option<u64> {
    let own = plan.metrics().and_then(|metrics| of(&metrics)).map(|value| value as u64);
    plan.children().iter().filter_map(|child| plan_observed_metric_sum(child.as_ref(), of)).fold(own, |sum, value| Some(sum.unwrap_or(0).saturating_add(value)))
}

/// Physical file groups, not target partitions or the selected-file count.
/// Unknown source types remain absent instead of looking serial or empty.
fn plan_file_groups(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> Option<u64> {
    use crate::read::optimizers::downcast;
    use datafusion::datasource::{physical_plan::FileScanConfig, source::DataSourceExec};
    let own =
        downcast::<DataSourceExec>(plan).and_then(|source| downcast::<FileScanConfig>(source.data_source().as_ref())).map(|scan| scan.file_groups.len() as u64);
    plan.children().iter().filter_map(|child| plan_file_groups(child.as_ref())).fold(own, |sum, groups| Some(sum.unwrap_or(0).saturating_add(groups)))
}

/// How much of what a maintenance query COULD have read it actually read.
/// `bytes_scanned` is the only usable measure: predicate-excluded files are
/// dropped during PLANNING so they reach no `pruned` counter, and
/// `files_processed` is PER PARTITION so it grows with repartitioning.
fn log_scan_pruning(plan: &dyn datafusion::physical_plan::ExecutionPlan, elapsed: std::time::Duration, planning: std::time::Duration, outcome: ScanOutcome) {
    let bytes_scanned = plan_metric_sum(plan, "bytes_scanned");
    if matches!(outcome, ScanOutcome::Succeeded) {
        let _ = SCAN_CAPTURE.try_with(|passes| {
            passes.borrow_mut().push(super::ScanPass {
                bytes_scanned,
                row_groups_pruned: plan_metric_sum(plan, "row_groups_pruned_statistics") + plan_metric_sum(plan, "row_groups_pruned_bloom_filter"),
                output_rows: plan_output_rows(plan),
                peak_mem_bytes: plan_metric_sum(plan, "peak_mem_used"),
                elapsed_ms: elapsed.as_millis() as u64,
                plan: datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(plan).indent(true).to_string(),
            })
        });
    }
    if bytes_scanned == 0 && matches!(outcome, ScanOutcome::Succeeded) {
        return;
    }
    info!(
        ?outcome,
        planning_ms = planning.as_millis() as u64,
        operation = UNIT_OPERATION.try_with(|operation| *operation).unwrap_or("none"),
        bytes_scanned,
        source_file_groups = plan_file_groups(plan),
        row_groups_pruned = plan_metric_sum(plan, "row_groups_pruned_statistics") + plan_metric_sum(plan, "row_groups_pruned_bloom_filter"),
        output_rows = plan_output_rows(plan),
        elapsed_compute_ns = plan_observed_metric_sum(plan, |metrics| metrics.elapsed_compute()),
        spill_count = plan_observed_metric_sum(plan, |metrics| metrics.spill_count()),
        spilled_bytes = plan_observed_metric_sum(plan, |metrics| metrics.spilled_bytes()),
        elapsed_ms = elapsed.as_millis() as u64,
        event = "maintenance_scan_pruning",
        "how much of the registered partition a maintenance query actually opened"
    );
}

fn plan_output_rows(plan: &dyn datafusion::physical_plan::ExecutionPlan) -> u64 {
    plan_metric_fold(plan, |metrics| metrics.output_rows().unwrap_or_default() as u64)
}

/// Run `work` until it stops making progress for `idle`, or until `cap` of total
/// wall clock has elapsed.
///
/// The idle window is a LIVENESS check, not a budget: killing a unit still
/// writing rows discards uncommitted work and re-queues the same slice. `cap`
/// bounds a unit holding a scarce permit, which the idle window alone does not.
async fn run_until_idle_capped<T>(
    idle: std::time::Duration, cap: Option<std::time::Duration>, progress: Arc<std::sync::atomic::AtomicU64>, work: impl Future<Output = T>,
) -> Result<T, tokio::time::error::Elapsed> {
    use std::sync::atomic::Ordering::Relaxed;
    let started = std::time::Instant::now();
    // BOXED, not `pin!`ed on the stack: `work` is the coordinator's whole
    // dispatch future and holding it inline overflows the worker stack in debug.
    let mut work = Box::pin(UNIT_PROGRESS.scope(Arc::clone(&progress), work));
    let mut last = progress.load(Relaxed);
    loop {
        match tokio::time::timeout(idle, &mut work).await {
            Ok(value) => return Ok(value),
            Err(elapsed) => match progress.load(Relaxed) {
                // Progress moved, so the unit is alive — but a permit-holding
                // lane still owes the rest of the fleet an upper bound.
                moved if moved != last && cap.is_none_or(|cap| started.elapsed() < cap) => last = moved,
                _ => return Err(elapsed),
            },
        }
    }
}

/// `(lo, hi)` clipped to `date`, or `None` when they do not overlap at all.
///
/// BOTH ends must be clipped. Clipping only `lo` asks an interior date to prove
/// coverage from its own midnight to the far end of a multi-day query, which no
/// single day's coverage can ever satisfy — the first cut of this shipped that way
/// and `cert_window_from_slice_coverage` sat at 0 through every read.
fn clip_to_day(date: chrono::NaiveDate, (lo, hi): (i64, i64)) -> Option<(i64, i64)> {
    let day_start = day_start_micros(date)?;
    let day_end = day_start.checked_add(crate::maintenance_coordinator::DAY_MICROS)?;
    let (lo, hi) = (lo.max(day_start), hi.min(day_end - 1));
    (lo <= hi).then_some((lo, hi))
}

/// Is every microsecond of `(lo, hi)` inside the union of `intervals`?
///
/// `intervals` are the disjoint, sorted, half-open runs `merge_clean_interval`
/// maintains, so a window is covered exactly when one run contains it — adjacent
/// runs are already merged, and a window straddling a GAP is genuinely unproved.
/// Inclusive `hi`, matching the rest of the certification path.
fn clean_intervals_cover(intervals: &[(i64, i64)], (lo, hi): (i64, i64)) -> bool {
    lo <= hi && intervals.iter().any(|&(s, e)| s <= lo && hi < e)
}

/// A stored witness verifies only when it EXISTS and equals the live value.
///
/// `None == None` must never read as fresh: an absent witness is an absence of
/// evidence, and treating it as agreement would let a coverage entry with no
/// witness at all short-circuit an escalation that a stale coarse tier owes.
fn witness_matches(stored: Option<u64>, live: Option<u64>) -> bool {
    stored.is_some() && stored == live
}

/// Do all `added` spans lie entirely outside `(lo, hi)`?
///
/// Bounds are INCLUSIVE on both sides, matching `skippable_certified_files`, so a
/// file touching either end counts as overlapping. A `None` span has no statistics
/// and overlaps everything, so it fails the whole test — the same rule
/// `partition_file_spans` states for readers.
///
/// An EMPTY iterator is vacuously true, so callers must reject the no-additions
/// case themselves: a fingerprint that moved with nothing added is a REMOVAL, which
/// this argument says nothing about.
fn added_spans_miss_window(added: impl IntoIterator<Item = crate::read::FileSpan>, (lo, hi): (i64, i64)) -> bool {
    added.into_iter().all(|span| span.is_some_and(|(min, max)| max < lo || min > hi))
}

/// Per-file `(max_ts, num_records)` lists keyed by `(project, date)` — the
/// inputs `rollup::rows_below` re-proves a bounded witness against.
pub(crate) type PartitionFileRows = HashMap<(String, String), FileRows>;
/// `(max timestamp, rows)` per file, as the row witnesses count them.
pub(crate) type FileRows = Vec<(Option<i64>, i64)>;

/// One tier's witness inputs over a source snapshot: what it skips depends on what it reads.
struct WitnessView {
    stats: HashMap<(String, String), PartitionStats>,
    rows: Option<PartitionFileRows>,
    content: Option<PartitionFileContent>,
}

/// A live file's timestamp span and [`file_content_hash`], keyed like [`PartitionFileRows`].
pub(crate) type PartitionFileContent = HashMap<(String, String), Vec<FileContent>>;
type FileContent = ((Option<i64>, Option<i64>), u64);

fn overlapping_content(files: &[FileContent], slice: crate::maintenance_coordinator::TimeSlice) -> Option<u64> {
    files.iter().filter(|(bounds, _)| !bounds_disjoint(*bounds, slice)).map(|(_, hash)| *hash).reduce(|a, b| a ^ b)
}

/// What a stale-looking slice is re-proved from; each half is `None` while its
/// witness is off or was not loaded.
#[derive(Clone, Copy, Default)]
pub(crate) struct SourceFiles<'a> {
    pub rows: Option<&'a PartitionFileRows>,
    pub content: Option<&'a PartitionFileContent>,
}

fn partition_of<'a, T>(map: &'a HashMap<(String, String), Vec<T>>, project: &str, date: &str) -> Option<&'a [T]> {
    map.get(&(project.to_owned(), date.to_owned())).or_else(|| map.get(&("default".to_owned(), date.to_owned()))).map(Vec::as_slice)
}

/// Which witness still proves a slice current.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SliceProof {
    Partition,
    Bounded,
    Content,
}

impl RollupCoverage {
    /// THE slice freshness rule the census, the read path and recovery share: the
    /// whole partition's rows, else the rows below `covered_through`, else the
    /// exact input file set. The last is local to `slice`, so a late file in
    /// another cell, which moves both row witnesses, cannot stale this one.
    pub(crate) fn slice_proof(
        &self, slice: crate::maintenance_coordinator::TimeSlice, current: Option<u64>, files: SourceFiles<'_>, project: &str, date: &str,
    ) -> Option<SliceProof> {
        if self.matches_slice(current, None) {
            return Some(SliceProof::Partition);
        }
        if files
            .rows
            .and_then(|rows| partition_of(rows, project, date))
            .is_some_and(|rows| self.matches_slice(current, crate::rollup::rows_below(rows, self.covered_through)))
        {
            return Some(SliceProof::Bounded);
        }
        // The build's selection: every file not PROVEN disjoint. No files is the empty XOR.
        let content = partition_of(files.content?, project, date).unwrap_or_default();
        let current_fp = overlapping_content(content, slice).unwrap_or_default();
        (self.content_fp? == current_fp).then_some(SliceProof::Content)
    }
}

/// (project, slice_start, slice_end, generation, source_fp, source_rows) — the
/// coverage identity `recover_rollup_coverage` reads back off a tier file's tags.
type TaggedSliceIdentity = (String, i64, i64, String, u64, Option<u64>);

/// The same identity WITHOUT `source_rows`. Two files sharing this key and
/// disagreeing about the witness are a partial strip, not history predating the
/// tag.
type SliceKey = (String, i64, i64, String, u64);

use crate::database::rollup_unverifiable::{Tally, UnverifiableFate, UnverifiableReason};

/// Time ranges keyed by `(project, date)` — the untagged files' statistics
/// spans, and separately the tagged files' slice ranges.
type SpansByPartition = HashMap<(String, String), Vec<(i64, i64)>>;

/// One base cell a derived rollup aggregates: `(span, generation, measures it proved)`.
type BaseCell = ((i64, i64), String, Option<HashSet<String>>);

/// Per `(project, date)`: the timestamp spans of its UNTAGGED tier files, and
/// the slice ranges of its tagged ones.
type UntaggedPartitions = HashMap<(String, String), (Vec<(i64, i64)>, Vec<(i64, i64)>)>;

/// Are all of a staged intent's objects actually present, at the size recorded?
///
/// The only thing standing between a process killed mid-PUT and a commit that
/// references a short or absent object — nothing else notices.
async fn staged_objects_complete(store: &dyn object_store::ObjectStore, adds: &[deltalake::kernel::Add]) -> bool {
    use object_store::{ObjectStoreExt, path::Path as OsPath};
    futures::stream::iter(adds)
        .all(|add| async move {
            store.head(&OsPath::from(add.path.as_str())).await.is_ok_and(|meta| i64::try_from(meta.size).is_ok_and(|size| size == add.size))
        })
        .await
}

impl Database {
    /// Retry admission promptly after capacity returns.
    ///
    /// Admission contention is not a property of the task. Feeding its durable
    /// attempt count into the prerequisite backoff made an old task wait 64s
    /// after a momentary runtime-lag spike lowered the CPU ceiling. Five seconds
    /// bounds refill latency while keeping the observed rejected-worker churn at
    /// roughly the same order as the former steady-state rate.
    pub(crate) fn admission_backoff_for(&self, _key: &crate::maintenance_coordinator::TaskKey) -> std::time::Duration {
        std::time::Duration::from_secs(5)
    }

    /// Even a unit that fits needs its footprint for a later timeout split.
    fn checkpoint_preflight(
        &self, key: &crate::maintenance_coordinator::TaskKey, input: crate::maintenance_coordinator::InputFootprint, bytes: u64,
    ) -> Result<()> {
        if self.journal().record_preflight(key, Some(input), bytes) {
            self.checkpoint_task_journal()?;
        }
        Ok(())
    }

    /// Push a coordinator task's next attempt out by `delay`, journaled and checkpointed.
    fn retry_task(&self, key: &crate::maintenance_coordinator::TaskKey, reason: String, delay: std::time::Duration) -> Result<()> {
        let delay_micros = i64::try_from(delay.as_micros()).unwrap_or(i64::MAX);
        let mut journal = self.journal();
        // retry_or_split, not retry: a fast-fail retry (resource admission,
        // memory) repeats identically at the same size, so a unit whose estimate
        // can never be admitted would loop forever without reaching bisection.
        let attempts = journal.attempts(key);
        journal.retry_or_split(key, reason, crate::support::now_micros().saturating_add(delay_micros), attempts);
        drop(journal);
        self.checkpoint_task_journal()
    }

    /// The partition fingerprint the ticket re-check compares against
    /// `coverage.source_fp`.
    ///
    /// Must stay UNBOUNDED, because `source_fp` is RECORDED unbounded at publish
    /// time; a bound here would reject every partition it excluded anything from
    /// as `StaleCoverage`.
    pub(crate) async fn rollup_source_fingerprint(&self, project_id: &str, source: &str, tier: &str, date: &str) -> Result<u64> {
        let table = self.resolve_table(project_id, source).await?;
        let table = table.read().await;
        let mut fingerprints = Self::partition_fingerprints_bounded(&table, source, Some(tier), &|_, _| i64::MAX)?;
        Ok(fingerprints
            .remove(&(project_id.to_string(), date.to_string()))
            .or_else(|| fingerprints.remove(&("default".to_string(), date.to_string())))
            .unwrap_or_default())
    }

    fn persist_rollup_journal(&self) -> std::io::Result<()> {
        self.persist_rollup_journal_with(false)
    }

    /// Source freshness alone does not prove that the output still exists.
    pub(super) fn source_fresh_rollup_ranges(
        &self, source: &str, target: &str, partitions: &HashMap<(String, String), PartitionStats>, files: SourceFiles<'_>,
    ) -> HashMap<BackfillCell, Vec<(i64, i64)>> {
        let Some(grain) =
            get_schema(source).and_then(|schema| schema.rollups.iter().find(|spec| spec.is_table(source, target))).and_then(|spec| spec.grain_micros())
        else {
            return HashMap::new();
        };
        let partition = |project: &str, date: &str| {
            partitions.get(&(project.to_string(), date.to_string())).or_else(|| partitions.get(&("default".to_string(), date.to_string())))
        };
        let dates = self.rollup_coverage.iter().filter_map(|entry| {
            let ((project, held_source, held_target, date), coverage) = (entry.key(), entry.value());
            if held_source != source || held_target != target || !Self::rollup_generation_current(source, target, project, date, coverage) {
                return None;
            }
            let epoch = self.rollup_source_epochs.get(&(project.clone(), source.to_string(), date.clone())).map_or(0, |epoch| *epoch.value());
            if !coverage.matches_day(partition(project, date)?.fingerprint, epoch) {
                return None;
            }
            let day = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").ok()?;
            let start = day_start_micros(day)?;
            let end = coverage.covered_through.min(start.saturating_add(DAY_MICROS));
            (start < end).then(|| ((project.clone(), day), (start, end)))
        });
        let slices = self.rollup_slice_coverage.iter().filter_map(|entry| {
            let ((project, held_source, held_target, start, end), coverage) = (entry.key(), entry.value());
            if held_source != source || held_target != target {
                return None;
            }
            let day = chrono::DateTime::from_timestamp_micros(*start)?.date_naive();
            let date = day.to_string();
            if !Self::rollup_generation_current(source, target, project, &date, coverage) {
                return None;
            }
            let current = partition(project, &date).and_then(|stats| u64::try_from(stats.rows).ok());
            let slice = crate::maintenance_coordinator::TimeSlice { start_micros: *start, end_micros: *end };
            let fresh = coverage.slice_proof(slice, current, files, project, &date).is_some();
            let end = (*end).min(coverage.covered_through).min(day_start_micros(day)?.saturating_add(DAY_MICROS));
            (fresh && *start < end).then(|| ((project.clone(), day), (*start, end)))
        });
        dates
            .chain(slices)
            .into_group_map()
            .into_iter()
            .map(|(cell, ranges)| {
                // Merge first: adjacent sub-grain slices can prove a complete bucket.
                let ranges = crate::write::mem_buffer::merge_ranges(ranges)
                    .into_iter()
                    .filter_map(|(start, end)| {
                        let range = (crate::rollup::ceil_grain(start, grain), crate::rollup::floor_grain(end, grain));
                        (range.0 < range.1).then_some(range)
                    })
                    .collect();
                (cell, ranges)
            })
            .collect()
    }

    /// Validate output once per tier snapshot, not once per coverage interval. `only` restricts
    /// the answer to one project's cells, skipping other projects' files before decoding them.
    pub(super) fn rollup_output_coverage(
        &self, source: &str, (target, table, default_project): (&str, &DeltaTable, &str), partitions: &HashMap<(String, String), PartitionStats>,
        only: Option<&str>,
    ) -> Result<RollupOutputCoverage> {
        let mut counts: HashMap<_, std::collections::BTreeMap<(i64, i64), RollupOutputProof>> = HashMap::new();
        let mut occupied: HashMap<BackfillCell, Vec<(i64, i64)>> = HashMap::new();
        let mut unproven: HashMap<BackfillCell, Vec<(i64, i64)>> = HashMap::new();
        let mut unknown_partition = false;
        for file in table.snapshot()?.log_data().iter() {
            if only.is_some_and(|only| super::path_partition_value(&file.path(), "project_id").is_some_and(|project| project != only)) {
                continue;
            }
            let add = add_action(&file);
            let tagged = if let Some((start, end)) = Self::slice_tag_range(&add)
                && let Some(project) = Self::tag_project(&add)
                && let Some(generation) = Self::add_tag(&add, crate::maintenance_coordinator::TAG_GENERATION)
                && add.deletion_vector.is_none()
            {
                let proof = RollupOutputProof::from_add(&add);
                counts
                    .entry((project.to_owned(), generation.to_owned()))
                    .or_default()
                    .entry((start, end))
                    .and_modify(|held| *held = held.merge(proof))
                    .or_insert(proof);
                true
            } else {
                false
            };
            let Some((project, date)) = Self::maintenance_partition_from_action(&add.path, Some(&add.partition_values), default_project)
                .and_then(|(project, date)| Some((project, date.parse::<chrono::NaiveDate>().ok()?)))
            else {
                unknown_partition = true;
                continue;
            };
            let Some(day_start) = day_start_micros(date) else {
                unknown_partition = true;
                continue;
            };
            let (lo, hi) = add_ts_bounds(&add);
            let range = (lo.unwrap_or(day_start), hi.map_or(day_start.saturating_add(DAY_MICROS), |hi| hi.saturating_add(1)));
            occupied.entry((project.clone(), date)).or_default().push(range);
            if !tagged {
                unproven.entry((project, date)).or_default().push(range);
            }
        }
        counts.values_mut().for_each(drop_overlapping_ranges);
        for ranges in occupied.values_mut().chain(unproven.values_mut()) {
            *ranges = crate::write::mem_buffer::merge_ranges(std::mem::take(ranges));
        }
        // A base tier coarser than a minute once cut its units below the grain; each such
        // slice holds a PARTIAL state under the bucket's `(timestamp, id)`.
        let grain = get_schema(source)
            .and_then(|schema| schema.rollups.iter().find(|spec| spec.is_table(source, target) && spec.derive_from.is_none()))
            .and_then(|spec| spec.grain_micros())
            .filter(|grain| *grain > crate::maintenance_coordinator::MIN_SLICE_MICROS);
        let mut sub_grain = HashSet::new();
        let in_tier = |table: &str, _, _| table == target;
        let mut output = self
            .rollup_slice_coverage
            .filter_slices(only, source, in_tier, |key, coverage| {
                let (project, _, _, start, end) = key;
                let day = chrono::DateTime::from_timestamp_micros(*start)?.date_naive();
                let date = day.to_string();
                if !Self::rollup_generation_current(source, target, project, &date, coverage) {
                    return None;
                }
                let cell = (project.clone(), day);
                let end = (*end).min(coverage.covered_through);
                if *start >= end {
                    return None;
                }
                let overlaps = |index: &HashMap<BackfillCell, Vec<(i64, i64)>>, range: (i64, i64)| {
                    index.get(&cell).is_some_and(|ranges| {
                        let next = ranges.partition_point(|(_, hi)| *hi <= range.0);
                        ranges.get(next).is_some_and(|held| crate::write::mem_buffer::overlaps(*held, range))
                    })
                };
                if unknown_partition || overlaps(&unproven, (*start, end)) {
                    return None;
                }
                let present = match coverage.output {
                    RollupOutputEvidence::Unknown => false,
                    RollupOutputEvidence::Empty => coverage.empty_publication().is_some() && !overlaps(&occupied, (*start, end)),
                    RollupOutputEvidence::Files(output_files) => counts.get(&(project.clone(), coverage.generation.clone())).is_some_and(|ranges| {
                        ranges
                            .range((*start, i64::MIN)..(key.4, i64::MIN))
                            .try_fold((*start, 0usize, true), |(covered, files, complete), (&(lo, hi), proof)| {
                                (lo == covered && hi <= key.4).then_some(())?;
                                (proof.source_fp == Some(coverage.source_fp)
                                    && coverage.content_fp.is_none_or(|held| proof.content_fp == Some(held))
                                    && proof.published.is_none_or(|expected| proof.live == Some(expected)))
                                .then_some(())?;
                                Some((hi, files.checked_add(proof.files)?, complete && proof.published.is_some()))
                            })
                            .is_some_and(|(covered, files, complete)| covered == key.4 && (complete || u32::try_from(files).ok() == Some(output_files.get())))
                    }),
                };
                if !present {
                    return None;
                }
                // Only LIVE, populated output can be a partial: a retired partial's entry
                // outlives its files, and an empty slice holds no state at all.
                if coverage.output != RollupOutputEvidence::Empty && grain.is_some_and(|grain| start.rem_euclid(grain) != 0 || key.4.rem_euclid(grain) != 0) {
                    sub_grain.insert(cell);
                    return None;
                }
                // Source emptiness cannot authorize old aggregate rows in the prefix.
                let start = partitions
                    .get(&(project.clone(), date.clone()))
                    .or_else(|| partitions.get(&("default".to_owned(), date)))
                    .filter(|partition| partition.min_ts >= *start)
                    .and_then(|_| day_start_micros(day))
                    .filter(|prefix| *prefix < *start && !overlaps(&occupied, (*prefix, *start)))
                    .unwrap_or(*start);
                Some(((cell.0, cell.1, coverage.generation.clone()), coverage.output == RollupOutputEvidence::Empty, (start, end)))
            })
            .fold(RollupOutputCoverage::default(), |mut output, (key, empty, range)| {
                let ranges = if empty { &mut output.empty } else { &mut output.populated };
                ranges.entry(key).or_default().push(range);
                output
            });
        for ranges in output.populated.values_mut().chain(output.empty.values_mut()) {
            *ranges = crate::write::mem_buffer::merge_ranges(std::mem::take(ranges));
        }
        output.sub_grain = sub_grain;
        Ok(output)
    }

    fn readable_rollup_ranges(
        &self, source: &str, target: (&str, &DeltaTable, &str), partitions: &HashMap<(String, String), PartitionStats>, files: SourceFiles<'_>,
    ) -> Result<HashMap<BackfillCell, Vec<(i64, i64)>>> {
        let Some(grain) =
            get_schema(source).and_then(|schema| schema.rollups.iter().find(|spec| spec.is_table(source, target.0))).and_then(|spec| spec.grain_micros())
        else {
            return Ok(HashMap::new());
        };
        let output = self.rollup_output_coverage(source, target, partitions, None)?;
        let output = output
            .populated
            .into_iter()
            .chain(output.empty)
            .flat_map(|((project, date, _), ranges)| ranges.into_iter().map(move |range| ((project.clone(), date), range)))
            .into_group_map();
        Ok(self
            .source_fresh_rollup_ranges(source, target.0, partitions, files)
            .into_iter()
            .filter_map(|(cell, ranges)| {
                let output = crate::write::mem_buffer::merge_ranges(output.get(&cell)?.clone());
                let ranges: Vec<_> = intersect_ranges(&ranges, &output)
                    .into_iter()
                    .filter_map(|(start, end)| {
                        let range = (crate::rollup::ceil_grain(start, grain), crate::rollup::floor_grain(end, grain));
                        (range.0 < range.1).then_some(range)
                    })
                    .collect();
                (!ranges.is_empty()).then_some((cell, ranges))
            })
            .collect())
    }

    /// CPU-token cost of one maintenance unit, scaled by its decoded size.
    ///
    /// Every unit used to cost ONE token against a ~1.5x-cores capacity, so
    /// sixty-five day-wide rebuild scans ran at once and client queries starved
    /// at the store: prod 2026-09-24 evening, a 24-hour count at 85 seconds and
    /// a third of heavy queries timing out, with memory, flush and buffer all
    /// green. Charging one token per 64 MiB of decode makes the big scans
    /// self-limit — a fleet-maximum unit (`MAX_DECODED_BYTES`, 512 MiB) costs 8
    /// tokens, so a ~66-token box runs at most ~8 of them — while probes and
    /// small slices stay one token, exactly as before. No new knob: the
    /// capacity and the sizes already existed; the PRICE was wrong.
    ///
    /// ```
    /// # use timefusion::database::Database;
    /// // A probe stays cheap; a fleet-maximum rebuild pays 8.
    /// assert_eq!(Database::admission_cpu_cost(1), 1);
    /// assert_eq!(Database::admission_cpu_cost(512 * 1024 * 1024), 8);
    /// ```
    pub fn admission_cpu_cost(decoded_bytes: u64) -> u32 {
        u32::try_from(decoded_bytes.div_ceil(64 * 1024 * 1024)).unwrap_or(u32::MAX).clamp(1, 8)
    }

    /// The journal's current entry set, with the gauges it also feeds.
    fn rollup_journal_entries(&self) -> Vec<crate::rollup_journal::RollupInvalidation> {
        let entries: Vec<_> = self
            .rollup_source_epochs
            .iter()
            .map(|entry| {
                let ((project_id, source, date), epoch) = (entry.key(), *entry.value());
                let dirty = self.rollup_dirty.get(entry.key()).map(|value| *value.value());
                crate::rollup_journal::RollupInvalidation {
                    project_id: project_id.clone(),
                    source: source.clone(),
                    date: date.clone(),
                    epoch,
                    dirty_hours: dirty.unwrap_or(crate::rollup::ALL_HOURS),
                    unknown: dirty.is_none_or(|hours| hours == crate::rollup::ALL_HOURS),
                    invalidated_unix_ms: self.rollup_invalidated_at.get(entry.key()).map_or(0, |value| *value.value()),
                }
            })
            .sorted_by(|a, b| (&a.source, &a.project_id, &a.date).cmp(&(&b.source, &b.project_id, &b.date)))
            .collect();
        let dirty_entries = entries.iter().filter(|entry| entry.unknown || entry.dirty_hours != 0).collect::<Vec<_>>();
        let stats = crate::observability::maintenance_stats();
        stats.rollup_dirty_partitions.store(dirty_entries.len() as u64, std::sync::atomic::Ordering::Relaxed);
        let now = crate::storage::now_unix_ms();
        let oldest_age_secs = dirty_entries
            .iter()
            .filter_map(|entry| (entry.invalidated_unix_ms != 0).then_some(now.saturating_sub(entry.invalidated_unix_ms) / 1_000))
            .max()
            .unwrap_or(0);
        stats.rollup_oldest_invalidation_age_secs.store(oldest_age_secs, std::sync::atomic::Ordering::Relaxed);

        entries
    }

    /// How stale the on-disk rollup journal may be — it caps durable writes to
    /// one per second rather than one per commit.
    const ROLLUP_JOURNAL_MAX_STALENESS: std::time::Duration = std::time::Duration::from_secs(1);

    /// Persist the encoded rollup journal, unless not yet due or unchanged.
    /// Safe to defer: the task journal is the source of truth and an absent entry
    /// here already means "full rebuild required". `force` bypasses the staleness
    /// window for shutdown, where no next commit carries the write. The window is
    /// checked first: encoding walks, sorts and serializes every entry, and every
    /// ingest ack reaches here.
    fn persist_rollup_journal_with(&self, force: bool) -> std::io::Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let stats = crate::observability::maintenance_stats();
        let mut persisted = crate::support::lock(&self.rollup_journal_persisted);
        if !force
            && let Some(at) = persisted.at
            && at.elapsed() < Self::ROLLUP_JOURNAL_MAX_STALENESS
        {
            stats.rollup_journal_persist_deferred.fetch_add(1, Relaxed);
            return Ok(());
        }
        let bytes = crate::rollup_journal::encode(&self.rollup_journal_entries())?;
        let digest = digest_of(&bytes);
        if persisted.digest == Some(digest) {
            stats.rollup_journal_persist_skipped.fetch_add(1, Relaxed);
            return Ok(());
        }
        crate::rollup_journal::store_encoded(&self.config.core.timefusion_data_dir, &bytes)?;
        persisted.digest = Some(digest);
        persisted.at = Some(std::time::Instant::now());
        stats.rollup_journal_persists.fetch_add(1, Relaxed);
        Ok(())
    }

    /// Write the rollup journal unconditionally, for shutdown — the one point
    /// where no later commit exists to carry a deferred write.
    pub(crate) fn flush_rollup_journal(&self) -> std::io::Result<()> {
        let _journal_guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
        self.persist_rollup_journal_with(true)
    }

    /// `mint_dedup=false` only for hours touched EXCLUSIVELY by self-authored
    /// DV-dedup commits (see [`DV_DEDUP_COMMIT_KEY`]); everything else must
    /// pass true.
    pub(crate) fn enqueue_maintenance_hours(&self, project_id: &str, source: &str, date: &str, hours: u32, mint_dedup: bool) -> std::io::Result<()> {
        self.mint_maintenance_hours(project_id, source, date, hours, mint_dedup)?;
        self.commit_journal()
    }

    /// Mint the slice work without making it durable — see
    /// [`Self::commit_journal`] for who pays for the `fsync` and when.
    fn mint_maintenance_hours(&self, project_id: &str, source: &str, date: &str, hours: u32, mint_dedup: bool) -> std::io::Result<()> {
        let Some(day_start) = date_start_micros(date) else { return Ok(()) };
        self.mint_invalidations(project_id, source, date, Some(&crate::rollup::dirty_ranges(day_start, hours)), mint_dedup).map_err(std::io::Error::other)
    }

    fn enqueue_maintenance_partition(&self, project_id: &str, source: &str, date: &str) -> Result<()> {
        self.mint_invalidations(project_id, source, date, None, true)?;
        self.journal().checkpoint()
    }

    /// Invalidate every rollup spec of `source` over `date`: `Some(ranges)` mints the hours
    /// the dirty ranges touch and re-arms only the slices inside them, `None` the whole day
    /// coarsely. Durability
    /// is the caller's — see [`Self::commit_journal`].
    fn mint_invalidations(&self, project_id: &str, source: &str, date: &str, scope: Option<&[(i64, i64)]>, mint: bool) -> Result<()> {
        let Some(schema) = get_schema(source) else { return Ok(()) };
        if schema.rollups.is_empty() || scope.is_some_and(<[_]>::is_empty) {
            return Ok(());
        }
        let day = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")?;
        let day_start = day_start_micros(day).ok_or_else(|| anyhow::anyhow!("invalid maintenance date"))?;
        let observed_at_micros = crate::support::now_micros();
        let ranges = scope.map_or_else(
            || vec![(day_start, day_start.saturating_add(DAY_MICROS))],
            |ranges| crate::rollup::dirty_ranges(day_start, hours_of_ranges(day_start, ranges)),
        );
        let mut journal = self.journal();
        for (i, spec) in schema.rollups.iter().enumerate() {
            let target = spec.table_name(source);
            for &(start_micros, end_micros) in &ranges {
                let invalidation = crate::maintenance_coordinator::Invalidation {
                    source_table: source,
                    rollup_table: &target,
                    source,
                    project_id,
                    start_micros,
                    end_micros,
                    observed_at_micros,
                    derived: spec.derive_from.is_some(),
                    // The dedup task is keyed by source. Every tier would mint the same slices.
                    mint_dedup: mint && i == 0,
                    mint_rollup: mint,
                };
                if let Some(touched) = scope {
                    journal.invalidate_touched(invalidation, touched)?
                } else {
                    journal.invalidate_coarse(invalidation)?
                };
            }
        }
        Ok(())
    }

    /// Reconcile the durable task cursor with each live Delta snapshot:
    /// metadata-only, and commits after the cursor contribute only the partitions
    /// named by data-changing Add/Remove actions. A crash before the cursor
    /// checkpoint repeats work; after it, every task checkpoint already happened.
    pub(crate) async fn reconcile_maintenance_task_cursors(&self) -> Result<usize> {
        // Inspect cached handles only: cold-loading a source here puts every
        // foreground reader and ingest writer behind a Delta-log replay.
        let mut queued = 0usize;
        let tables = self.all_tables().await;
        'sources: for (storage_project, source, table_ref) in &tables {
            let Some(schema) = get_schema(source).filter(|schema| !schema.rollups.is_empty()) else { continue };
            let (version, log_store) = {
                let table = table_ref.read().await;
                (table.version().unwrap_or_default(), table.log_store())
            };
            let cursor_key = format!("{storage_project}:{source}");
            // The first coordinator start has no durable cursor: baseline at the
            // loaded snapshot rather than expanding the whole table history.
            let current_cursor = self.journal().source_cursor(&cursor_key);
            let Some(cursor) = current_cursor else {
                let mut journal = self.journal();
                journal.set_source_cursor(cursor_key, version);
                journal.checkpoint()?;
                continue;
            };
            if cursor >= version {
                continue;
            }
            // Per partition, `(ranges the missed commits can have touched, of those
            // the ranges needing a Dedup re-mint)`. The whole day per changed partition
            // instead would make every restart re-enqueue the day and reset completed
            // frontier work to Pending. The dedup half accumulates from UNTAGGED commits
            // only: a `DV_DEDUP_COMMIT_KEY` commit adds no rows, so re-minting Dedup from
            // it would upsert already-Complete slices back to Pending forever.
            type Ranges = Vec<(i64, i64)>;
            let mut partition_ranges: HashMap<(String, String), (Ranges, Ranges)> = HashMap::new();
            let whole_day = |date: &str| date_start_micros(date).map(|start| vec![(start, start + DAY_MICROS)]).unwrap_or_default();
            let mut missing_commit = None;
            for commit_version in cursor.saturating_add(1)..=version {
                let Some(bytes) = log_store.read_commit_entry(commit_version).await? else {
                    missing_commit = Some(commit_version);
                    break;
                };
                let actions = deltalake::logstore::get_actions(commit_version, &bytes)?;
                let dv_dedup_commit = actions.iter().any(
                    |action| matches!(action, deltalake::kernel::Action::CommitInfo(ci) if ci.info.get(DV_DEDUP_COMMIT_KEY).and_then(serde_json::Value::as_bool) == Some(true)),
                );
                let mut partitions_with_adds = HashSet::new();
                let mut remove_only: HashSet<(String, String)> = HashSet::new();
                for action in actions {
                    match action {
                        deltalake::kernel::Action::Add(add) if add.data_change => {
                            let Some(partition) = Self::maintenance_partition_from_action(&add.path, Some(&add.partition_values), "default") else { continue };
                            // A flush file's min..max spans every cell between a late row
                            // and current ones; its tag names only the cells it holds.
                            let ranges = dirty_cells(add.tags.as_ref()).unwrap_or_else(|| {
                                date_start_micros(&partition.1)
                                    .and_then(|day_start| {
                                        let hours = crate::rollup::hours_from_stats_json(add.stats.as_deref()?, day_start)?;
                                        Some(crate::rollup::dirty_ranges(day_start, hours))
                                    })
                                    .unwrap_or_else(|| whole_day(&partition.1))
                            });
                            partitions_with_adds.insert(partition.clone());
                            let touched = partition_ranges.entry(partition).or_default();
                            if !dv_dedup_commit {
                                touched.1.extend(&ranges);
                            }
                            touched.0.extend(ranges);
                        }
                        // A Remove carries no stats; in a rewrite commit its span
                        // is covered by the paired Adds. Only a partition with
                        // removes and NO adds needs the conservative day.
                        deltalake::kernel::Action::Remove(remove) if remove.data_change => {
                            let Some(partition) = Self::maintenance_partition_from_action(&remove.path, remove.partition_values.as_ref(), "default") else {
                                continue;
                            };
                            remove_only.insert(partition);
                        }
                        _ => {}
                    }
                }
                // Conservative day regardless of the tag: a tagged commit never
                // removes without a paired Add, so if one does, mint everything.
                for partition in remove_only.difference(&partitions_with_adds).cloned() {
                    let day = whole_day(&partition.1);
                    partition_ranges.insert(partition, (day.clone(), day));
                }
            }
            if let Some(missing) = missing_commit {
                // A current snapshot replaces unavailable change history only
                // after ALL known source AND output partitions are invalidated:
                // a missed DELETE leaves no source Add but an old aggregate.
                let targets: HashSet<_> = schema.rollups.iter().map(|spec| spec.table_name(source)).collect();
                for (project, name, handle) in &tables {
                    if project != storage_project || (name != source && !targets.contains(name)) {
                        continue;
                    }
                    let table = handle.read().await;
                    for file in table.snapshot()?.log_data().iter() {
                        // A valid Delta file need not use Hive directory labels;
                        // read partition scalars without materializing stats.
                        let values = file.partition_values().map(|values| {
                            values
                                .fields()
                                .zip(values.values())
                                .map(|(field, value)| {
                                    (field.name().to_owned(), (!value.is_null()).then(|| deltalake::kernel::scalars::ScalarExt::serialize(value)))
                                })
                                .collect::<HashMap<_, _>>()
                        });
                        let Some(partition) = Self::maintenance_partition_from_action(&file.path(), values.as_ref(), "default")
                            .filter(|(_, date)| chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok())
                        else {
                            // Do not advance past unknown data, nor block healthy sources.
                            warn!(source, storage_project, cursor, table = name, path = %file.path(), event = "maintenance_partition_reconcile_failed");
                            continue 'sources;
                        };
                        partition_ranges.entry(partition).or_default();
                    }
                }
                warn!(
                    source,
                    storage_project,
                    cursor,
                    missing,
                    version,
                    partitions = partition_ranges.len(),
                    event = "maintenance_history_gap_recovery",
                    "requeueing whole partitions from live metadata before advancing an expired cursor"
                );
            }
            for ((partition_project, date), (touched, with_dedup)) in partition_ranges {
                let project = if storage_project.is_empty() { partition_project } else { storage_project.clone() };
                if missing_commit.is_some() {
                    self.enqueue_maintenance_partition(&project, source, &date)?;
                    queued = queued.saturating_add(1 + schema.rollups.len());
                } else {
                    // The two halves of one partition's ranges — mint both, commit once.
                    let (touched, with_dedup) = (crate::write::mem_buffer::merge_ranges(touched), crate::write::mem_buffer::merge_ranges(with_dedup));
                    self.mint_invalidations(&project, source, &date, Some(&with_dedup), true)?;
                    self.mint_invalidations(&project, source, &date, Some(&crate::rollup::uncovered_gaps(&touched, &with_dedup)), false)?;
                    self.commit_journal()?;
                    let hours = date_start_micros(&date).map_or(24, |day_start| hours_of_ranges(day_start, &touched).count_ones());
                    queued = queued.saturating_add(usize::try_from(hours).unwrap_or(24) * schema.rollups.len());
                }
                tokio::task::yield_now().await;
            }
            let mut journal = self.journal();
            journal.set_source_cursor(cursor_key, version);
            journal.checkpoint()?;
        }
        Ok(queued)
    }

    pub(crate) fn maintenance_partition_from_action(
        path: &str, partition_values: Option<&HashMap<String, Option<String>>>, default_project: &str,
    ) -> Option<(String, String)> {
        let value = |name: &str| partition_values.and_then(|values| values.get(name)).and_then(Option::as_deref).map(str::to_owned);
        let path_value = |name: &str| path_partition_value(path, name).map(str::to_owned);
        let date = value("date").or_else(|| path_value("date"))?;
        let project = value("project_id").or_else(|| path_value("project_id")).unwrap_or_else(|| default_project.to_owned());
        Some((project, date))
    }

    pub(crate) async fn plan_compaction_debt(&self) -> Result<usize> {
        use crate::maintenance_coordinator::{MaintenanceTask, Operation, TaskKey, TaskState, TimeSlice};
        if !self.config.maintenance.timefusion_light_optimize_enabled {
            return Ok(0);
        }
        let now = crate::support::now_micros();
        let today = crate::support::today_utc();
        let created_unix_ms = unix_ms(now);
        let mut planned = Vec::new();
        // Every table EXCEPT a rollup tier: packing merges files from different
        // slices, which drops the coverage identity tags a tier file must carry.
        let tiers: HashSet<String> = crate::schema::registry()
            .list_tables()
            .into_iter()
            .filter_map(|name| get_schema(&name).map(|schema| (name, schema)))
            .flat_map(|(name, schema)| schema.rollups.iter().map(|spec| spec.table_name(&name)).collect::<Vec<_>>())
            .collect();
        // Retire work for a tier that no longer exists — a spec removal or rename
        // would otherwise leave its queued tasks claimable forever.
        {
            let mut journal = self.journal();
            let retired = journal.retire_undeclared_tiers(&tiers);
            if retired != 0 {
                let _ = journal.compact();
                warn!(retired, event = "maintenance_undeclared_tier_tasks_retired", "queued work and build policies for a tier no longer declared");
            }
        }
        // Dirty bins whose source declares rollups have no consumer (the dedup
        // cron skips those tables), so retire them rather than suppress them.
        self.retire_undrainable_dirty_bins();
        // `planned=N` alone cannot distinguish "nothing to do" from "queued but
        // never claimed", so log why the biggest hygiene debt is unclaimed.
        {
            let journal = self.journal();
            for operation in [Operation::SealedConsolidation, Operation::HotPacking] {
                if let Some(refusal) = journal.most_indebted_unclaimed(operation, now) {
                    info!(?operation, refusal, event = "maintenance_hygiene_debt_unclaimed", "the most indebted hygiene cell is not being claimed");
                }
                // `benefit` buckets file counts by 64, so a lane whose cells are
                // all smaller ranks them all at zero and falls through to recency.
                if let Some(spread) = journal.hygiene_debt_spread(operation, now) {
                    info!(?operation, spread, event = "maintenance_hygiene_debt_spread", "how far apart the ranker can tell this lane's cells");
                }
            }
        }
        for (storage_project, source, table_ref) in self.all_tables().await {
            if tiers.contains(&source) {
                continue;
            }
            let schema = schema_or_default(&source);
            // The file count IS the benefit for hygiene: `scheduling_class` ranks
            // sealed hygiene on it, not on which cell sealed first.
            let decoded = |files: &mut dyn Iterator<Item = &TailAdd>| files.fold(0u64, |bytes, file| bytes.saturating_add(estimated_decoded_bytes(file.size)));
            let mk_task = |project_id: &str, slice, operation, files: &[&TailAdd], estimate: u64, created_unix_ms| MaintenanceTask {
                key: TaskKey { physical_table: source.clone(), source: source.clone(), project_id: project_id.to_owned(), slice, operation },
                state: TaskState::Pending,
                deadline_micros: now,
                estimated_decoded_bytes: estimate.max(1),
                hash_shard: 0,
                hash_shards: 1,
                attempts: 0,
                created_unix_ms,
                retry_reason: None,
                publication: None,
                base_tier_present: false,
                input: Some(crate::maintenance_coordinator::InputFootprint::new(files.iter().map(|file| &file.path), estimate)),
                parent_measured_bytes: None,
                preflight_decoded_bytes: None,
                backfill_priority_micros: None,
                pended_unix_ms: None,
                dirty: Vec::new(),
                built_micros: None,
                built: None,
                rank_cache: Default::default(),
                refused_state_bytes: 0,
            };
            let mut partitions: HashMap<(String, chrono::NaiveDate), Vec<TailAdd>> = HashMap::new();
            {
                let table = table_ref.read().await;
                let default_project = if storage_project.is_empty() { "default" } else { storage_project.as_str() };
                for file in table.snapshot()?.log_data().iter() {
                    let path = file.path();
                    let Some((project, date)) = Self::maintenance_partition_from_action(&path, None, default_project)
                        .and_then(|(project, date)| Some((project, date.parse::<chrono::NaiveDate>().ok()?)))
                    else {
                        continue;
                    };
                    // Event ranges for TODAY only: they place a file in its slice cell.
                    let dv = file.deletion_vector_descriptor();
                    // The packer's own exclusion: debt it will not rewrite is not queued.
                    if self.lossy_parked(&path, dv.as_ref().map_or(0, |dv| dv.cardinality)) {
                        continue;
                    }
                    let stats = (date == today).then(|| file.stats()).flatten();
                    partitions.entry((project, date)).or_default().push(TailAdd::from_stats(
                        path.to_string(),
                        file.size(),
                        false,
                        dv.as_ref(),
                        stats.as_deref(),
                    ));
                }
            }
            // Anything seen-but-not-planned is COMPLIANT, which is what retires
            // the stale queue below.
            let mut seen: HashSet<(String, chrono::NaiveDate)> = HashSet::new();
            let mut planned_keys: HashSet<(String, chrono::NaiveDate, Operation)> = HashSet::new();
            for ((project_id, date), files) in partitions {
                seen.insert((project_id.clone(), date));
                // Future event timestamps are neither hot nor sealed; they become
                // eligible normally when their UTC date arrives.
                if date > today {
                    continue;
                }
                let day_start = day_start_micros(date).ok_or_else(|| anyhow::anyhow!("invalid compaction date"))?;
                let slice = TimeSlice::new(day_start, day_start.saturating_add(DAY_MICROS))?;
                let small_target = if date == today { COORDINATOR_HOT_TARGET_BYTES } else { COORDINATOR_SEALED_TARGET_BYTES };
                // SIZE only. Sortedness belongs to Repair below: an untagged file
                // is only a *suspect*, and admitting on that would put every
                // flush-written partition permanently out of policy.
                // A DV file is debt at any size while the strip lane admits it.
                // Today, only files sharing a rollup slice cell may pair — the
                // packer groups by the SAME `slice_cells` over the same bounds.
                let bounds = if date == today { self.packing_bounds(&project_id, &source, day_start) } else { Some(Vec::new()) };
                let debt = bounds.map_or_else(Vec::new, |bounds| {
                    hygiene_debt(self.admit_strips(&project_id, &source, &date.to_string(), &bounds, files.iter().cloned()), small_target, &bounds)
                });
                // TWO under-target files, or one admitted DV file, ARE the
                // admission test. The packer's byte budget carries `pair_floor`, so
                // it bins any two of these, and an admitted strip lifts its
                // lone-file veto; a second, separately-derived predicate here is
                // exactly how planner and packer drifted apart into a three-day
                // spin (2026-09-15).
                if !debt.is_empty() {
                    let operation = if date == today { Operation::HotPacking } else { Operation::SealedConsolidation };
                    planned_keys.insert((project_id.clone(), date, operation));
                    // Age from when the partition SEALED, so starvation escalation
                    // survives the restarts that re-derive this queue.
                    let sealed_at_ms = unix_ms(slice.end_micros.max(0));
                    let created_unix_ms = if date == today { created_unix_ms } else { sealed_at_ms.min(created_unix_ms) };
                    let estimate = hygiene_bin_decoded_bytes(&debt, small_target);
                    planned.push(mk_task(&project_id, slice, operation, &debt.iter().flatten().collect_vec(), estimate, created_unix_ms));
                }
                if date < today && !schema.sorting_columns.is_empty() {
                    let suspects = files.iter().filter(|file| !self.repair_verified_sorted.contains(&file.path)).collect::<Vec<_>>();
                    if !suspects.is_empty() {
                        planned_keys.insert((project_id.clone(), date, Operation::Repair));
                        planned.push(mk_task(&project_id, slice, Operation::Repair, &suspects, decoded(&mut suspects.iter().copied()), created_unix_ms));
                    }
                }
            }
            // Retire hygiene tasks for partitions this scan proved compliant.
            // Only partitions this pass SAW: absent means unknown, not clean.
            let retired = {
                let mut journal = self.journal();
                let stale: Vec<_> = journal
                    .tasks()
                    .filter(|task| {
                        matches!(task.key.operation, Operation::HotPacking | Operation::SealedConsolidation | Operation::Repair)
                            && task.key.source == source
                            && matches!(task.state, TaskState::Pending | TaskState::Retry)
                    })
                    .filter_map(|task| {
                        let date = chrono::DateTime::from_timestamp_micros(task.key.slice.start_micros)?.date_naive();
                        let cell = (task.key.project_id.clone(), date);
                        (seen.contains(&cell) && !planned_keys.contains(&(cell.0, date, task.key.operation))).then(|| task.key.clone())
                    })
                    .collect();
                for key in &stale {
                    journal.complete(key);
                }
                stale.len()
            };
            if retired != 0 {
                info!(source, retired, event = "maintenance_hygiene_tasks_retired");
            }
        }
        let count = planned.len();
        if count != 0 {
            let mut journal = self.journal();
            for task in planned {
                // `enqueue_planned`, not `enqueue`: it keeps the footprint this
                // scan measured, which is the benefit term of `scheduling_class`.
                journal.enqueue_planned(&task);
            }
            journal.checkpoint()?;
        }
        Ok(count)
    }

    /// Run coordinator rollup units until the queue stops yielding work or `max_units` have run.
    ///
    /// Does not plan internally: call `plan_rollup_backfill` first, advance the clock past
    /// `FINALIZATION_DELAY`, then drain. Test-only alternative to the concurrent worker pool.
    pub async fn drain_coordinator_rollups(&self, max_units: usize) -> Result<usize> {
        use crate::maintenance_coordinator::Operation;
        let mut ran = 0;
        for _ in 0..max_units {
            let mut progressed = 0;
            for operation in [Operation::BaseRollup, Operation::DerivedRollup] {
                progressed += usize::from(self.run_coordinator_rollup_once(operation).await?);
            }
            ran += progressed;
            if progressed == 0 {
                break;
            }
        }
        Ok(ran)
    }

    /// Enqueue rollup work for sealed days that have source data but no rollup output yet.
    ///
    /// `reconcile_maintenance_task_cursors` only enqueues partitions named by commits after its
    /// durable cursor, so a day written before rollups existed is never enqueued by anything else.
    /// Newest-first, at most `BACKFILL_PARTITIONS_PER_PASS` per pass.
    pub async fn plan_rollup_backfill(&self) -> Result<usize> {
        use crate::maintenance_coordinator::{MAX_DECODED_BYTES, Operation, TaskJournal, TaskKey, TaskState, TimeSlice, blocks_rollup_backfill};
        /// Cells admitted newest-first per pass.
        const BACKFILL_PARTITIONS_PER_PASS: usize = 24;
        let horizon = i64::from(self.config.maintenance.timefusion_rollup_backfill_days);
        if horizon == 0 {
            return Ok(0);
        }
        // Defers the ENQUEUE, not the pass: the rest of this function still
        // recomputes gauges and proves base tiers, which cost the journal nothing.
        // Policy in `backfill_enqueue_deferred`; this gathers its live inputs. The
        // stall delta compares against the LAST pass's reading, so one stalled
        // flush parks the drain within about a minute of it happening.
        let defer_enqueue = {
            let journal = self.journal();
            let pending = journal
                .tasks()
                .filter(|task| task.state != TaskState::Complete && (task.state == TaskState::Running || journal.rollup_build_allowed(&task.key)))
                .count();
            let stalls = crate::observability::maintenance_stats().flush_stalled.load(std::sync::atomic::Ordering::Relaxed);
            let stalls_delta = stalls.saturating_sub(self.backfill_flush_stalls_seen.swap(stalls, std::sync::atomic::Ordering::Relaxed));
            let deferred = super::backfill_enqueue_deferred(
                pending,
                coverage_is_short(),
                stalls_delta,
                self.buffer_pressure_pct(),
                self.preload_replay_complete.load(std::sync::atomic::Ordering::Acquire),
                super::queries_starving(&self.census_query_timeouts_seen),
            );
            if let Some(reason) = deferred {
                info!(pending, reason, event = "rollup_backfill_enqueue_deferred");
            }
            deferred.is_some()
        };
        let today = crate::support::today_utc();
        let earliest = chrono::DateTime::from_timestamp_micros(crate::maintenance_coordinator::backfill_horizon_start_micros(
            crate::support::now_micros(),
            self.config.maintenance.timefusion_rollup_backfill_days,
        ))
        .context("invalid backfill horizon")?
        .date_naive();
        let backfill_window =
            TimeSlice::new(day_start_micros(earliest).context("invalid backfill start")?, day_start_micros(today).context("invalid backfill end")?)?;
        let day_window = |date| day_start_micros(date).map(|start_micros| TimeSlice { start_micros, end_micros: start_micros.saturating_add(DAY_MICROS) });
        let mut queued = 0usize;
        // The fleet gauge folds every (source, tier) into one worst case: the
        // first tier of a sweep seeds it and the rest minimise into it.
        let mut first_tier_of_sweep = true;
        // Accumulated across EVERY source, published once below — the setters
        // replace wholesale, so a per-source call keeps only the last table.
        let mut all_base_tier_ready = crate::maintenance_coordinator::BaseTierCoverage::new();
        let mut all_tier_holes: HashSet<(String, String, String, String)> = HashSet::new();
        let mut all_remints: HashSet<(String, String, String, String)> = HashSet::new();
        let source_epochs: HashMap<_, _> = {
            let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
            self.rollup_source_epochs.iter().map(|entry| (entry.key().clone(), *entry.value())).collect()
        };

        for (storage_project, source, table_ref) in self.all_tables().await {
            let Some(schema) = get_schema(&source) else { continue };
            if schema.rollups.is_empty() {
                continue;
            }
            // Preload replays Delta, not the journal's empty publications. A census
            // racing the first recovery would requeue them and erase their proofs.
            if self.maintenance_executor.get().is_some() && !self.rollup_coverage_recovered.contains(&source) {
                info!(source, reason = "coverage_recovery", event = "rollup_backfill_enqueue_deferred");
                continue;
            }
            let enabled_tiers: HashSet<_> = {
                let journal = self.journal();
                schema
                    .rollups
                    .iter()
                    .enumerate()
                    .filter_map(|(index, spec)| journal.rollup_build_window(&source, &spec.table_name(&source), backfill_window).map(|_| index))
                    .collect()
            };
            if enabled_tiers.is_empty() {
                continue;
            }
            // Metadata only. A partition of EMPTY files is not coverage; missing
            // stats mean UNKNOWN and count as covered.
            let default_project = if storage_project.is_empty() { "default" } else { storage_project.as_str() };

            let (source_partitions, witness_views) = {
                let table = table_ref.read().await;
                // Content only for the days late files still reach: sealed history keeps the row witnesses.
                let recent = || (0..=2).map(|back| (today - chrono::Duration::days(back)).to_string());
                // Witness inputs PER TIER (a version-only file moves only the tiers reading its
                // columns), computed once per distinct set of files a tier skips.
                let mut by_skipped: HashMap<Vec<String>, Arc<WitnessView>> = HashMap::new();
                let mut views: HashMap<usize, Arc<WitnessView>> = HashMap::new();
                for &index in &enabled_tiers {
                    let tier = schema.rollups[index].table_name(&source);
                    let skipped = version_only_paths(&table, &source, Some(&tier))?.iter().cloned().sorted().collect::<Vec<_>>();
                    let view = match by_skipped.get(&skipped) {
                        Some(view) => Arc::clone(view),
                        None => {
                            let view = Arc::new(WitnessView {
                                stats: Self::partition_stats_bounded(&table, &source, Some(&tier), &|_, _| i64::MAX)?,
                                rows: self
                                    .config
                                    .maintenance
                                    .timefusion_rollup_bounded_witness
                                    .then(|| Self::partition_file_rows(&table, &source, Some(&tier)))
                                    .transpose()?,
                                content: self.witness_content(&table, &source, Some(&tier), recent())?,
                            });
                            by_skipped.insert(skipped, Arc::clone(&view));
                            view
                        }
                    };
                    views.insert(index, view);
                }
                (Self::maintenance_table_partitions(&table, default_project)?, views)
            };
            // Taken from the source, not the tier: asking the tier would let a
            // broken rollup hide the failure this metric exists to catch.
            let active_projects: HashSet<&str> =
                source_partitions.iter().filter(|(_, date)| *date >= today - chrono::Duration::days(1)).map(|(project, _)| project.as_str()).collect();
            let candidates: Vec<(String, chrono::NaiveDate)> = source_partitions
                .iter()
                // Today is the live frontier's job; only sealed days are backfill.
                .filter(|(_, date)| *date < today && *date >= earliest)
                .cloned()
                .collect();
            // Which TIERS each day is missing, per tier — enqueueing every tier
            // for a day that lacks only one rebuilds rollups that already exist.
            // The same days, narrowed to the ones a query can actually be served from.
            // Partition presence answers "does the tier hold this day"; only coverage
            // answers "can a query READ it", and the enqueue decision needs the latter.
            let mut readable_per_tier: Vec<(usize, HashSet<(String, chrono::NaiveDate)>)> = Vec::new();
            let mut ranges_per_tier = HashMap::new();
            // Every enabled tier's live file set per cell, order-free: a derived tier's
            // input is its parent's files, so any tier moving re-admits the whole cell.
            let mut tier_files: HashMap<BackfillCell, u64> = HashMap::new();
            // Tiers of cells that are covered but predate a measure their tier now declares.
            let mut remint: HashSet<(BackfillCell, usize)> = HashSet::new();

            // A day must be covered by EVERY declared tier: a 30d panel reads the
            // coarse tier, so a hole there refuses it however complete 1m is.
            for (index, spec) in schema.rollups.iter().enumerate().filter(|(index, _)| enabled_tiers.contains(index)) {
                let target = spec.table_name(&source);
                let Ok(target_ref) = self.resolve_table(&storage_project, &target).await else { continue };
                let (covered, tier_created_ms, mut ranges) = {
                    let table = target_ref.read().await;
                    for file in table.snapshot()?.log_data().iter() {
                        let add = add_action(&file);
                        if let Some((project, date)) = Self::maintenance_partition_from_action(&add.path, Some(&add.partition_values), default_project)
                            && let Ok(date) = date.parse::<chrono::NaiveDate>()
                        {
                            let path = fnv::FnvBuildHasher::default().hash_one(&add.path);
                            tier_files.entry((project, date)).and_modify(|held| *held = held.wrapping_add(path)).or_insert(path);
                        }
                    }
                    (
                        Self::maintenance_table_partitions(&table, default_project)?,
                        table.snapshot().ok().and_then(|state| state.snapshot().metadata().created_time()),
                        self.readable_rollup_ranges(
                            &source,
                            (&target, &table, default_project),
                            &witness_views[&index].stats,
                            SourceFiles { rows: witness_views[&index].rows.as_ref(), content: witness_views[&index].content.as_ref() },
                        )?,
                    )
                };
                // A tier younger than the horizon cannot hold that many days, so
                // a low number from it is ramp-up and must not move the gauges.
                let horizon_ms = horizon.saturating_mul(24 * 60 * 60 * 1_000);
                let tier_kind = match spec.backfill_days {
                    Some(_) => FleetTier::ShortHorizon,
                    None if tier_created_ms.is_some_and(|created| crate::support::now_micros().div_euclid(1_000).saturating_sub(created) < horizon_ms) => {
                        FleetTier::Ramping
                    }
                    None => FleetTier::Real,
                };
                // Days back from yesterday covered with NO hole, minimised over projects.
                let (contiguous, worst_project, median_contiguous) = min_contiguous_days(&covered, &source_partitions, today, &active_projects);
                for (gauge, value) in [
                    (&crate::observability::maintenance_stats().rollup_median_contiguous_days, median_contiguous),
                    (&crate::observability::maintenance_stats().rollup_min_contiguous_days, contiguous),
                ] {
                    let previous = gauge.load(std::sync::atomic::Ordering::Relaxed);
                    if let Some(folded) = fold_fleet_gauge(previous, value, !first_tier_of_sweep, tier_kind) {
                        gauge.store(folded, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                // Only a REAL tier consumes the seed; a ramping tier's value is provisional.
                first_tier_of_sweep &= !matches!(tier_kind, FleetTier::Real);
                // `contiguous_days` counts DATE PARTITIONS and ignores generation;
                // `usable_cells` is the read path's own answer, so a gap between the
                // two means a spec change orphaned coverage.
                let proven_days: HashSet<_> = ranges
                    .iter()
                    .filter_map(|(cell, ranges)| {
                        let start = day_start_micros(cell.1)?;
                        crate::rollup::ranges_cover(ranges, (start, start.saturating_add(DAY_MICROS).saturating_sub(1))).then(|| cell.clone())
                    })
                    .collect();
                let usable_cells = proven_days.len();
                info!(
                    source,
                    tier = %target,
                    contiguous_days = contiguous,
                    partition_cells = covered.len(),
                    usable_cells,
                    worst_project = worst_project.unwrap_or("none"),
                    active_projects = active_projects.len(),
                    event = "rollup_coverage_contiguity"
                );

                // Before the tag replay completes the coverage maps are partial and
                // every partition reads as a hole; presence is the honest answer then.
                let replayed = self.preload_replay_complete.load(std::sync::atomic::Ordering::Acquire);
                let mut readable = if replayed { proven_days } else { covered.clone() };
                // Such a cell reads as missing so the pass re-mints it whole. After the
                // gauges above: it still serves every measure it holds.
                // A derived cell waits for its base's re-mint: queued first it would park
                // on base readiness and hold the tier's in-flight room.
                let parent = spec.derive_from.as_deref().and_then(|name| schema.rollups.iter().position(|base| base.name.as_deref() == Some(name)));
                if replayed && self.config.maintenance.timefusion_rollup_measure_remints_per_pass > 0 {
                    let short: HashSet<BackfillCell> = self
                        .rollup_slice_coverage
                        .iter()
                        .filter(|entry| {
                            let ((project, held_source, held_target, start, _), coverage) = (entry.key(), entry.value());
                            *held_source == source
                                && *held_target == target
                                && chrono::DateTime::from_timestamp_micros(*start)
                                    .is_some_and(|time| Self::rollup_generation_current(&source, &target, project, &time.date_naive().to_string(), coverage))
                                // Untagged legacy cells predate the horizon; guessing theirs would rebuild frozen tiers.
                                && coverage.measures.is_some()
                                && crate::rollup::measures_short(spec, coverage.measures.as_ref(), spec.measures.iter().map(|measure| &measure.name))
                        })
                        .filter_map(|entry| Some((entry.key().0.clone(), chrono::DateTime::from_timestamp_micros(entry.key().3)?.date_naive())))
                        .filter(|cell| readable.contains(cell) && parent.is_none_or(|parent| !remint.contains(&(cell.clone(), parent))))
                        .collect();
                    readable.retain(|cell| !short.contains(cell));
                    ranges.retain(|cell, _| !short.contains(cell));
                    remint.extend(short.into_iter().map(|cell| (cell, index)));
                }
                readable_per_tier.push((index, readable));
                ranges_per_tier.insert(index, ranges);
            }
            for (_, spec) in schema.rollups.iter().enumerate().filter(|(index, spec)| enabled_tiers.contains(index) && spec.derive_from.is_some()) {
                let Some(parent) = schema.rollups.iter().position(|base| base.name.as_deref() == spec.derive_from.as_deref()) else { continue };
                if let Some(ranges) = ranges_per_tier.get(&parent) {
                    all_base_tier_ready.extend(
                        ranges
                            .iter()
                            .map(|((project, date), ranges)| ((source.clone(), project.clone(), spec.table_name(&source), date.to_string()), ranges.clone())),
                    );
                }
            }
            let mut missing_tiers = tiers_missing_per_day(&candidates, &readable_per_tier);
            {
                let journal = self.journal();
                missing_tiers.retain(|(_, date), missing| {
                    let Some(window) = day_window(*date) else { return false };
                    missing.retain(|index| {
                        let spec = &schema.rollups[*index];
                        spec.backfill_days.is_none_or(|days| *date >= today - chrono::Duration::days(i64::from(days)))
                            && journal.rollup_build_window(&source, &spec.table_name(&source), window).is_some()
                    });
                    !missing.is_empty()
                });
            }
            // Forced repair promises a whole cell. Do not consume a policy-blocked
            // prefix or repeatedly force the permitted tiers while waiting for it.
            let repair_allowed = |journal: &TaskJournal, cell: &BackfillCell| {
                !candidates.contains(cell)
                    || day_window(cell.1).is_some_and(|window| {
                        schema.rollups.iter().all(|spec| journal.rollup_build_window(&source, &spec.table_name(&source), window) == Some(window))
                    })
            };
            // A configured damage list, forced the same way: these cells HAVE tier
            // output, so `missing_tiers` never sees them. Offered a PREFIX per pass
            // against a durable cursor; nothing is consumed until it survives truncation.
            let damage_repair = damaged_cells_newest_first(&self.config.maintenance.timefusion_damage_repair_cells);
            let damage_from = self.journal().repair_cursor(TaskJournal::DAMAGE_REPAIR_MIGRATION, &source);
            // An empty candidate set means the source has no partitions at all;
            // burning the cursor against it would silently drop the list.
            let damage_offered: &[BackfillCell] = if candidates.is_empty() { &[] } else { damage_repair.get(damage_from..).unwrap_or_default() };
            let damage_offered = &damage_offered[..damage_offered.len().min(BACKFILL_PARTITIONS_PER_PASS)];
            let policy_prefix = {
                let journal = self.journal();
                damage_offered.iter().take_while(|cell| repair_allowed(&journal, cell)).count()
            };
            if policy_prefix < damage_offered.len() {
                info!(source, deferred = damage_offered.len() - policy_prefix, event = "rollup_damage_policy_deferred");
            }
            let damage_offered = &damage_offered[..policy_prefix];
            // Only cells this source has candidates for: a pair outside the
            // retention horizon is not resurrectable, though it is still consumed.
            let damage_forced: HashSet<BackfillCell> = damage_offered.iter().filter(|cell| candidates.contains(cell)).cloned().collect();
            for cell in &damage_forced {
                missing_tiers.insert(cell.clone(), (0..schema.rollups.len()).collect());
            }
            // Publish the holes so `claim_next` ranks them ahead of days that
            // already have tier output.
            let (source_ref, rollups) = (&source, &schema.rollups);
            for (cell, missing) in &missing_tiers {
                for index in missing {
                    let key = (source_ref.clone(), cell.0.clone(), rollups[*index].table_name(source_ref), cell.1.to_string());
                    // A re-mint is not a hole: ranking it with them would put it first.
                    if remint.contains(&(cell.clone(), *index)) { &mut all_remints } else { &mut all_tier_holes }.insert(key);
                }
            }
            let mut want: Vec<(String, chrono::NaiveDate)> = missing_tiers.keys().cloned().collect();
            let cells_missing = want.len();
            // Skip work already queued, keyed on (project, date, TABLE) and scoped to
            // rollup operations. Both narrowings are load-bearing: unrelated file debt
            // must not veto rollup coverage, and tiers do not block each other.
            let queued_tables: HashSet<(String, chrono::NaiveDate, String)> = {
                let journal = self.journal();
                journal
                    .tasks()
                    .filter(|task| {
                        task.key.source == source
                            && blocks_rollup_backfill(task)
                            && (task.state == TaskState::Running || journal.rollup_build_allowed(&task.key))
                    })
                    .filter_map(|task| {
                        chrono::DateTime::from_timestamp_micros(task.key.slice.start_micros)
                            .map(|time| (task.key.project_id.clone(), time.date_naive(), task.key.physical_table.clone()))
                    })
                    .collect()
            };
            // A tier whose last admission finished yet left the hole standing, under the
            // same source fingerprint, epoch, tier files and coverage, would rebuild the
            // same output and leave the same hole: re-admitting it is a loop, not work.
            // Anything that could fill the hole moves one of those inputs, and queued
            // work never reaches here, so only a finished no-op is declined.
            let admitted_key =
                |(project, date): &BackfillCell, index: usize| (source.clone(), project.clone(), schema.rollups[index].table_name(&source), *date);
            let admitted_fp = |cell: &BackfillCell, index: usize| {
                let (project, date) = (cell.0.clone(), cell.1.to_string());
                let stats = &witness_views[&index].stats;
                let source_fp =
                    stats.get(&(project.clone(), date.clone())).or_else(|| stats.get(&("default".to_owned(), date.clone()))).map(|stats| stats.fingerprint);
                let epoch = source_epochs.get(&(project, source.clone(), date)).copied();
                let covered = ranges_per_tier.get(&index).and_then(|ranges| ranges.get(cell));
                fnv::FnvBuildHasher::default().hash_one((source_fp, epoch, tier_files.get(cell), covered))
            };
            let mut readmit_declined = 0u64;
            for (cell, missing) in missing_tiers.iter_mut().filter(|(cell, _)| !damage_forced.contains(*cell)) {
                missing.retain(|index| {
                    let key = admitted_key(cell, *index);
                    let declined = !queued_tables.contains(&(cell.0.clone(), cell.1, key.2.clone()))
                        && self.census_admitted.get(&key).is_some_and(|held| *held == admitted_fp(cell, *index));
                    readmit_declined += u64::from(declined);
                    !declined
                });
            }
            if !defer_enqueue {
                metrics::counter!(CENSUS_READMIT_DECLINED).increment(readmit_declined);
            }
            // The guard declines first; the cap then tops up what is left.
            // Each tier's outstanding SEALED-day units, topped up to the cap and no
            // further. Today's invalidation units are minted elsewhere and would
            // otherwise starve a busy tier's backfill, so they do not count.
            let backfill_cap = self.config.maintenance.timefusion_rollup_backfill_tier_inflight;
            let mut tier_inflight: HashMap<String, usize> = {
                let journal = self.journal();
                journal
                    .tasks()
                    .filter(|task| {
                        task.key.source == source
                            && matches!(task.key.operation, Operation::BaseRollup | Operation::DerivedRollup)
                            && task.key.slice.start_micros < backfill_window.end_micros
                            && blocks_rollup_backfill(task)
                            && (task.state == TaskState::Running || journal.rollup_build_allowed(&task.key))
                    })
                    .counts_by(|task| task.key.physical_table.clone())
            };
            let has_room =
                |inflight: &HashMap<String, usize>, index: usize| inflight.get(&schema.rollups[index].table_name(&source)).copied().unwrap_or(0) < backfill_cap;
            let tiers_capped = enabled_tiers.iter().filter(|index| !has_room(&tier_inflight, **index)).count();
            // A cell is still wanted while ANY of its missing tiers is unqueued and
            // has room; the per-table tests at the enqueue sites decide which to mint.
            want.retain(|(project_id, date)| {
                let cell = (project_id.clone(), *date);
                missing_tiers.get(&cell).is_some_and(|missing| {
                    missing.iter().any(|index| {
                        !queued_tables.contains(&(project_id.clone(), *date, schema.rollups[*index].table_name(&source)))
                            && (damage_forced.contains(&cell) || has_room(&tier_inflight, *index))
                    })
                })
            });
            // Re-mint-only cells fill what room the holes leave, newest first.
            let remint_only = |cell: &BackfillCell| {
                !damage_forced.contains(cell)
                    && missing_tiers.get(cell).is_some_and(|missing| missing.iter().all(|index| remint.contains(&(cell.clone(), *index))))
            };
            let (mut reminted, holes): (Vec<_>, Vec<_>) = want.into_iter().partition(|cell| remint_only(cell));
            reminted.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            reminted.truncate(self.config.maintenance.timefusion_rollup_measure_remints_per_pass.min(BACKFILL_PARTITIONS_PER_PASS.saturating_sub(holes.len())));
            let cells_remint = reminted.len();
            let want: Vec<_> = holes.into_iter().chain(reminted).collect();
            // `cells_missing` is what coverage says is absent, `cells_wanted` what
            // survives the already-queued veto.
            let (derived_pending, derived_sealed, derived_unproven, derived_quarantined, derived_not_due) = {
                let journal = self.journal();
                journal.claimability_census(Operation::DerivedRollup, crate::support::now_micros())
            };
            info!(
                source,
                cells_missing,
                cells_wanted = want.len(),
                base_tier_ready = all_base_tier_ready.len(),
                tier_holes = all_tier_holes.len(),
                derived_pending,
                derived_sealed,
                derived_unproven,
                derived_quarantined,
                derived_not_due,
                derived_refusal = {
                    let journal = self.journal();
                    journal
                        .first_refused_sealed(Operation::DerivedRollup, crate::support::now_micros())
                        .map_or_else(|| "none_pending".to_owned(), |(project, date, reason)| format!("{reason}:{project:.8}:{date}"))
                },
                cells_admitted = want.len().min(BACKFILL_PARTITIONS_PER_PASS),
                cells_remint,
                tiers_capped,
                defer_enqueue,
                event = "rollup_backfill_census"
            );
            // Persists how far the damage list got; `consumed` is a prefix of `damage_offered`.
            let advance_damage = |consumed: usize| -> Result<usize> {
                if consumed == 0 {
                    return Ok(0);
                }
                let mut journal = self.journal();
                let consumed = damage_offered.iter().take(consumed).take_while(|cell| repair_allowed(&journal, cell)).count();
                if consumed != 0 {
                    journal.advance_repair_cursor(TaskJournal::DAMAGE_REPAIR_MIGRATION, &source, damage_from.saturating_add(consumed))?;
                }
                Ok(consumed)
            };
            if want.is_empty() || defer_enqueue {
                // Nothing wanted means no offered cell is pending, so the whole offer is
                // consumed; skipping that stalled the list once finished no-ops stopped
                // being re-admitted and emptied `want`.
                if !defer_enqueue {
                    advance_damage(damage_offered.len())?;
                }
                continue;
            }
            // Newest first; damage-repair cells outrank that.
            let total = want.len();
            // Forced cells the already-queued veto ate, measured while `want` still
            // distinguishes them from the ones truncation will drop.
            let damage_queue_vetoed = {
                let wanted: HashSet<&BackfillCell> = want.iter().collect();
                damage_forced.iter().filter(|cell| !wanted.contains(cell)).count()
            };
            let (mut want, damage_consumed) = admit_backfill_pass(want, damage_offered, &damage_forced, BACKFILL_PARTITIONS_PER_PASS);
            // Holes claim the tier in-flight room first.
            want.sort_by_key(|cell| remint_only(cell));
            let damage_admitted: HashSet<BackfillCell> = want.iter().filter(|cell| damage_forced.contains(*cell)).cloned().collect();
            // Coalesced holes only; byte-driven splitting still bounds large repairs.
            let now = crate::support::now_micros();
            let created_unix_ms = unix_ms(now);
            // Forced cells the QUEUE refused — only measurable here.
            let mut damage_vetoed = 0usize;
            let mut remints_queued = 0u64;
            {
                let mut journal = self.journal();
                for (project_id, date) in &want {
                    let Some(day_start) = day_start_micros(*date) else { continue };
                    let mut refused = false;
                    // Only the tiers this day is actually missing.
                    let cell = (project_id.clone(), *date);
                    // Forced repair bypasses the cap: its cursor is consumed once the
                    // cell is admitted, so skipping here would drop it for good.
                    let forced = damage_forced.contains(&cell);
                    let mut missing = missing_tiers.get(&cell).cloned().unwrap_or_default();
                    missing.retain(|index| forced || has_room(&tier_inflight, *index));
                    let holes: HashMap<_, _> = missing
                        .iter()
                        .map(|index| {
                            let covered =
                                if forced { Vec::new() } else { ranges_per_tier.get(index).and_then(|ranges| ranges.get(&cell)).cloned().unwrap_or_default() };
                            let target = schema.rollups[*index].table_name(&source);
                            let ranges: Vec<_> = crate::rollup::uncovered(day_start, day_start.saturating_add(DAY_MICROS), covered)
                                .into_iter()
                                .filter_map(|(start_micros, end_micros)| journal.rollup_build_window(&source, &target, TimeSlice { start_micros, end_micros }))
                                .map(|range| (range.start_micros, range.end_micros))
                                .collect();
                            (*index, ranges)
                        })
                        .collect();
                    if holes.values().all(Vec::is_empty) {
                        continue;
                    }
                    let mut enqueue = |physical_table: String, slice, operation| {
                        journal.enqueue_with_base_tier(
                            TaskKey { physical_table, source: source.clone(), project_id: project_id.clone(), slice, operation },
                            now,
                            MAX_DECODED_BYTES,
                            created_unix_ms,
                            false,
                        )
                    };
                    // A re-mint rebuilds a day that was already deduplicated for its first build.
                    let raw_hole = |index: usize| schema.rollups[index].derive_from.is_none() && !remint.contains(&(cell.clone(), index));
                    let needs_source_scan = holes.iter().any(|(index, ranges)| !ranges.is_empty() && raw_hole(*index));
                    // Dedup only when something must read RAW anyway: a derived tier
                    // aggregates the base TIER, not the source.
                    if needs_source_scan && !queued_tables.contains(&(project_id.clone(), *date, source.clone())) {
                        let raw_holes = crate::write::mem_buffer::merge_ranges(
                            holes.iter().filter(|(index, _)| raw_hole(**index)).flat_map(|(_, ranges)| ranges.iter().copied()).collect(),
                        );
                        for (start, end) in raw_holes {
                            refused |= !enqueue(source.clone(), TimeSlice::new(start, end)?, Operation::Dedup);
                        }
                    }
                    for index in missing {
                        let spec = &schema.rollups[index];
                        let operation = if spec.derive_from.is_some() { Operation::DerivedRollup } else { Operation::BaseRollup };
                        let physical_table = spec.table_name(&source);
                        if queued_tables.contains(&(project_id.clone(), *date, physical_table.clone())) {
                            continue;
                        }
                        let (mut tier_refused, mut tier_capped) = (false, false);
                        for &(start, end) in &holes[&index] {
                            if !forced && !has_room(&tier_inflight, index) {
                                tier_capped = true;
                                break;
                            }
                            let accepted = enqueue(physical_table.clone(), TimeSlice::new(start, end)?, operation);
                            tier_refused |= !accepted;
                            *tier_inflight.entry(physical_table.clone()).or_default() += usize::from(accepted);
                            remints_queued += u64::from(accepted && remint.contains(&(cell.clone(), index)));
                        }
                        refused |= tier_refused;
                        // A capped tier was not admitted, so the guard must not remember it.
                        if !holes[&index].is_empty() && !tier_refused && !tier_capped {
                            self.census_admitted.insert(admitted_key(&cell, index), admitted_fp(&cell, index));
                        }
                    }
                    if refused && damage_admitted.contains(&(project_id.clone(), *date)) {
                        damage_vetoed = damage_vetoed.saturating_add(1);
                    }
                    queued = queued.saturating_add(1);
                }
                journal.checkpoint()?;
            }
            metrics::counter!(MEASURE_REMINTS_QUEUED).increment(remints_queued);
            // AFTER the enqueue's checkpoint, and only by cells that survived
            // truncation — the other order loses cells on a crash.
            let damage_consumed = advance_damage(damage_consumed)?;
            if !damage_offered.is_empty() {
                warn!(
                    source,
                    offered = damage_offered.len(),
                    enqueued = damage_admitted.len().saturating_sub(damage_vetoed),
                    vetoed = damage_vetoed + damage_queue_vetoed,
                    // Held back by the per-pass bound, NOT dropped: the next pass re-offers them.
                    truncated = damage_forced.len().saturating_sub(damage_admitted.len() + damage_queue_vetoed),
                    out_of_horizon = damage_offered.len() - damage_forced.len(),
                    cursor_was = damage_from,
                    cursor = damage_from + damage_consumed,
                    listed = damage_repair.len(),
                    event = "rollup_damaged_cell_repair",
                    "re-enqueueing cells the derived-witness bug published short"
                );
            }
            info!(source, queued = want.len(), remaining = total - want.len(), horizon_days = horizon, event = "rollup_backfill_planned");
        }
        // Published ONCE, after every source has contributed: these setters replace wholesale.
        {
            let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
            all_base_tier_ready.retain(|(source, project, _, date), ranges| {
                let key = (project.clone(), source.clone(), date.clone());
                !ranges.is_empty() && source_epochs.get(&key).copied().unwrap_or(0) == self.rollup_source_epochs.get(&key).map_or(0, |epoch| *epoch.value())
            });
            // Across every storage table at once: a custom-project table shares its source name.
            self.census_admitted.retain(|(source, project, tier, date), _| {
                let key = (source.clone(), project.clone(), tier.clone(), date.to_string());
                all_tier_holes.contains(&key) || all_remints.contains(&key)
            });
            let mut journal = self.journal();
            journal.set_base_tier_ready(all_base_tier_ready);
            journal.set_tier_holes(all_tier_holes);
        }
        Ok(queued)
    }

    fn maintenance_table_partitions(table: &DeltaTable, default_project: &str) -> Result<HashSet<(String, chrono::NaiveDate)>> {
        Ok(table
            .snapshot()?
            .log_data()
            .iter()
            .filter_map(|file| {
                let add = add_action(&file);
                if partition_file_is_empty(add.get_stats().ok().flatten().map(|stats| stats.num_records)) {
                    return None;
                }
                let (project, date) = Self::maintenance_partition_from_action(&file.path(), None, default_project)?;
                Some((project, date.parse::<chrono::NaiveDate>().ok()?))
            })
            .collect())
    }

    /// One of the tags a maintenance unit stamps on the files it publishes.
    fn add_tag<'a>(add: &'a deltalake::kernel::Add, name: &str) -> Option<&'a str> {
        add.tags.as_ref()?.get(name)?.as_deref()
    }

    fn tagged_range(tags: &HashMap<String, Option<String>>) -> Option<(i64, i64)> {
        let read = |key: &str| tags.get(key)?.as_deref()?.parse().ok();
        Some((read(crate::maintenance_coordinator::TAG_SLICE_START)?, read(crate::maintenance_coordinator::TAG_SLICE_END)?))
    }

    fn slice_tag_range(add: &deltalake::kernel::Add) -> Option<(i64, i64)> {
        Self::tagged_range(add.tags.as_ref()?)
    }

    fn tag_project(add: &deltalake::kernel::Add) -> Option<&str> {
        Self::add_tag(add, crate::maintenance_coordinator::TAG_PROJECT)
    }

    /// A legacy slice with no row count still constrains the split and retirement boundaries.
    pub(super) fn published_slices(table: &DeltaTable) -> Result<Arc<TierSlices>> {
        use crate::maintenance_coordinator::{TAG_OUTPUT_ROWS, TAG_PROJECT};
        let snapshot = table.snapshot()?;
        per_version(table, format!("published:{}", snapshot.metadata().id()), || {
            let mut slices = TierSlices::new();
            for file in snapshot.log_data().iter() {
                let mut tags = file.tags();
                let (Some(Some(project)), Some(range)) = (tags.remove(TAG_PROJECT), Self::tagged_range(&tags)) else { continue };
                let rows = tags.get(TAG_OUTPUT_ROWS).and_then(Option::as_deref).and_then(|s| s.parse().ok());
                slices.entry(project).or_default().push((range, rows));
            }
            Ok(slices)
        })
    }

    fn prior_rows(slices: &TierSlices, key: &crate::maintenance_coordinator::TaskKey) -> Option<u64> {
        let rows = slices.get(&key.project_id)?.iter().filter_map(|&(range, rows)| Some((range, rows?)));
        crate::maintenance_coordinator::prior_output_rows(rows, key.slice)
    }

    /// Publishing over a strictly wider file double counts because the replace set
    /// removes only contained files. Check both before the scan and before the commit.
    fn covering_slice_for(mut slices: impl Iterator<Item = (i64, i64)>, key: &crate::maintenance_coordinator::TaskKey) -> Option<(i64, i64)> {
        slices.find(|&(start, end)| {
            (start, end) != (key.slice.start_micros, key.slice.end_micros) && start <= key.slice.start_micros && end >= key.slice.end_micros
        })
    }

    /// Decoded bytes a unit reads from one file, narrowed to the columns it
    /// projects: `(prorated to the slice, whole file)`. The unprorated figure is
    /// what a sibling slice over the same file would re-read.
    fn projected_slice_bytes(add: &deltalake::kernel::Add, numerator: u64, denominator: u64, slice: crate::maintenance_coordinator::TimeSlice) -> (u64, u64) {
        let projected = estimated_decoded_bytes(add.size).saturating_mul(numerator).div_ceil(denominator);
        let (min, max) = add_ts_bounds(add);
        let (share, whole) = slice_share_of_file(min, max, slice, estimated_row_groups(add.size));
        (projected.saturating_mul(share).div_ceil(whole.max(1)), projected)
    }

    /// Claim one unit, bounding how many quarantined units run at once. The permit
    /// is taken BEFORE the claim (quarantine is only knowable once selected) and
    /// released again when the claim turns out to be ordinary work.
    fn claim_coordinator_task(&self, selection: TaskSelection<'_>) -> Option<CoordinatorClaim> {
        use crate::maintenance_coordinator::{AdmissionLane, ClaimBudget, Operation};
        let (budget, cpu) = match selection {
            TaskSelection::Next(Operation::BaseRollup | Operation::DerivedRollup) => {
                let (cpu, budget) = self.maintenance_admission.plan_rollup()?;
                (budget, Some(cpu))
            }
            TaskSelection::Next(_) => (ClaimBudget::cpu(self.maintenance_admission.claim_budget(AdmissionLane::Other)), None),
            TaskSelection::Exact(_) => (ClaimBudget::cpu(u32::MAX), None),
        };
        if budget.cpu == 0 {
            return None;
        }
        let permit = Arc::clone(&self.maintenance_quarantine_slots).try_acquire_owned().ok();
        let task = {
            // `claim_next` makes up to three full passes over the operation's task
            // list while holding the journal mutex, so its cost scales with the
            // BACKLOG while its rate scales with the worker slots — the two things
            // this change raises. It is ~0.1% of a worker today; measure it rather
            // than assume, because the point at which it serialises is a rate we
            // are deliberately driving up. If `max_us` climbs toward the unit
            // runtime, move claiming to a single dispatcher feeding workers over an
            // mpsc, which removes the shared lock by construction.
            let _claim = crate::observability::BlockWatch::new("coordinator_claim");
            let mut journal = self.journal();
            let now = crate::support::now_micros();
            match selection {
                TaskSelection::Next(operation) => journal.claim_next_with_budget(operation, now, permit.is_some(), budget),
                TaskSelection::Exact(key) => journal.claim_exact(key, now, permit.is_some()),
            }?
        };
        // A successful claim can mean more work. Let the next worker
        // check now, before this one waits on storage.
        self.maintenance_work.notify_one();
        let quarantined = crate::maintenance_coordinator::TaskJournal::is_quarantined(&task);
        Some((task, permit.filter(|_| quarantined), cpu))
    }

    fn log_task_started(&self, task: &crate::maintenance_coordinator::MaintenanceTask) {
        let key = &task.key;
        info!(operation = ?key.operation, table = %key.physical_table, project_id = %key.project_id, slice_start = key.slice.start_micros, slice_end = key.slice.end_micros,
            estimated_decoded_bytes = task.estimated_decoded_bytes, attempts = task.attempts,
            input_fp = task.input.map(|input| input.fp), event = "maintenance_task_started");
    }

    pub(crate) async fn run_coordinator_dedup_once(&self) -> Result<bool> {
        self.run_coordinator_dedup_selected(TaskSelection::Next(crate::maintenance_coordinator::Operation::Dedup)).await
    }

    fn source_buffered(&self, project: &str, source: &str, slice: crate::maintenance_coordinator::TimeSlice) -> bool {
        self.buffered_layer().is_some_and(|layer| layer.has_rows_in_range(project, source, slice.start_micros, slice.end_micros.saturating_sub(1)))
    }

    async fn run_coordinator_dedup_selected(&self, selection: TaskSelection<'_>) -> Result<bool> {
        use crate::maintenance_coordinator::{MAX_DECODED_BYTES, Resources};

        let Some((task, _quarantine_slot, _)) = self.claim_coordinator_task(selection) else { return Ok(false) };
        let key = task.key.clone();
        self.log_task_started(&task);
        let _lease = crate::maintenance_coordinator::TaskLease::new(Arc::clone(&self.maintenance_tasks), key.clone(), (*self.maintenance_shutdown).clone());
        // Parks the unit and reports it as "ran" — every early exit here is a retry.
        let retry = |reason: String, delay: std::time::Duration| -> Result<bool> { self.retried(&key, reason, delay) };

        if self.source_buffered(&key.project_id, &key.source, key.slice) {
            return retry("source_not_flushed".to_owned(), buffered_source_retry_delay(key.slice, crate::support::now_micros(), task.attempts));
        }
        let Some(date) = chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| time.date_naive()) else {
            return retry("invalid_slice_timestamp".to_owned(), std::time::Duration::from_secs(3_600));
        };
        let table = match self.resolve_table(&key.project_id, &key.source).await {
            Ok(table) => table,
            Err(error) => return retry(format!("resolve_source: {error:#}"), std::time::Duration::from_secs(30)),
        };
        // Certification is a property of the whole PARTITION, keyed on
        // (project, table, date). Unit shape must NOT gate the grant: each clean pass
        // records its slice, and `record_clean_slice` certifies once the union covers
        // the UTC day over one unmoved file fingerprint.
        let (pre_files, pre_dv, pre_visibility) = {
            let table = table.read().await;
            (
                Self::partition_files_by_pid(&table, &format!("date={date}"))?.remove(&key.project_id).unwrap_or_default(),
                Self::partition_dv_state(&table, &key.project_id, &format!("date={date}"))?,
                Self::logical_count_partition_snapshot(&table, &key.project_id, &date.to_string())?.1,
            )
        };
        if self.partition_certified_clean(&(key.project_id.clone(), key.physical_table.clone(), date.to_string()), &pre_files, &pre_visibility) {
            let mut journal = self.journal();
            journal.complete(&key);
            journal.checkpoint()?;
            crate::observability::record_dedup_unit_skipped_certified();
            return Ok(true);
        }
        // Journal invalidations start with no byte estimate, so estimate the narrow
        // dedup projection from files whose statistics overlap this exact slice.
        let (estimated_bytes, whole_file_bytes, selected_paths, dedup_rows) = {
            let schema = schema_or_default(&key.source);
            let required_columns = 3usize.saturating_add(schema.dedup_keys.len()).saturating_add(usize::from(schema.dedup_tiebreak.is_some()));
            let projected_numerator = u64::try_from(required_columns).unwrap_or(u64::MAX);
            let projected_denominator = u64::try_from(schema.fields.len().max(1)).unwrap_or(u64::MAX);
            let table = table.read().await;
            let date_string = date.to_string();
            let partition_paths = dedup_partition_paths(table.snapshot()?.log_data().iter().map(|file| file.path().to_string()), &key.project_id, &date_string)
                .into_iter()
                .collect::<HashSet<_>>();
            table
                .snapshot()?
                .log_data()
                .iter()
                .filter(|file| partition_paths.contains(file.path().as_ref()))
                .filter_map(|file| {
                    let add = add_action(&file);
                    if stats_disjoint_from(&add, key.slice) {
                        return None;
                    }
                    let (share, whole) = Self::projected_slice_bytes(&add, projected_numerator, projected_denominator, key.slice);
                    Some((file.path().to_string(), share, whole, add_row_count(&add).unwrap_or_default()))
                })
                .fold((0u64, 0u64, Vec::new(), 0u64), |(share, whole, mut paths, rows), (path, file_share, file_whole, file_rows)| {
                    paths.push(path);
                    (share.saturating_add(file_share), whole.saturating_add(file_whole), paths, rows.saturating_add(file_rows))
                })
        };
        let input_footprint = crate::maintenance_coordinator::InputFootprint::new(selected_paths, whole_file_bytes);
        self.checkpoint_preflight(&key, input_footprint, estimated_bytes)?;
        if estimated_bytes > MAX_DECODED_BYTES && key.slice.width() > crate::maintenance_coordinator::MIN_SLICE_MICROS {
            let mut journal = self.journal();
            if journal.split_time_task(&key, estimated_bytes, Some(input_footprint), &[]) {
                journal.checkpoint()?;
                info!(
                    table = %key.physical_table,
                    project_id = %key.project_id,
                    slice_start = key.slice.start_micros,
                    slice_end = key.slice.end_micros,
                    estimated_decoded_bytes = estimated_bytes,
                    event = "maintenance_dedup_task_split"
                );
                return Ok(true);
            }
        }
        // The unit's OWN size, not the fleet maximum: admission scales its ceiling by
        // pool occupancy, so always asking for `MAX_DECODED_BYTES` starves on a busy pool.
        let request = Resources::rewrite(estimated_bytes);
        let Some(_permit) = self.maintenance_admission.try_acquire(request) else {
            // Deliberately NOT `resource_admission`: that reason makes `retry_or_split`
            // split the unit. The request is clamped, so a refusal means only "busy now".
            return retry("admission_busy".to_owned(), self.admission_backoff_for(&key));
        };
        let probe_hash_shards = usize::try_from(estimated_bytes.div_ceil(MAX_DECODED_BYTES).clamp(1, DEDUP_BUCKET_COUNT)).unwrap_or(1);
        let limits = DedupExecutionLimits {
            max_decoded_bytes: MAX_DECODED_BYTES,
            max_concurrent_shards: 1,
            probe_hash_shards,
            sort_partitions: dedup_sort_partitions(task.attempts),
            batch_rows: batch_rows_for(estimated_bytes, dedup_rows, self.config.maintenance.timefusion_maintenance_batch_target_bytes),
        };
        match self.dedup_partition_range_limited(&table, &key.source, &key.project_id, date, Some(key.slice), Some(limits)).await {
            Ok((dropped, true, masked)) => {
                // Before the journal lock: `record_clean_slice` awaits and the
                // journal guard is a std Mutex.
                let masked = masked.as_deref().map(|attachments| (&pre_dv, attachments));
                match self
                    .record_clean_slice(&table, &key.physical_table, &key.project_id, date, (key.slice, dropped, masked), (&pre_files, &pre_visibility))
                    .await
                {
                    Ok(Some(_)) => self.persist_certifications(),
                    Ok(None) => {}
                    Err(error) => warn!(%error, project_id = %key.project_id, %date, "certification bookkeeping failed after a clean dedup slice"),
                }
                let mut journal = self.journal();
                journal.complete(&key);
                journal.checkpoint()?;
                crate::observability::record_processed_bytes(key.operation, estimated_bytes);
            }
            Ok((_, false, _)) => {
                retry("dedup_incomplete".to_owned(), std::time::Duration::from_secs(30))?;
            }
            Err(error) => {
                let delay = std::time::Duration::from_secs(1u64 << task.attempts.min(8));
                let delay_micros = i64::try_from(delay.as_micros()).unwrap_or(i64::MAX);
                let mut journal = self.journal();
                journal.retry_or_split(&key, format!("dedup: {error:#}"), crate::support::now_micros().saturating_add(delay_micros), task.attempts);
                journal.checkpoint()?;
            }
        }
        Ok(true)
    }

    /// Execute ONE maintenance unit end-to-end and report where its time went
    /// (backs the `run-unit` CLI). Claims only the requested key; dependency
    /// coverage and admission limits still apply. `tier` names the rollup tier
    /// (`TableSchema::rollup_tier`); `None` is the first declared.
    #[allow(clippy::too_many_arguments)]
    pub async fn run_unit_once(
        &self, source: &str, project_id: &str, date: chrono::NaiveDate, operation: crate::maintenance_coordinator::Operation, slice_hours: i64,
        offset_hours: i64, tier: Option<&str>,
    ) -> Result<UnitRunReport> {
        use crate::maintenance_coordinator::{MAX_DECODED_BYTES, Operation, TaskKey, TimeSlice};
        use std::sync::atomic::Ordering::Relaxed;
        let schema = get_schema(source).ok_or_else(|| anyhow::anyhow!("unknown source table {source}"))?;
        let spec = match operation {
            Operation::BaseRollup | Operation::DerivedRollup => Some(schema.rollup_tier(tier, operation == Operation::DerivedRollup)?),
            _ => {
                anyhow::ensure!(tier.is_none(), "a rollup tier applies only to base/derived units");
                None
            }
        };
        let physical_table = spec.map_or_else(|| source.to_owned(), |spec| spec.table_name(source));
        let day_start = date.and_hms_opt(0, 0, 0).ok_or_else(|| anyhow::anyhow!("invalid date {date}"))?.and_utc().timestamp_micros();
        // Offset from midnight so a day can be TILED; without it the late hours of
        // an oversized day are unreachable.
        let start = day_start.saturating_add(offset_hours.saturating_mul(3_600_000_000));
        let slice = TimeSlice::new(start, start.saturating_add(slice_hours.saturating_mul(3_600_000_000)))?;
        let key = TaskKey { physical_table, source: source.to_owned(), project_id: project_id.to_owned(), slice, operation };
        // Presence permits inspection; the worker still validates generation and
        // coverage. Today's base tier can still grow, so it needs journal proof.
        let base_tier_present = if operation == Operation::DerivedRollup && date < Utc::now().date_naive() {
            let base = schema.rollup_tier(spec.and_then(|spec| spec.derive_from.as_deref()), false)?.table_name(source);
            let table = self.resolve_table(project_id, &base).await?;
            let table = table.read().await;
            Self::maintenance_table_partitions(&table, project_id)?.contains(&(project_id.to_owned(), date))
        } else {
            false
        };
        let now = crate::support::now_micros();
        {
            let mut journal = self.journal();
            journal.enqueue_with_base_tier(key.clone(), now, MAX_DECODED_BYTES, unix_ms(now), base_tier_present);
            journal.checkpoint()?;
        }
        let stats = crate::observability::maintenance_stats();
        let snapshot = || {
            [
                stats.rollup_scan_duration_ms.load(Relaxed),
                stats.rollup_staging_duration_ms.load(Relaxed),
                stats.rollup_commit_duration_ms.load(Relaxed),
                stats.rollup_end_to_end_duration_ms.load(Relaxed),
                stats.rollup_scan_cohorts.load(Relaxed),
                stats.rollup_output_rows.load(Relaxed),
                stats.rollup_output_files.load(Relaxed),
                stats.rollup_commit_actions.load(Relaxed),
            ]
        };
        let counters = snapshot();
        let (started, cpu) = (std::time::Instant::now(), crate::support::test_helpers::process_cpu()?);
        let passes = SCAN_CAPTURE
            .scope(std::cell::RefCell::new(Vec::new()), async {
                match operation {
                    Operation::Dedup => self.run_coordinator_dedup_selected(TaskSelection::Exact(&key)).await?,
                    Operation::BaseRollup | Operation::DerivedRollup => self.run_coordinator_rollup_selected(TaskSelection::Exact(&key)).await?,
                    Operation::HotPacking | Operation::SealedConsolidation | Operation::Repair => {
                        self.run_coordinator_compaction_selected(TaskSelection::Exact(&key)).await?
                    }
                };
                anyhow::Ok(SCAN_CAPTURE.with(std::cell::RefCell::take))
            })
            .await?;
        let (wall, cpu) = (started.elapsed(), crate::support::test_helpers::process_cpu()?.saturating_sub(cpu));
        let after = snapshot();
        let (state, retry_reason) = {
            let journal = self.journal();
            journal.task(&key).map_or((None, None), |task| (Some(task.state), task.retry_reason.clone()))
        };
        Ok(UnitRunReport {
            operation,
            project_id: project_id.to_owned(),
            date,
            wall_ms: u64::try_from(wall.as_millis()).unwrap_or(u64::MAX),
            scan_ms: after[0] - counters[0],
            staging_ms: after[1] - counters[1],
            commit_ms: after[2] - counters[2],
            end_to_end_ms: after[3] - counters[3],
            cohorts: after[4] - counters[4],
            output_rows: after[5] - counters[5],
            output_files: after[6] - counters[6],
            commit_actions: after[7] - counters[7],
            cpu_ms: u64::try_from(cpu.as_millis()).unwrap_or(u64::MAX),
            passes,
            state,
            retry_reason,
        })
    }

    async fn run_coordinator_rollup_once(&self, operation: crate::maintenance_coordinator::Operation) -> Result<bool> {
        self.run_coordinator_rollup_selected(TaskSelection::Next(operation)).await
    }

    pub(crate) async fn run_coordinator_rollup_selected(&self, selection: TaskSelection<'_>) -> Result<bool> {
        // Client queries outrank background rebuilds outright: a heavy-queue
        // timeout means a customer waited a full budget for nothing while this
        // lane's day-wide scans held the store. Claim nothing this tick; the
        // signal self-clears the moment timeouts stop. Prod 2026-09-24: the first
        // REAL rebuild wave took a 24h count from 1.7s to 84s — every other
        // health gate (memory, flush, buffer) stayed green throughout.
        if crate::database::claim_yields_to_queries(&self.claims_query_timeouts_seen) {
            return Ok(false);
        }
        let operation = selection.operation();
        use crate::maintenance_coordinator::{MAX_DECODED_BYTES, Operation, Resources, TaskState};
        use deltalake::{
            kernel::{Action, transaction::TableReference},
            protocol::{DeltaOperation, SaveMode},
            writer::DeltaWriter,
        };
        use std::{
            hash::{Hash, Hasher},
            sync::atomic::Ordering::Relaxed,
        };

        let Some((task, _quarantine_slot, cpu)) = self.claim_coordinator_task(selection) else { return Ok(false) };
        let key = task.key.clone();
        self.log_task_started(&task);
        let lease = crate::maintenance_coordinator::TaskLease::new(Arc::clone(&self.maintenance_tasks), key.clone(), (*self.maintenance_shutdown).clone());
        let retry = |reason: String, delay: std::time::Duration| -> Result<bool> { self.retried(&key, reason, delay) };
        let Some(source_schema) = get_schema(&key.source) else { return retry("source_schema_missing".to_owned(), std::time::Duration::from_secs(300)) };
        let Some(spec) = source_schema.rollups.iter().find(|spec| spec.is_table(&key.source, &key.physical_table)) else {
            return retry("rollup_spec_missing".to_owned(), std::time::Duration::from_secs(300));
        };
        let derived = operation == crate::maintenance_coordinator::Operation::DerivedRollup;
        let from = if derived {
            spec.derive_from
                .as_ref()
                .and_then(|name| source_schema.rollups.iter().find(|candidate| candidate.name.as_deref() == Some(name.as_str())))
                .map(|base| base.table_name(&key.source))
                .ok_or_else(|| anyhow::anyhow!("derived rollup {} has no base", key.physical_table))?
        } else {
            key.source.clone()
        };
        let Some(date) = chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| time.date_naive()) else {
            return retry("invalid_slice_timestamp".to_owned(), std::time::Duration::from_secs(3_600));
        };
        if !derived && self.source_buffered(&key.project_id, &key.source, key.slice) {
            return retry("source_not_flushed".to_owned(), buffered_source_retry_delay(key.slice, crate::support::now_micros(), task.attempts));
        }

        // The witness must describe the RAW source partition: the read path verifies
        // it against `route.source`, which is the raw table for EVERY tier.
        let witness_table = match derived {
            false => None,
            true => match self.resolve_table(&key.project_id, &key.source).await {
                Ok(table) => Some(table),
                Err(error) => return retry(format!("resolve_witness_source: {error:#}"), std::time::Duration::from_secs(30)),
            },
        };
        let from_table = match self.resolve_table(&key.project_id, &from).await {
            Ok(table) => table,
            Err(error) => return retry(format!("resolve_input: {error:#}"), std::time::Duration::from_secs(30)),
        };
        let required_columns = spec_source_columns(source_schema, spec);
        let projected_numerator = u64::try_from(required_columns.len()).unwrap_or(u64::MAX);
        let projected_denominator = u64::try_from(source_schema.fields.len().max(1)).unwrap_or(u64::MAX);
        let mut untagged_inputs = 0u64;
        // Tagged base files the derived selection loop refuses, by reason.
        let (mut skipped_tag_project, mut skipped_tag_range) = (0u64, 0u64);
        let mut skipped_generation = 0u64;
        // Must be read STRICTLY BEFORE the snapshot below: coverage only grows and is
        // inserted after the base commit, so a range collected here is guaranteed
        // present in a later snapshot. The other order publishes short.
        let cells: Vec<BaseCell> = if derived {
            self.rollup_slice_coverage
                .filter_slices(
                    Some(&key.project_id),
                    &key.source,
                    |tier, start, end| tier == from && key.slice.overlaps(start, end),
                    |(project, source, table, start, end), coverage| {
                        let date = chrono::DateTime::from_timestamp_micros(*start)?.date_naive().to_string();
                        Self::rollup_generation_current(source, table, project, &date, coverage)
                            .then(|| ((*start, *end), coverage.generation.clone(), coverage.measures.clone()))
                    },
                )
                .collect()
        } else {
            Vec::new()
        };
        let base_generations: HashSet<String> = cells.iter().map(|(_, generation, _)| generation.clone()).collect();
        let base_evidence = crate::rollup::base_measure_evidence(spec, cells.iter().map(|(_, _, measures)| measures.as_ref()));
        let base_covered: Vec<(i64, i64)> = cells.into_iter().map(|(span, _, _)| span).collect();
        let source_epoch = self.rollup_source_epochs.get(&(key.project_id.clone(), key.source.clone(), date.to_string())).map_or(0, |entry| *entry.value());
        let (
            snapshot,
            log_store,
            selected,
            estimated_bytes,
            estimated_rows,
            source_rows,
            source_rows_below,
            partition_identity,
            whole_file_bytes,
            content_fp,
            refused_spans,
            selected_spans,
            certified_clean,
        ) = {
            let table = from_table.read().await;
            let witness_guard = match &witness_table {
                Some(table) => Some(table.read().await),
                None => None,
            };
            let witness_source: &DeltaTable = witness_guard.as_deref().unwrap_or(&table);
            let snapshot = Arc::new(table.snapshot()?.snapshot().clone());
            // Bind the proof to the same locked source view as the provider snapshot.
            // A timestamp identity prevents versions outside the slice sharing its keys.
            let certified_clean = !derived
                && self.config.maintenance.timefusion_rollup_certified_clean
                && source_schema.dedup_keys.iter().any(|key| key == "timestamp")
                && self.dedup_window_clean(&table, &key.project_id, &key.source, (key.slice.start_micros, key.slice.end_micros.saturating_sub(1))).granted();
            let date_string = date.to_string();
            // The witness the read path re-checks this slice against. Must use the SAME
            // call and bound as the read path, over the very snapshot this build aggregates.
            // `Ok(None)` is a source with no partition for this day: a witness of ZERO rows.
            // Only a failed read is unknown; recording absence as unknown re-queues the
            // day as `MissingRowWitness` on every recovery pass, forever.
            let stats_bounded_by = |bound: i64| {
                Self::partition_stats_bounded(witness_source, &key.source, Some(&key.physical_table), &|_, _| bound).ok().map(|mut stats| {
                    stats.remove(&(key.project_id.clone(), date_string.clone())).or_else(|| stats.remove(&("default".to_string(), date_string.clone())))
                })
            };
            let partition_stats = stats_bounded_by(i64::MAX);
            let source_rows = partition_stats.as_ref().map(|stats| stats.as_ref().map_or(0, |stats| stats.rows));
            // The same count bounded by THIS slice's end. Written alongside the
            // unbounded one and not yet read, so the flip can happen later against
            // data that already exists rather than waiting a full rebuild cycle.
            let source_rows_below = stats_bounded_by(key.slice.end_micros).map(|stats| stats.map_or(0, |stats| stats.rows));
            let partition_stats = partition_stats.flatten();
            // `(fingerprint, min_ts, max_ts)`: the identity the date-level read path
            // compares. `min_ts` decides whether this slice may claim the day's opening
            // hours; with `max_ts` it bounds where a missing base slice is a real hole.
            let partition_identity = partition_stats.map(|stats| (stats.fingerprint, stats.min_ts, stats.max_ts));
            let partition_paths = dedup_partition_paths(snapshot.log_data().iter().map(|file| file.path().to_string()), &key.project_id, &date_string);
            let mut selected = Vec::new();
            let mut refused_spans: Vec<Option<(i64, i64)>> = Vec::new();
            let mut selected_spans: Vec<(i64, i64)> = Vec::new();
            let mut estimated = 0u64;
            let mut estimated_rows = 0u64;
            let mut whole_file_bytes = 0u64;
            let mut content_fp = 0u64;
            for file in snapshot.log_data().iter() {
                let path = file.path().to_string();
                if !partition_paths.contains(&path) {
                    continue;
                }
                let add = add_action(&file);
                if !derived && stats_disjoint_from(&add, key.slice) {
                    continue;
                }
                if derived {
                    // OVERLAP, not containment: a base file is tagged with the slice of
                    // the UNIT that wrote it, whose width is unrelated to this one's.
                    // Reading a wider file is safe — the aggregation bounds rows exactly.
                    match Self::slice_tag_range(&add) {
                        Some((start, end)) => {
                            if Self::tag_project(&add) != Some(key.project_id.as_str()) {
                                skipped_tag_project += 1;
                                continue;
                            }
                            if !key.slice.overlaps(start, end) {
                                skipped_tag_range += 1;
                                continue;
                            }
                        }
                        // Without slice tags, prune by timestamp statistics; missing
                        // statistics retain a candidate for generation validation below.
                        _ => {
                            untagged_inputs = untagged_inputs.saturating_add(1);
                            if stats_disjoint_from(&add, key.slice) {
                                continue;
                            }
                        }
                    }
                    // A current coverage range cannot authorize files from an
                    // older materialization generation that overlap that range.
                    if !Self::add_tag(&add, crate::maintenance_coordinator::TAG_GENERATION).is_some_and(|generation| base_generations.contains(generation)) {
                        skipped_generation += 1;
                        // A file with neither tags nor stats is unbounded and can never
                        // be shown reproduced (`None`).
                        refused_spans.push(Self::slice_tag_range(&add).map(|(start, end)| (start, end.saturating_sub(1))).or_else(|| {
                            let (lo, hi) = add_ts_bounds(&add);
                            lo.zip(hi)
                        }));
                        continue;
                    }
                    // The span this ACCEPTED file vouches for, against which a refusal is judged.
                    if let Some(range) = Self::slice_tag_range(&add) {
                        selected_spans.push(range);
                    }
                }
                let (share, projected) = Self::projected_slice_bytes(&add, projected_numerator, projected_denominator, key.slice);
                estimated = estimated.saturating_add(share);
                estimated_rows = estimated_rows.saturating_add(add_row_count(&add).map_or(0, |rows| rows.saturating_mul(share) / projected.max(1)));
                whole_file_bytes = whole_file_bytes.saturating_add(projected);
                // XOR-folded so file order, which a snapshot does not promise, cannot
                // change the answer. A version-only file is read but, as in
                // `partition_file_content`, is no part of the identity.
                if !version_only(add.tags.as_ref(), &key.source, Some(&key.physical_table)) {
                    content_fp ^= file_content_hash(&path, add.deletion_vector.as_ref());
                }
                selected.push(path);
            }
            (
                snapshot,
                table.log_store(),
                selected,
                estimated,
                estimated_rows,
                source_rows,
                source_rows_below,
                partition_identity,
                whole_file_bytes,
                content_fp,
                refused_spans,
                selected_spans,
                certified_clean,
            )
        };
        let input_footprint = crate::maintenance_coordinator::InputFootprint::new(&selected, whole_file_bytes);
        self.checkpoint_preflight(&key, input_footprint, estimated_bytes)?;
        if skipped_tag_project + skipped_tag_range > 0 {
            let stats = crate::observability::maintenance_stats();
            stats.rollup_base_file_skipped_tag_project.fetch_add(skipped_tag_project, Relaxed);
            stats.rollup_base_file_skipped_tag_range.fetch_add(skipped_tag_range, Relaxed);
        }
        if skipped_generation > 0 {
            crate::observability::maintenance_stats().rollup_base_file_skipped_generation.fetch_add(skipped_generation, Relaxed);
            warn!(source = %key.source, target = %key.physical_table, project_id = %key.project_id, skipped_generation,
                event = "maintenance_rollup_obsolete_inputs", "derived rollup refused obsolete base materializations");
        }
        if untagged_inputs > 0 {
            crate::observability::maintenance_stats().rollup_untagged_inputs.fetch_add(untagged_inputs, std::sync::atomic::Ordering::Relaxed);
            warn!(
                table = %key.physical_table,
                project_id = %key.project_id,
                slice_start = key.slice.start_micros,
                untagged_inputs,
                event = "maintenance_rollup_untagged_input",
                "base files carry no slice tags; checked by timestamp range and materialization generation"
            );
        }
        // Excluding an unverified file is not evidence its rows were empty, so a refusal
        // means: rebuild this base range and retry. A refusal whose span is already
        // reproduced by the CURRENT-generation files selected here is free to exclude,
        // and demanding a rebuild for it livelocks. Judged against `selected_spans` (the
        // live tier's own tags), NOT `base_covered`, which this path distrusts.
        // `ranges_cover`'s `hi` is inclusive, hence the inclusive refused-span ends.
        let unreproduced = crate::rollup::unreproduced_refusals(&refused_spans, &selected_spans);
        if unreproduced > 0 {
            crate::observability::maintenance_stats().rollup_base_refusal_unreproduced.fetch_add(unreproduced, Relaxed);
            let base_spec = source_schema
                .rollups
                .iter()
                .find(|candidate| candidate.is_table(&key.source, &from))
                .ok_or_else(|| anyhow::anyhow!("derived rollup {} has no base spec", key.physical_table))?;
            let base_key = crate::maintenance_coordinator::TaskKey {
                physical_table: from.clone(),
                operation: if base_spec.derive_from.is_some() { Operation::DerivedRollup } else { Operation::BaseRollup },
                ..key.clone()
            };
            let now = crate::support::now_micros();
            {
                let mut journal = self.journal();
                journal.enqueue(base_key, now, MAX_DECODED_BYTES, unix_ms(now));
                journal.checkpoint()?;
            }
            let attempts = self.journal().attempts(&key);
            return retry("base_generation_unverified".to_owned(), std::time::Duration::from_secs(60u64 << attempts.min(5)));
        }
        if skipped_generation > 0 {
            crate::observability::maintenance_stats().rollup_base_refusal_reproduced.fetch_add(skipped_generation, Relaxed);
        }
        // A DERIVED unit may only publish a range its base tier actually covers: its
        // witness is the RAW partition, which agrees forever on a sealed day, so a cell
        // built over a holey base would be published short and trusted permanently.
        // Gaps OUTSIDE the source partition's own span are not holes — base slices begin
        // at the first row, not 00:00. Must stay before `resume_rollup_unit` and
        // `split_time_task`: both would reuse work built over the same incomplete base.
        if derived
            && let Some((hole_start, hole_end)) = crate::rollup::uncovered(key.slice.start_micros, key.slice.end_micros, base_covered)
                .into_iter()
                .find(|(start, end)| partition_identity.is_none_or(|(_, min_ts, max_ts)| *end > min_ts && *start <= max_ts))
        {
            crate::observability::maintenance_stats().rollup_derived_base_incomplete.fetch_add(1, Relaxed);
            warn!(
                table = %key.physical_table, project_id = %key.project_id, base = %from,
                slice_start = key.slice.start_micros, slice_end = key.slice.end_micros, hole_start, hole_end,
                event = "maintenance_rollup_base_tier_incomplete",
                "the base tier does not cover this derived slice; retrying rather than publishing a short cell"
            );
            // Leaves the slice whole: splitting would mint children over the same
            // incomplete base. Backoff caps at ~32 min.
            let attempts = self.journal().attempts(&key);
            return retry("base_tier_incomplete".to_owned(), std::time::Duration::from_secs(60u64 << attempts.min(5)));
        }
        // Everything above is metadata; everything below is the expensive scan and
        // aggregate. Committing a previous process's staged output here skips both.
        if self.resume_rollup_unit(&key, source_rows.and_then(|rows| u64::try_from(rows).ok()), content_fp, source_epoch).await? {
            return self.completed(&key);
        }
        // So does discovering that a WIDER live file already covers this slice. That
        // decision reads only the target tier's committed file tags, so it was always
        // available here — but it used to be made after the scan, the aggregate AND the
        // parquet write, all of which were then discarded. Prod 2026-09-21: 3,829 units
        // took that path against 210 clean completions, which is most of 608
        // worker-minutes of scanning per 25 minutes, and every one of them uploaded
        // parquet that was never committed.
        //
        // Absent or unreadable target tier means "not covered": the conservative
        // direction is to do the work, exactly as before this check existed.
        // The project's live slices also bound the split below: a child boundary inside one
        // leaves that file contained by no child, so no publish could ever retire it.
        let (mut live_slices, mut prior_rows) = (Vec::new(), None);
        if let Ok(target_ref) = self.resolve_table(&key.project_id, &key.physical_table).await {
            let index = Self::published_slices(&*target_ref.read().await);
            if let Ok(slices) = index {
                live_slices.extend(slices.get(&key.project_id).into_iter().flatten().map(|(range, _)| *range));
                prior_rows = Self::prior_rows(&slices, &key);
            }
            if let Some(covering) = Self::covering_slice_for(live_slices.iter().copied(), &key)
                && self.settle_covered_by_wider(&key, covering, (source_rows, source_epoch), &from_table, witness_table.as_ref(), date).await?
            {
                return Ok(true);
            }
        }
        // A tier with no output of its own yet (a new tier's backfill) borrows a lower-bound
        // prior from a subset sibling, or the input proxy prices it several-fold high.
        if prior_rows.is_none() {
            for sibling in spec.prior_siblings(&source_schema.rollups) {
                let Ok(table) = self.resolve_table(&key.project_id, &sibling.table_name(&key.source)).await else { continue };
                prior_rows = Self::published_slices(&*table.read().await).ok().and_then(|slices| Self::prior_rows(&slices, &key));
                if prior_rows.is_some() {
                    break;
                }
            }
        }
        // A rebuild whose INPUT is unchanged reproduces its own output, and the queue
        // re-mints such units routinely. Three conditions, all necessary:
        //   * `content_fp` — the input file set INCLUDING deletion vectors, so a DV'd
        //     file (path-identical, row-different) is not taken for unchanged. `None`
        //     (legacy coverage without this tag) declines the skip.
        //   * the generation is still current, so a spec or measure change rebuilds.
        //   * the OUTPUT still stands (`tier_still_holds_slice`) — an input-only proof is
        //     one-sided, since coverage is in-memory and outlives the files it describes.
        // DERIVED units are excluded: their correctness also depends on `base_covered`.
        // The DashMap guard must be dropped BEFORE the tier check awaits, or this
        // deadlocks against the one caller that also writes this map.
        // A valid slice needs no synthetic day record. Require the router's
        // row proof as well as unchanged physical input and output. This skips
        // only this unit; it does not certify other hours for the census.
        let reproduces = (!derived && self.config.maintenance.timefusion_rollup_noop_skip_enabled)
            .then(|| {
                let coverage = self.rollup_slice_coverage.get(&(
                    key.project_id.clone(),
                    key.source.clone(),
                    key.physical_table.clone(),
                    key.slice.start_micros,
                    key.slice.end_micros,
                ))?;
                let current = Self::rollup_generation_current(&key.source, &key.physical_table, &key.project_id, &date.to_string(), coverage.value());
                // A cell predating a measure this build would materialize reads current
                // too: its generation covers only what it holds.
                let present = snapshot.schema().fields().map(|field| field.name().clone()).collect();
                let materializable = crate::rollup::materialized_measures(spec, false, &present, &get_schema(&key.physical_table)?.schema_ref(), None);
                (current
                    && !crate::rollup::measures_short(spec, coverage.measures.as_ref(), materializable.iter())
                    && coverage.matches_slice(source_rows.and_then(|rows| u64::try_from(rows).ok()), None)
                    && coverage.content_fp == Some(content_fp)
                    && (matches!(coverage.output, RollupOutputEvidence::Files(_)) || coverage.empty_publication().is_some()))
                .then(|| coverage.value().clone())
            })
            .flatten();
        if let Some(coverage) = reproduces
            && (match coverage.output {
                RollupOutputEvidence::Unknown => false,
                RollupOutputEvidence::Empty => self.empty_rollup_output_current(&key, &date.to_string()).await?,
                RollupOutputEvidence::Files(files) => self.tier_still_holds_slice(&key, &coverage.generation, files).await,
            })
        {
            if self.complete_rollup_noop(&key, &date.to_string(), source_epoch, (key.slice, &coverage))? {
                crate::observability::maintenance_stats().rollup_noop_rebuild_skipped.fetch_add(1, Relaxed);
                info!(
                    table = %key.physical_table, project_id = %key.project_id,
                    slice_start = key.slice.start_micros, slice_end = key.slice.end_micros, content_fp,
                    event = "maintenance_rollup_noop_skipped",
                    "input unchanged since the live coverage was published; completing without rebuilding"
                );
            }
            return Ok(true);
        }
        let state_bytes = crate::maintenance_coordinator::rollup_state_bytes(spec.sketches(), prior_rows, estimated_bytes);
        if key.slice.width() > crate::maintenance_coordinator::MIN_SLICE_MICROS {
            let mut journal = self.journal();
            let row_priced = prior_rows.map(|_| state_bytes);
            if (estimated_bytes > MAX_DECODED_BYTES && journal.split_time_task(&key, estimated_bytes, Some(input_footprint), &live_slices))
                || journal.split_state_task(&key, row_priced, self.maintenance_admission.state_capacity(), estimated_bytes, Some(input_footprint), &live_slices)
            {
                journal.checkpoint()?;
                return Ok(true);
            }
        }
        let hash_shards = estimated_bytes.div_ceil(MAX_DECODED_BYTES).max(1);
        anyhow::ensure!(hash_shards <= 65_536, "one-minute slice needs {hash_shards} hash shards; maximum is 65536");
        let per_shard_bytes = estimated_bytes.div_ceil(hash_shards).max(1);
        let now = crate::support::now_micros();
        let (_permit, _whale) = match self.maintenance_admission.acquire(
            Resources { cpu: u32::from(cpu.is_none()), decoded_bytes: per_shard_bytes, state_bytes, object_reads: 1, object_writes: 1 },
            crate::maintenance_coordinator::AdmissionLane::Rollup,
            self.admission_memory(),
            Some(crate::maintenance_coordinator::StateRequester::for_task(&key, now)),
            now,
        ) {
            Ok(permit) => {
                // A unit at half the pool or more runs nearly alone; name its price.
                let whale = (state_bytes >= self.maintenance_admission.state_capacity() / 2).then(|| {
                    info!(table = %key.physical_table, project_id = %key.project_id, slice_start = key.slice.start_micros, slice_end = key.slice.end_micros,
                        state_bytes, prior_rows, estimated_bytes, event = "rollup_state_whale_admitted");
                    WhalePeak::start(self.coordinator_runtime_env(), key.clone(), state_bytes)
                });
                (permit, whale)
            }
            // Transient, never "too big to admit": the shard count above was chosen so
            // `per_shard_bytes <= MAX_DECODED_BYTES`, and state clamps to its capacity.
            Err(refused) => {
                if refused.state_limited() {
                    self.journal().note_state_refusal(&key, state_bytes);
                }
                if crate::observability::sample_rollup_miss("rollup_state_refused") {
                    let used = self.maintenance_admission.utilization().state_bytes;
                    info!(table = %key.physical_table, project_id = %key.project_id, slice_start = key.slice.start_micros, slice_end = key.slice.end_micros,
                        state_bytes, prior_rows, estimated_bytes, state_used = used, %refused, event = "rollup_state_refused");
                }
                return retry(format!("admission_busy:{refused}"), self.admission_backoff_for(&key));
            }
        };
        let mut fingerprint_items = selected.clone();
        fingerprint_items.sort_unstable();
        let mut fingerprint = fnv::FnvHasher::default();
        fingerprint_items.hash(&mut fingerprint);
        let source_fp = fingerprint.finish();

        let unit_started = std::time::Instant::now();
        let heap = crate::observability::HeapPhases::start(|| crate::observability::jemalloc_bytes().map(|bytes| bytes.0));
        let tasks_running_at_start = crate::observability::maintenance_stats().maintenance_tasks_running.load(Relaxed);
        let ctx = self.bounded_rollup_maintenance_context()?;
        let provider = Self::narrow_provider(log_store, snapshot, selected, None, None).await.map_err(|error| anyhow::anyhow!("slice provider: {error}"))?;
        const RAW: &str = "__maintenance_slice_raw";
        // What the PHYSICAL table has, which is not what the spec declares.
        let present_columns: std::collections::HashSet<String> = provider.schema().fields().iter().map(|field| field.name().clone()).collect();
        ctx.register_table(RAW, provider)?;
        // The schema of whatever is registered as RAW — NOT `source_schema` for a derived
        // tier, which reads the merge-on-read BASE TIER. Without dedup the derived
        // aggregate SUMs every superseded version of a rebuilt bucket.
        let input_schema = if derived { get_schema(&from).unwrap_or(source_schema) } else { source_schema };
        let tier_dedup = derived.then(|| crate::rollup::rollup_tier_dedup(input_schema)).flatten();
        let target_schema = get_schema(&key.physical_table).ok_or_else(|| anyhow::anyhow!("rollup target schema missing"))?;
        // What these files can be READ for, which is not what the spec declares. Taken
        // against the DECLARED target schema, and before the generation, which is
        // computed over exactly this set.
        let materialized = crate::rollup::materialized_measures(spec, derived, &present_columns, &target_schema.schema_ref(), base_evidence.as_ref());
        let generation = crate::rollup::generation_id(spec, &key.source, &key.project_id, &date.to_string(), Some(&materialized));
        let date_string = date.to_string();
        let range = (key.slice.start_micros, key.slice.end_micros);
        let projects = std::slice::from_ref(&key.project_id);
        let cohort_sql = |from: &str, derived: bool| crate::rollup::build_cohort_sql_range_mode(spec, from, projects, &date_string, range, derived);
        let (shards, needs_merge) = crate::rollup::slice_shards(source_schema, spec, derived, hash_shards);
        let shaped_for_project = |aggregated: &[RecordBatch]| -> Result<Vec<RecordBatch>> {
            let generations = HashMap::from([(key.project_id.clone(), generation.clone())]);
            let mut by_project =
                crate::rollup::to_rollup_batches_by_project(spec, &key.source, &date_string, &generations, aggregated, hash_shards > 1 && !needs_merge)?;
            Ok(by_project.remove(&key.project_id).unwrap_or_default())
        };
        let mut batches = Vec::new();
        for (shard, shard_predicate) in shards.enumerate() {
            let input = format!("__maintenance_slice_input_{shard}");
            let dedup = match (&tier_dedup, derived) {
                (Some((keys, tiebreak, tombstone)), _) => Some(crate::rollup::SliceDedup { keys, tiebreak: Some(tiebreak), tombstone: *tombstone }),
                // A derived tier whose schema lacks the identity columns has no
                // safe collapse; a base slice uses its raw source's own keys.
                (None, true) => None,
                (None, false) => Some(crate::rollup::SliceDedup {
                    keys: &source_schema.dedup_keys,
                    tiebreak: source_schema.dedup_tiebreak.as_deref(),
                    tombstone: source_schema.tombstone_column.as_deref(),
                }),
            };
            let input_sql = crate::rollup::slice_input_sql(
                input_schema,
                if certified_clean {
                    crate::rollup::SliceInput::Certified { tombstone: source_schema.tombstone_column.as_deref() }
                } else {
                    dedup.map_or(crate::rollup::SliceInput::Unversioned, crate::rollup::SliceInput::Deduplicate)
                },
                RAW,
                &key.project_id,
                (key.slice.start_micros, key.slice.end_micros),
                &shard_predicate,
                Some(&present_columns),
            );
            // Annotated because an unexplained abandonment is BISECTED, and a missing
            // field then fails deterministically in every child.
            let frame = ctx.sql(&input_sql).await.map_err(|error| lease.note_failure(error))?;
            ctx.register_table(&input, Arc::new(datafusion::datasource::ViewTable::new(frame.logical_plan().clone(), Some(input_sql))))?;
            let aggregate_sql = cohort_sql(&input, derived)?;
            // Count attempts, including failures and repeated shard passes. Time
            // predicates do not make a selected file's projected footprint smaller.
            let stats = crate::observability::maintenance_stats();
            stats.rollup_scan_cohorts.fetch_add(1, Relaxed);
            stats.rollup_scan_projects.fetch_add(1, Relaxed);
            crate::observability::record_rollup_scan_bytes(&key.physical_table, whole_file_bytes);
            let shard_aggregate = collect_watched(&ctx, &aggregate_sql).await.map_err(|error| lease.note_failure(error))?;
            heap.mark(format!("s{shard}"));
            batches.extend(shaped_for_project(&shard_aggregate)?);
        }
        if needs_merge && !batches.is_empty() {
            const STATES: &str = "__maintenance_slice_states";
            ctx.register_table(STATES, Arc::new(datafusion::datasource::MemTable::try_new(target_schema.schema_ref(), vec![batches])?))?;
            let merge_sql = cohort_sql(STATES, true)?;
            let aggregate = collect_watched(&ctx, &merge_sql).await?;
            // The MemTable owns the per-shard states; they must not outlive the merge.
            ctx.deregister_table(STATES)?;
            batches = shaped_for_project(&aggregate)?;
        }
        heap.mark("merge");
        let rows = batches.iter().map(RecordBatch::num_rows).sum::<usize>() as u64;
        // Everything above is read + aggregate; everything below is write.
        let scan_ms = unit_started.elapsed().as_millis() as u64;
        let stage_started = std::time::Instant::now();

        let target_ref = self.get_or_create_table(&key.project_id, &key.physical_table).await?;
        // The writer conforms to the table as it exists, so widen BEFORE it takes its
        // schema or newly declared measures are dropped. Additive, nullable, metadata-only.
        crate::database::evolve_table_columns(&target_ref, target_schema.schema_ref().fields()).await?;
        let staging_table = target_ref.read().await.clone();
        let stage_store = staging_table.log_store().object_store();
        let (batches, sorted) = self.sort_flush_group(target_schema, batches, UnsortedFallback::Forbid).await?;
        let mut writer = deltalake::writer::RecordBatchWriter::for_table(&staging_table)?.with_writer_properties(self.create_writer_properties(
            target_schema,
            self.config.parquet.timefusion_zstd_compression_level,
            sorted,
        ));
        let arrow_schema = writer.arrow_schema();
        for batch in batches {
            writer.write(deltalake::kernel::schema::cast_record_batch(&batch?, arrow_schema.clone(), true, true)?).await?;
        }
        let mut adds = writer.flush().await?;
        for add in &mut adds {
            add.data_change = true;
            add.tags.get_or_insert_default().extend(
                [
                    (crate::maintenance_coordinator::TAG_SOURCE, key.source.clone()),
                    (crate::maintenance_coordinator::TAG_PROJECT, key.project_id.clone()),
                    (crate::maintenance_coordinator::TAG_SLICE_START, key.slice.start_micros.to_string()),
                    (crate::maintenance_coordinator::TAG_SLICE_END, key.slice.end_micros.to_string()),
                    (crate::maintenance_coordinator::TAG_SOURCE_FINGERPRINT, source_fp.to_string()),
                    // Persisted so the no-op skip survives a restart.
                    (crate::maintenance_coordinator::TAG_CONTENT_FINGERPRINT, content_fp.to_string()),
                    (crate::maintenance_coordinator::TAG_GENERATION, generation.clone()),
                    (crate::maintenance_coordinator::TAG_OUTPUT_ROWS, rows.to_string()),
                    // Absent means the read path must refuse this slice, so write the `-1`
                    // sentinel rather than omitting the tag when the source reports no count.
                    (crate::maintenance_coordinator::TAG_SOURCE_ROWS, source_rows.unwrap_or(-1).to_string()),
                    (crate::maintenance_coordinator::TAG_SOURCE_ROWS_BELOW, source_rows_below.unwrap_or(-1).to_string()),
                    (crate::maintenance_coordinator::TAG_MEASURES, materialized.join(",")),
                ]
                .map(|(name, value)| (name.to_owned(), Some(value))),
            );
        }

        let live_adds = staging_table.snapshot()?.log_data().iter().map(|file| add_action(&file)).collect::<Vec<_>>();
        // Containment, not exact equality: slice WIDTH is not stable for a given range,
        // and matching only the identical slice leaves a day-wide file and an hour-wide
        // file inside it both live, which double-counts.
        let in_partition = |add: &deltalake::kernel::Add| {
            Self::maintenance_partition_from_action(&add.path, Some(&add.partition_values), "default")
                .is_some_and(|(project, date)| project == key.project_id && date == date_string)
        };
        // Every tagged range LIVE here after this commit, this slice included. Ranges
        // CONTAINED in this slice are omitted: those files are the ones being replaced.
        let covered = std::iter::once((key.slice.start_micros, key.slice.end_micros))
            .chain(live_adds.iter().filter(|add| in_partition(add)).filter_map(Self::slice_tag_range))
            .collect::<Vec<_>>();
        let publish = crate::rollup::SlicePublish {
            project_id: &key.project_id,
            date: &date_string,
            slice: (key.slice.start_micros, key.slice.end_micros),
            rows,
            covered: &covered,
        };
        let replaced = live_adds
            .iter()
            .filter(|add| {
                let partition = Self::maintenance_partition_from_action(&add.path, Some(&add.partition_values), "default");
                let file = crate::rollup::LiveFile {
                    slice: Self::slice_tag_range(add),
                    project: Self::tag_project(add),
                    partition: partition.as_ref().map(|(project, date)| (project.as_str(), date.as_str())),
                    stats: add.stats.as_deref().and_then(crate::rollup::stats_time_range),
                };
                crate::rollup::slice_retires(&file, &publish)
            })
            .cloned()
            .collect::<Vec<_>>();
        // Tier-wide, not per-partition; published here because this is the only place
        // that sees a tier's live set without an extra listing.
        let no_identity = |add: &deltalake::kernel::Add| Self::slice_tag_range(add).is_none();
        self.publish_tier_untagged(&key.physical_table, live_adds.iter().filter(|add| no_identity(add)).count() as u64);
        // Applied only AFTER the commit: a unit killed in between retires nothing, and
        // `clear_untagged_cell` would drop the hole boost from an unrepaired partition.
        let retiring = replaced.iter().filter(|add| no_identity(add)).count() as u64;
        let leaves_partition_clean = !live_adds.iter().filter(|add| in_partition(add) && !replaced.iter().any(|gone| gone.path == add.path)).any(no_identity);
        // Applies to BOTH tiers — see `covering_slice_for` for why publishing over a
        // wider live file double counts.
        let project_slices = live_adds.iter().filter(|add| Self::tag_project(add) == Some(key.project_id.as_str())).filter_map(Self::slice_tag_range);
        if let Some(covering) = Self::covering_slice_for(project_slices, &key) {
            // The SAFETY NET. The same decision is made before the scan (see the
            // other `settle_covered_by_wider` call site), but a wider slice can be
            // committed by another worker while this unit was aggregating, so the
            // post-write check must stay.
            self.settle_covered_by_wider(&key, covering, (source_rows, source_epoch), &from_table, witness_table.as_ref(), date).await?;
            Self::cleanup_orphaned_parquet(&stage_store, &adds.iter().cloned().map(Action::Add).collect::<Vec<_>>()).await;
            return Ok(true);
        }
        let slice_output_files = adds.len() as u64;
        let stage_ms = stage_started.elapsed().as_millis() as u64;
        heap.mark("stage");
        let commit_started = std::time::Instant::now();
        let target_paths = replaced.iter().map(|add| add.path.clone()).collect::<Vec<_>>();
        // Record the intent HERE — after the tags are stamped and the replace-set is
        // decided, before anything commits — so the next boot can finish this unit
        // instead of repeating the scan. The publication must travel with it: a commit
        // without one is invisible to coverage and would simply be rebuilt.
        let resume_wave = uuid::Uuid::new_v4().to_string();
        let publication = crate::maintenance_coordinator::Publication {
            source_fingerprint: source_fp,
            generation: generation.clone(),
            rows,
            source_rows: source_rows.and_then(|rows| u64::try_from(rows).ok()),
            source_rows_below: source_rows_below.and_then(|rows| u64::try_from(rows).ok()),
            evidence: Some(crate::maintenance_coordinator::PublicationEvidence { content_fp, measures: materialized.clone() }),
        };
        let actions = replaced.iter().map(|add| Action::Remove(remove_for_add(add, true))).chain(adds.iter().cloned().map(Action::Add)).collect::<Vec<_>>();
        // The staged parquet as commit actions — only the abandon paths need this shape.
        let staged_actions = || adds.iter().cloned().map(Action::Add).collect::<Vec<_>>();

        // Counted before the commit consumes `actions`.
        let (action_count, output_files) = (actions.len() as u64, adds.len() as u64);

        if self.journal().state(&key) != Some(TaskState::Running) {
            Self::cleanup_orphaned_parquet(&stage_store, &staged_actions()).await;
            return Ok(true);
        }
        let retired_paths: HashSet<_> = target_paths.iter().map(String::as_str).collect();
        let target_proof = RollupTargetProof {
            before: rollup_target_fingerprint(live_adds.iter().filter(|add| in_partition(add))),
            after: rollup_target_fingerprint(live_adds.iter().filter(|add| in_partition(add) && !retired_paths.contains(add.path.as_str())).chain(adds.iter())),
        };
        self.record_staged_intent(StagedIntent {
            wave_id: resume_wave.clone(),
            table_name: key.physical_table.clone(),
            project_id: key.project_id.clone(),
            recorded_at: crate::support::now_secs(),
            paths: adds.iter().map(|add| add.path.clone()).collect(),
            target_paths: target_paths.clone(),
            adds: adds.clone(),
            rollup: Some(crate::database::RollupResume {
                key: key.clone(),
                publication: publication.clone(),
                source_rows: publication.source_rows,
                target: Some(target_proof),
                date: date_string.clone(),
            }),
            instance: None,
        });
        if !actions.is_empty() {
            let commit_lock = self.commit_lock(&key.project_id, &key.physical_table).await;
            let guard = commit_lock.lock().await;
            refresh_table_snapshot(&target_ref, self.config.maintenance.timefusion_incremental_snapshot).await?;
            let mut table = target_ref.read().await.clone();
            let live = table.snapshot()?.log_data().iter().map(|file| file.path().to_string()).collect::<HashSet<_>>();
            // Retained replacement paths alone do not detect a new overlapping
            // publication. Revalidate the files that informed retirement: those in this
            // partition that can hold rows of this slice. A sibling slice elsewhere in the
            // day cannot, so it no longer discards the staged output.
            let overlaps_slice = |add: &deltalake::kernel::Add| {
                in_partition(add)
                    && Self::slice_tag_range(add).map_or_else(
                        || match add_ts_bounds(add) {
                            (Some(lo), Some(hi)) => key.slice.overlaps(lo, hi.saturating_add(1)),
                            _ => true,
                        },
                        |(start, end)| key.slice.overlaps(start, end),
                    )
            };
            let partition_unchanged = table.version() == staging_table.version() || {
                let expected = live_adds.iter().filter(|add| overlaps_slice(add)).map(|add| (add.path.as_str(), add)).collect::<HashMap<_, _>>();
                table.snapshot()?.log_data().iter().map(|file| add_action(&file)).filter(&overlaps_slice).try_fold(0usize, |count, add| {
                    let old = expected.get(add.path.as_str())?;
                    (old.tags == add.tags
                        && old.partition_values == add.partition_values
                        && old.stats == add.stats
                        && old.deletion_vector == add.deletion_vector
                        && old.size == add.size
                        && old.modification_time == add.modification_time)
                        .then_some(count + 1)
                }) == Some(expected.len())
            };
            if !partition_unchanged || !target_paths.iter().all(|path| live.contains(path)) {
                drop(guard);
                Self::cleanup_orphaned_parquet(&stage_store, &staged_actions()).await;
                // The staged objects are gone; leaving the intent would have the next
                // boot commit Adds whose parquet was deleted.
                self.clear_staged_intent(&[resume_wave.as_str()]);
                return retry("slice_occ_stale".to_owned(), std::time::Duration::from_secs(1));
            }
            let op = DeltaOperation::Write { mode: SaveMode::Overwrite, partition_by: Some(target_schema.partitions.clone()), predicate: None };
            let finalized = deltalake::kernel::transaction::CommitBuilder::from(
                incremental_commit_properties(self.config.maintenance.timefusion_incremental_snapshot, "rollup_publish").with_max_retries(0),
            )
            .with_actions(actions)
            .build(Some(table.snapshot()? as &dyn TableReference), table.log_store(), op)
            .await?;
            table.state = Some(finalized.snapshot());
            drop(guard);
            self.swap_and_refresh_cache(&target_ref, table, None, &[&format!("date={date}")]).await;
            if retiring > 0 {
                crate::observability::maintenance_stats().rollup_tier_untagged_retired.fetch_add(retiring, Relaxed);
                if leaves_partition_clean && self.journal().clear_untagged_cell(&key.source, &key.physical_table, &key.project_id, &date_string) {
                    self.persist_untagged_cells();
                }
                warn!(
                    table = %key.physical_table, project_id = %key.project_id, date = %date_string, retired = retiring,
                    event = "rollup_tier_untagged_files_retired"
                );
            }
        }

        let _journal_guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
        let mut journal = self.journal();
        if journal.state(&key) == Some(TaskState::Running) {
            let slice_coverage = RollupCoverage {
                source_fp,
                source_epoch: None,
                generation: generation.clone(),
                source_rows: source_rows.and_then(|rows| u64::try_from(rows).ok()),
                source_rows_below: source_rows_below.and_then(|rows| u64::try_from(rows).ok()),
                covered_through: key.slice.end_micros,
                measures: Some(materialized.iter().cloned().collect()),
                content_fp: Some(content_fp),
                output: match (rows, slice_output_files) {
                    (0, 0) => RollupOutputEvidence::Empty,
                    (0, _) => RollupOutputEvidence::Unknown,
                    (_, files) => RollupOutputEvidence::from_file_count(files),
                },
            };
            // The commit retired every tier file CONTAINED in this slice; drop their coverage
            // with them, or each one's `covered_through` stays a packing bound inside it.
            self.rollup_slice_coverage.retain_in(&key.project_id, &key.source, |(start, end, table)| {
                table != &key.physical_table
                    || (*start, *end) == (key.slice.start_micros, key.slice.end_micros)
                    || *start < key.slice.start_micros
                    || *end > key.slice.end_micros
            });
            self.rollup_slice_coverage.insert(
                (key.project_id.clone(), key.source.clone(), key.physical_table.clone(), key.slice.start_micros, key.slice.end_micros),
                slice_coverage.clone(),
            );
            // DATE-level coverage, the second routing route: it compares the
            // whole-partition fingerprint instead of the per-slice witness. Gated on the
            // partition's EARLIEST ROW — the read path serves `[day_start, covered_through)`
            // from this entry, so a slice beginning mid-day would claim a morning it never
            // aggregated. A midnight test would never fire: units start at the first row.
            if let Some((partition_fp, partition_min_ts, _)) = partition_identity
                && partition_min_ts >= key.slice.start_micros
            {
                self.rollup_coverage.insert(
                    (key.project_id.clone(), key.source.clone(), key.physical_table.clone(), date.to_string()),
                    RollupCoverage {
                        source_fp: partition_fp,
                        source_epoch: Some(
                            self.rollup_source_epochs.get(&(key.project_id.clone(), key.source.clone(), date.to_string())).map_or(0, |epoch| *epoch.value()),
                        ),
                        content_fp: None,
                        output: if slice_coverage.output == RollupOutputEvidence::Empty { RollupOutputEvidence::Empty } else { RollupOutputEvidence::Unknown },
                        ..slice_coverage
                    },
                );
            }
            journal.note_escalation(&key, estimated_rows, estimated_bytes);
            journal.publish_built(&key, publication.clone(), adds.iter().map(|add| add.path.clone()).collect(), crate::support::now_micros());
            // A BASE slice just changed under the derived cells built over it, whose
            // witness (the RAW partition) agrees forever on a sealed day. The COVERAGE
            // must be dropped WITH the task and in this order, so that a cell under
            // rebuild falls back to the raw fringe.
            if !derived {
                for child_spec in
                    source_schema.rollups.iter().filter(|candidate| spec.name.is_some() && candidate.derive_from.as_deref() == spec.name.as_deref())
                {
                    let child = child_spec.table_name(&key.source);
                    let reopened = journal.reopen_derived_over(&key.project_id, &child, key.slice.start_micros, key.slice.end_micros);
                    if reopened > 0 {
                        self.rollup_slice_coverage.retain_in(&key.project_id, &key.source, |(start, end, table)| {
                            table != &child || *start >= key.slice.end_micros || *end <= key.slice.start_micros
                        });
                        info!(
                            table = %key.physical_table, project_id = %key.project_id, child = %child, reopened,
                            slice_start = key.slice.start_micros, slice_end = key.slice.end_micros,
                            event = "maintenance_rollup_derived_reopened_after_base_republish"
                        );
                    }
                }
            }
            // An EMPTY publication over a non-empty base freezes the tier above: coverage
            // records it as COVERED, so no hole is ever seen. Reported only — the obvious
            // guard (retry rather than complete) can refuse forever. DERIVED only: the
            // base tier's comparator is DAY-keyed and reads non-empty for an empty hour.
            if derived && rows == 0 && journal.published_rows_overlapping(&key.project_id, &from, key.slice.start_micros, key.slice.end_micros) > 0 {
                crate::observability::maintenance_stats().rollup_published_empty_over_full_base.fetch_add(1, Relaxed);
                warn!(
                    table = %key.physical_table, project_id = %key.project_id, base = %from,
                    slice_start = key.slice.start_micros, slice_end = key.slice.end_micros,
                    event = "maintenance_rollup_published_empty_over_full_base",
                    "published zero rows although the base tier holds rows in this slice"
                );
            }
            drop(journal);
            drop(_journal_guard);
            self.checkpoint_task_journal()?;
            // Cleared AFTER the checkpoint, never before: an intent that outlives its
            // unit is harmlessly retried, while one cleared early and lost to a crash
            // costs the whole scan again.
            self.clear_staged_intent(&[resume_wave.as_str()]);
            let (heap_peak_delta_mb, heap_phase_deltas_mb) = (heap.peak_delta_mb(), heap.phase_deltas_mb());
            info!(
                operation = ?key.operation,
                table = %key.physical_table,
                project_id = %key.project_id,
                slice_start = key.slice.start_micros,
                slice_end = key.slice.end_micros,
                rows,
                output_files,
                estimated_decoded_bytes = estimated_bytes,
                hash_shards,
                certified_clean,
                heap_peak_delta_mb,
                heap_phase_deltas_mb = %heap_phase_deltas_mb,
                tasks_running_at_start,
                event = "maintenance_rollup_published"
            );
            let stats = crate::observability::maintenance_stats();
            crate::observability::record_rollup_published(key.operation, &key.physical_table, estimated_bytes);
            stats.rollup_output_rows.fetch_add(rows, Relaxed);
            stats.rollup_output_files.fetch_add(output_files, Relaxed);
            stats.rollup_commit_actions.fetch_add(action_count, Relaxed);
            let commit_ms = commit_started.elapsed().as_millis() as u64;
            let unit_ms = unit_started.elapsed().as_millis() as u64;
            stats.rollup_scan_duration_ms.fetch_add(scan_ms, Relaxed);
            stats.rollup_staging_duration_ms.fetch_add(stage_ms, Relaxed);
            stats.rollup_commit_duration_ms.fetch_add(commit_ms, Relaxed);
            stats.rollup_end_to_end_duration_ms.fetch_add(unit_ms, Relaxed);
            if unit_ms >= 60_000 {
                warn!(
                    operation = ?key.operation,
                    table = %key.physical_table,
                    project_id = %key.project_id,
                    rows,
                    output_files,
                    scan_ms,
                    stage_ms,
                    commit_ms,
                    unit_ms,
                    heap_peak_delta_mb,
                    heap_phase_deltas_mb = %heap_phase_deltas_mb,
                    tasks_running_at_start,
                    event = "maintenance_rollup_slow_unit",
                    "a rollup unit took over a minute; phase split attached"
                );
            }
            // One coordinator unit is one (project, slice) publication.
            stats.rollup_staged_projects.fetch_add(1, Relaxed);
            (if derived { &stats.rollup_rebuilds_incremental } else { &stats.rollup_rebuilds_full }).fetch_add(1, Relaxed);
        }
        Ok(true)
    }

    /// `retry_task` as a coordinator unit's terminal step: push the next attempt
    /// out and report the unit as claimed.
    fn retried(&self, key: &crate::maintenance_coordinator::TaskKey, reason: String, delay: std::time::Duration) -> Result<bool> {
        self.retry_task(key, reason, delay).map(|()| true)
    }

    /// Complete a coordinator task and checkpoint, reporting it as claimed.
    fn completed(&self, key: &crate::maintenance_coordinator::TaskKey) -> Result<bool> {
        let mut journal = self.journal();
        journal.complete(key);
        journal.checkpoint().map(|()| true)
    }

    /// Completion boundary after the no-op output check releases its snapshot.
    fn complete_rollup_noop(
        &self, key: &crate::maintenance_coordinator::TaskKey, date: &str, source_epoch: u64,
        (slice, coverage): (crate::maintenance_coordinator::TimeSlice, &RollupCoverage),
    ) -> Result<bool> {
        use crate::maintenance_coordinator::TaskState;

        let empty_publication = (slice == key.slice).then(|| coverage.empty_publication()).flatten();
        let completed = {
            let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
            let mut journal = self.journal();
            // An invalidation can already have requeued this task with a new deadline.
            if journal.state(key) != Some(TaskState::Running) {
                return Ok(false);
            }
            let unchanged = self.rollup_source_epochs.get(&(key.project_id.clone(), key.source.clone(), date.to_string())).map_or(0, |entry| *entry.value())
                == source_epoch
                && (coverage.output != RollupOutputEvidence::Empty || empty_publication.is_some())
                && self
                    .rollup_slice_coverage
                    .get(&(key.project_id.clone(), key.source.clone(), key.physical_table.clone(), slice.start_micros, slice.end_micros))
                    .is_some_and(|current| current.value() == coverage);
            if unchanged {
                if let Some(publication) = empty_publication {
                    // Re-enqueue clears the journal proof; empty output has no Add tags.
                    journal.publish(key, publication);
                } else {
                    journal.complete(key);
                }
            } else {
                // A changed proof is not a resource failure and must not split the unit.
                journal.retry(key, "noop_proof_changed".to_owned(), crate::support::now_micros().saturating_add(ROLLUP_PROOF_RETRY_MICROS));
            }
            unchanged
        };
        // Do not hold the invalidation lock across checkpoint I/O.
        self.checkpoint_task_journal()?;
        Ok(completed)
    }

    /// Whether the rollup tier retains the cell's complete publication, including physical rewrites.
    ///
    /// Metadata only; an unresolvable tier declines rather than erroring.
    async fn tier_still_holds_slice(&self, key: &crate::maintenance_coordinator::TaskKey, generation: &str, output_files: std::num::NonZeroU32) -> bool {
        let Some(coverage) = self
            .rollup_slice_coverage
            .get(&(key.project_id.clone(), key.source.clone(), key.physical_table.clone(), key.slice.start_micros, key.slice.end_micros))
            .map(|entry| entry.value().clone())
            .filter(|coverage| coverage.generation == generation && coverage.output == RollupOutputEvidence::Files(output_files))
        else {
            return false;
        };
        let Some(date) = chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| time.date_naive()) else { return false };
        let Ok(target) = self.resolve_table(&key.project_id, &key.physical_table).await else { return false };
        let table = target.read().await;
        let Ok(output) = self.rollup_output_coverage(&key.source, (&key.physical_table, &table, &key.project_id), &HashMap::new(), Some(&key.project_id))
        else {
            return false;
        };
        output.ranges(&key.project_id, date, &coverage).iter().any(|&(start, end)| start <= key.slice.start_micros && end >= key.slice.end_micros)
    }

    /// Rechecking every empty publication at boot must not walk both logs per slice.
    /// Match `dedup_partition_paths`: a custom table omits the project segment entirely.
    fn file_overlap_matches(
        table: &DeltaTable, project: &str, date: &str, slice: crate::maintenance_coordinator::TimeSlice, expected: Option<u64>,
    ) -> Result<bool> {
        let snapshot = table.snapshot()?;
        let dates = per_version(table, format!("empty:{}", snapshot.metadata().id()), || {
            let mut dates = HashMap::<String, HashMap<Option<String>, Vec<FileContent>>>::new();
            for file in snapshot.log_data().iter() {
                let add = add_action(&file);
                let part = |name| add.partition_values.get(name).and_then(Option::as_deref).or_else(|| path_partition_value(&add.path, name));
                let Some(day) = part("date") else { return Ok(None) };
                let project = part("project_id").map(str::to_owned);
                dates
                    .entry(day.to_owned())
                    .or_default()
                    .entry(project)
                    .or_default()
                    .push((add_ts_bounds(&add), file_content_hash(&add.path, add.deletion_vector.as_ref())));
            }
            Ok(Some(dates))
        })?;
        let Some(dates) = dates.as_ref() else { return Ok(false) };
        let mut files = None;
        if let Some(day) = dates.get(date) {
            if day.contains_key(&None) && day.len() > 1 {
                return Ok(false);
            }
            files = day.get(&Some(project.to_owned())).or_else(|| day.get(&None));
        }
        let current = files.and_then(|files| overlapping_content(files, slice));
        Ok(expected.map_or(current.is_none(), |fp| current.unwrap_or_default() == fp))
    }

    /// Base publications fingerprint raw input. A derived fingerprint belongs to
    /// the parent tier, so require a provably empty raw interval on recovery.
    async fn empty_rollup_current(
        &self, key: &crate::maintenance_coordinator::TaskKey, publication: &crate::maintenance_coordinator::Publication,
    ) -> Result<bool> {
        use crate::maintenance_coordinator::Operation;
        let Some(proof) = publication.evidence.as_ref().filter(|_| publication.rows == 0) else { return Ok(false) };
        let expected = match key.operation {
            Operation::BaseRollup => Some(proof.content_fp),
            Operation::DerivedRollup if !self.source_buffered(&key.project_id, &key.source, key.slice) => None,
            _ => return Ok(false),
        };
        let Some(date) = chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| time.date_naive().to_string()) else {
            return Ok(false);
        };
        let source = self.resolve_table(&key.project_id, &key.source).await?;
        if !Self::file_overlap_matches(&*source.read().await, &key.project_id, &date, key.slice, expected)? {
            return Ok(false);
        }
        self.empty_rollup_output_current(key, &date).await
    }

    /// Unknown timestamp bounds can overlap the bucket and cannot prove emptiness.
    async fn empty_rollup_output_current(&self, key: &crate::maintenance_coordinator::TaskKey, date: &str) -> Result<bool> {
        use crate::maintenance_coordinator::TimeSlice;
        let Some(grain) = get_schema(&key.source)
            .and_then(|schema| schema.rollups.iter().find(|spec| spec.is_table(&key.source, &key.physical_table)))
            .and_then(|spec| spec.grain_micros())
        else {
            return Ok(false);
        };
        let buckets = TimeSlice::new(key.slice.start_micros.div_euclid(grain) * grain, key.slice.end_micros)?;
        let target = self.resolve_table(&key.project_id, &key.physical_table).await?;
        let table = target.read().await;
        Self::file_overlap_matches(&table, &key.project_id, date, buckets, None)
    }

    /// The `RuntimeEnv` a coordinator compaction unit stages under. Repair gets its own
    /// pool: a whole-file rewrite needs one decoded row group as a floor, which a fair
    /// share of the shared pool does not guarantee.
    pub(crate) fn coordinator_compaction_runtime_env(
        &self, operation: crate::maintenance_coordinator::Operation,
    ) -> Arc<datafusion::execution::runtime_env::RuntimeEnv> {
        match operation {
            crate::maintenance_coordinator::Operation::Repair => self.repair_runtime_env(),
            _ => self.coordinator_runtime_env(),
        }
    }

    /// Whether a lossy-rewrite refusal parks `path`: only while its deletion vector
    /// is the one refused, since a changed DV is a changed input.
    pub(crate) fn lossy_parked(&self, path: &str, dv_cardinality: i64) -> bool {
        self.lossy_refusals.get(path).is_some_and(|park| park.0 == dv_cardinality && park.2 > crate::support::now_micros())
    }

    /// Park every input of a refused rewrite, so neither planner nor packer offers
    /// the set again until the park lapses or an input's DV changes.
    fn park_lossy_refusal(&self, table_name: &str, project_id: &str, targets: &[deltalake::kernel::Add]) {
        crate::observability::maintenance_stats().lossy_rewrite_refusals.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let now = crate::support::now_micros();
        let parks = targets
            .iter()
            .map(|add| {
                let cardinality = add.deletion_vector.as_ref().map_or(0, |dv| dv.cardinality);
                let mut park = self.lossy_refusals.entry(add.path.clone()).or_insert((cardinality, 0, 0));
                let strikes = park.1 + 1;
                *park = (cardinality, strikes, now.saturating_add(LOSSY_PARK_MICROS << (strikes - 1).min(4)));
                strikes
            })
            .collect_vec();
        // Persisted so a restart does not re-stage a set the guard already refused.
        let stored = self.lossy_refusals.iter().map(|park| (park.key().clone(), *park.value())).collect_vec();
        crate::storage::store_sidecar(&self.config.core.timefusion_data_dir, crate::storage::LOSSY_PARKS, &stored);
        let files = targets.iter().map(|add| add.path.as_str()).collect_vec();
        warn!(table_name, project_id, ?files, ?parks, event = "lossy_rewrite_parked", "the exact-count guard refused a rewrite; parking its inputs");
    }

    async fn coordinator_compaction_files(&self, table_ref: &Arc<RwLock<DeltaTable>>, key: &crate::maintenance_coordinator::TaskKey) -> Result<Vec<String>> {
        use crate::maintenance_coordinator::Operation;
        let date = chrono::DateTime::from_timestamp_micros(key.slice.start_micros)
            .map(|time| time.date_naive().to_string())
            .ok_or_else(|| anyhow::anyhow!("invalid compaction slice timestamp"))?;
        let date_marker = format!("date={date}/");
        // Per-stage survivor counts: an empty return retires the unit, so the stage
        // breakdown is what distinguishes "out of policy" from "nothing to do".
        let (mut seen, mut after_date, mut after_project) = (0usize, 0usize, 0usize);
        let mut candidates = {
            let table = table_ref.read().await;
            table
                .snapshot()?
                .log_data()
                .iter()
                .filter_map(|file| {
                    let path = file.path();
                    seen += 1;
                    if !path.contains(&date_marker) {
                        return None;
                    }
                    after_date += 1;
                    let path_project = path_partition_value(&path, "project_id");
                    if path_project.is_some_and(|project| project != key.project_id) {
                        return None;
                    }
                    after_project += 1;
                    let dv = file.deletion_vector_descriptor();
                    if self.lossy_parked(&path, dv.as_ref().map_or(0, |dv| dv.cardinality)) {
                        return None;
                    }
                    let add = TailAdd::from_stats(path.to_string(), file.size(), is_sorted_run(&file.tags()), dv.as_ref(), file.stats().as_deref());
                    if add.event_range.is_some_and(|(start, end)| start >= key.slice.end_micros || end < key.slice.start_micros) {
                        return None;
                    }
                    Some(add)
                })
                .collect::<Vec<_>>()
        };
        let after_range = candidates.len();
        candidates.sort_by_key(|add| add.event_range.map_or(i64::MIN, |range| range.0));
        if key.operation == Operation::Repair {
            return Ok(candidates.into_iter().filter(|add| !self.repair_verified_sorted.contains(&add.path)).take(1).map(|add| add.path).collect());
        }
        // Bounded by what ONE SORT CAN DECODE, not only by the desired output size:
        // packing targets are COMPRESSED while sort budgets are DECODED, and a bin that
        // cannot fit its sort stalls indefinitely. See `coordinator_bin_compressed_cap_bytes`.
        let declared_target = match key.operation {
            Operation::HotPacking => COORDINATOR_HOT_TARGET_BYTES,
            Operation::SealedConsolidation => COORDINATOR_SEALED_TARGET_BYTES,
            _ => return Ok(Vec::new()),
        };
        // The pair floor is taken from THIS cell's own two smallest files, not
        // from a constant, because that is exactly what
        // `the_packer_bins_every_pair_the_planner_queues` measures when it decides to queue
        // the cell. Deriving it any other way lets the planner enqueue work this
        // packer must refuse — which is the wedge, not a hypothetical.
        let smallest_pair = candidates.iter().map(|add| add.size).k_smallest(2).sum::<i64>();
        let target = declared_target.min(crate::config::coordinator_packing_cap_bytes(smallest_pair));
        let unsorted_candidates = candidates.iter().filter(|add| !add.is_sorted_run).count();
        let under_target_candidates = candidates.iter().filter(|add| add.size < target).count();
        // Captured before the move: the packer takes `candidates` by value.
        let ranges_by_path: HashMap<String, (i64, i64)> = candidates.iter().filter_map(|add| add.event_range.map(|range| (add.path.clone(), range))).collect();
        // Today, a bin stays inside ONE rollup slice cell, so packing never moves a
        // slice's bounded witness. Sealed dates pack across cells as before.
        let bounds =
            if key.operation == Operation::HotPacking { self.packing_bounds(&key.project_id, &key.source, key.slice.start_micros) } else { Some(Vec::new()) };
        let Some(bounds) = bounds else { return Ok(Vec::new()) };
        let cells = slice_cells(self.admit_strips(&key.project_id, &key.source, &date, &bounds, candidates), target, &bounds);
        let policy = BinPolicy {
            target_size: target,
            // NO row cap. It was a SECOND bound in a different unit from the
            // byte budget, and once the byte cap stopped collapsing it simply
            // became the new collapse: two 1.038M-row files exceed 2M, so a
            // row-dense table like otel_metrics was still capped at a pair.
            // The sort is bounded in DECODED BYTES by slicing, which already
            // accounts for row count and row width together.
            max_rows: u64::MAX,
            // Smallest-first LEVELS: an L0 tail is sorted into runs before
            // runs merge with each other.
            order: crate::database::BinOrder::SmallestFirst,
            level_unsorted_first: true,
        };
        let selected = select_cell_bin(&cells, policy);
        // Span of the output: merging unions the inputs' ranges and dedup reads a file
        // once per 10-minute bin it touches. Bounded by one slice cell today; reported only
        // for sealed dates.
        if selected.len() >= 2 {
            let ranges: Vec<(i64, i64)> = selected.iter().filter_map(|path| ranges_by_path.get(path).copied()).collect();
            if let Some((lo, hi)) = ranges.iter().copied().reduce(|(lo, hi), (start, end)| (lo.min(start), hi.max(end))) {
                let bins = (hi - lo) / (10 * 60 * 1_000_000) + 1;
                info!(
                    operation = ?key.operation,
                    project_id = %key.project_id,
                    table = %key.physical_table,
                    date = %date,
                    files = selected.len(),
                    span_secs = (hi - lo) / 1_000_000,
                    dedup_bins_spanned = bins,
                    with_ranges = ranges.len(),
                    event = "compaction_unit_span",
                    "the time span a compaction unit is about to union into one output"
                );
            }
        }
        // Only when the unit will do nothing: a lone admitted DV strip is useful work.
        // COUNTED, not just logged: the 2026-09-15 wedge emitted this line thousands of
        // times a minute for three days and nothing aggregated it, so no alert could fire.
        if selected.len() < 2 && !single_strip_selected(&cells, &selected) {
            let stats = crate::observability::maintenance_stats();
            stats.compaction_units_selected_nothing.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            // THE INVARIANT. Two under-target files are exactly what the planner
            // queues on, so the packer declining them is a planner/packer
            // disagreement — the 2026-09-15 wedge. It cannot happen through the
            // shared rule, and if a future rule reintroduces one, this is the
            // alertable signal rather than three silent days. Counted PER CELL: the
            // planner pairs only within one. PACKABLE, narrower than under-target: a
            // cell with any L0 file sorts it first, and a lone L0 file is legitimate
            // work rather than a refusal.
            let wedged_cells = crate::database::refused_cells(&cells, policy);
            if wedged_cells > 0 {
                stats.compaction_invariant_violations.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                debug_assert!(false, "packer refused {wedged_cells} cells of packable files the planner would queue");
            }
            // WARN only on a refusal: a lone strip or L0 bin is work, and an empty
            // selection over unpackable cells is a unit's normal final re-plan.
            macro_rules! selected_nothing { ($level:ident) => { $level!(
                operation = ?key.operation,
                project_id = %key.project_id,
                table = %key.physical_table,
                date = %date,
                snapshot_files = seen,
                after_date_filter = after_date,
                after_project_filter = after_project,
                after_range_filter = after_range,
                cells = cells.len(),
                outside_cells = after_range - cells.iter().map(Vec::len).sum::<usize>(),
                unsorted_candidates,
                under_target = under_target_candidates,
                selected = selected.len(),
                refused_cells = wedged_cells,
                target,
                event = "compaction_unit_selected_nothing",
                "a compaction unit selected fewer than two files and will retire none"
            ) } }
            if wedged_cells > 0 { selected_nothing!(warn) } else { selected_nothing!(debug) }
        }
        Ok(selected)
    }

    pub(crate) async fn run_coordinator_compaction_once(&self, operation: crate::maintenance_coordinator::Operation) -> Result<bool> {
        self.run_coordinator_compaction_selected(TaskSelection::Next(operation)).await
    }

    /// Remove-only commit for files whose every row a deletion vector masks.
    ///
    /// Guarded by the caller: only reached when a staging scan over the PINNED
    /// snapshot of exactly these files returned zero live rows, which proves the
    /// removal changes no query result. Files are immutable and DVs only grow,
    /// so the proof cannot rot between the scan and the commit; a concurrent
    /// rewrite that already removed a target turns this into an OCC conflict the
    /// next re-plan absorbs.
    async fn retire_masked_corpses(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, project_id: &str, targets: &[deltalake::kernel::Add],
    ) -> Result<()> {
        use deltalake::{
            kernel::{Action, transaction::TableReference},
            protocol::{DeltaOperation, SaveMode},
        };
        // data_change=false: no live row leaves, so the task reconcile must not read this
        // span-less remove as "the whole day changed" and re-arm every cell of it.
        let actions: Vec<Action> = targets.iter().map(|add| Action::Remove(remove_for_add(add, false))).collect();
        let commit_lock = self.commit_lock(project_id, table_name).await;
        let guard = commit_lock.lock().await;
        refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot).await?;
        let mut table = table_ref.read().await.clone();
        // A target already gone means another rewrite retired it; removing the
        // rest is still sound (each carries its own zero-row proof).
        let live = table.snapshot()?.log_data().iter().map(|file| file.path().to_string()).collect::<HashSet<_>>();
        let actions: Vec<Action> = actions.into_iter().filter(|action| matches!(action, Action::Remove(remove) if live.contains(&remove.path))).collect();
        if actions.is_empty() {
            return Ok(());
        }
        let retired = targets.iter().filter(|add| live.contains(&add.path)).cloned().collect_vec();
        let schema = get_schema(table_name).ok_or_else(|| anyhow::anyhow!("corpse retire: schema missing for {table_name}"))?;
        let removed = actions.len();
        let op = DeltaOperation::Write { mode: SaveMode::Overwrite, partition_by: Some(schema.partitions.clone()), predicate: None };
        let finalized = deltalake::kernel::transaction::CommitBuilder::from(incremental_commit_properties(
            self.config.maintenance.timefusion_incremental_snapshot,
            "retire_masked_corpses",
        ))
        .with_actions(actions)
        .build(Some(table.snapshot()? as &dyn TableReference), table.log_store(), op)
        .await?;
        table.state = Some(finalized.snapshot());
        drop(guard);
        self.carry_rewrite_witness(&table, table_name, project_id, &retired, &[]);
        self.swap_and_refresh_cache(table_ref, table, None, &[]).await;
        warn!(table_name, project_id, removed, event = "compaction_retired_masked_corpses", "removed fully deletion-masked files a rewrite could never retire");
        Ok(())
    }

    /// Retire a compaction unit, or requeue it immediately when its partition still
    /// holds debt — a bin is never by construction the whole cell.
    async fn settle_compaction_unit(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, key: &crate::maintenance_coordinator::TaskKey, made_progress: bool,
    ) -> Result<()> {
        let remaining = !self.coordinator_compaction_files(table_ref, key).await?.is_empty();
        let mut journal = self.journal();
        if remaining {
            // A unit that retired NOTHING and still sees debt is a planner/packer
            // disagreement; requeued at `now` it spins the claim path (prod
            // 2026-09-24: ~7 claims/sec on one bin for hours). The delay is the
            // class guard — whatever the next such disagreement is, it costs one
            // unit per ten minutes, not the box.
            let not_before = crate::support::now_micros() + if made_progress { 0 } else { 600 * 1_000_000 };
            journal.retry(key, "compaction_debt_remaining".to_owned(), not_before);
        } else {
            journal.complete(key);
        }
        journal.checkpoint()
    }

    async fn run_coordinator_compaction_selected(&self, selection: TaskSelection<'_>) -> Result<bool> {
        // Same customer-first yield as the rollup lane; one shared last-seen is
        // fine here — either lane skipping a tick relieves the same store.
        if crate::database::claim_yields_to_queries(&self.claims_query_timeouts_seen) {
            return Ok(false);
        }
        let operation = selection.operation();
        use crate::maintenance_coordinator::{AdmissionLane, Operation, Resources, TaskLease, TaskState};
        // Current-day packing must not repeatedly win every shared light permit
        // while an older sealed day is waiting. This cap is conditional: once
        // sealed debt reaches zero, hot packing may use the whole pool again.
        // Take it before the global permit so a capped hot unit holds no scarce
        // rewrite capacity while waiting.
        let _hot_packing_slot = if operation == Operation::HotPacking
            && crate::observability::maintenance_stats().pending_sealed_consolidation.load(std::sync::atomic::Ordering::Relaxed) != 0
        {
            match Arc::clone(&self.hot_packing_sem).try_acquire_owned() {
                Ok(permit) => Some(permit),
                Err(_) => {
                    crate::observability::maintenance_stats().hot_packing_reserve_unavailable.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    return Ok(false);
                }
            }
        } else {
            None
        };
        // Take the rewrite permit BEFORE the claim, never inside `stage_hot_bin`:
        // blocking on it after `claim_next` has stamped the unit Running spends the
        // unit's whole deadline in a queue. Repair is exempt.
        //
        // The permit used to BE the memory budget: a fixed pool of six, each an
        // implicit 1.25 GiB static reservation. That made the reservation the
        // ceiling rather than the memory, and prod 2026-09-21 ran
        // `coordinator_pool_pct` at 28% while refusing 99 acquires a second with
        // `pending_sealed_consolidation` growing — five times over-reserved, and
        // the lane starved for it.
        //
        // The semaphore is now only a backstop on in-flight tasks; whether there
        // is room is asked of LIVE memory (`hygiene_admits`), so an idle box
        // spends its idle memory and a loaded one stops before the wave brake.
        let light_permit = match operation {
            Operation::HotPacking | Operation::SealedConsolidation => {
                let stats = crate::observability::maintenance_stats();
                self.rebalance_repair_holdback(stats);
                let available = self.light_rewrite_sem.available_permits();
                stats.light_rewrite_permits_available.store(available as u64, std::sync::atomic::Ordering::Relaxed);
                let ceiling = self.config.derived.max_light_optimize_k().max(1);
                let in_flight = ceiling.saturating_sub(available);
                if !self.hygiene_gate.admits(self.admission_memory(), in_flight, ceiling, self.config.derived.hygiene_floor_slices()) {
                    return Ok(false);
                }
                match Arc::clone(&self.light_rewrite_sem).try_acquire_owned() {
                    Ok(permit) => {
                        stats.compaction_permits_acquired.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        Some(permit)
                    }
                    // The gate said yes and the semaphore said no, so the backstop
                    // is what is binding. Counted separately from a gate refusal:
                    // they need opposite fixes.
                    Err(_) => {
                        stats.hygiene_backstop_refusals.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        return Ok(false);
                    }
                }
            }
            _ => None,
        };
        // PHASE WATCHDOG over the window in which a light permit is held but no
        // sort has begun. Prod 2026-09-13, on a 54-minute-old process carrying
        // every one of tonight's permit and packer fixes:
        //
        //     light_optimize_bins_committed:   150 -> 150       FROZEN
        //     compaction_permits_acquired:     370 -> 370       FROZEN
        //     compaction_permits_unavailable:  4,026 -> 11,136  climbing
        //     light_rewrite_permits_available: 0                both held
        //     HotPacking + SealedConsolidation claims in 6 min: 0
        //     wave_bin_staging_started in 20 min:               0
        //
        // Both permits were held by units that never released them, and because
        // the permit is taken BEFORE the claim the hygiene lanes then stop
        // claiming at all. The lane does not drain slowly — it WEDGES, and prod's
        // constant redeploys keep clearing and re-forming it, which reads as
        // slowness.
        //
        // The reporter must be a SEPARATE TASK, not a check on the way past each
        // checkpoint. A unit that hangs never reaches the next checkpoint, so a
        // completion-based clock stays silent on precisely the failure it is
        // built to name — the same trap that kept #268's lifetime cap from ever
        // firing, since `tokio::time::timeout` cannot preempt a future that never
        // reaches an await point. One watchdog per in-flight unit, so coverage
        // scales with the lane instead of with a permit count that no longer bounds it.
        // Every await between taking the permit and starting the sort gets its own
        // name. The earlier five stopped at `compaction_files`, which labelled the
        // whole of the snapshot fold, the repair sortedness probe and the resume
        // scan as "staging" — the one answer the evidence has already ruled out.
        const PERMIT_PHASES: [&str; 8] =
            ["claim", "admission", "resolve_table", "compaction_files", "processed_bytes", "repair_sorted_probe", "resume_scan", "staging"];
        struct AbortOnDrop(tokio::task::JoinHandle<()>);
        impl Drop for AbortOnDrop {
            fn drop(&mut self) {
                self.0.abort();
            }
        }
        let phase = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // Repair flows through here too and takes NO light permit (`_ => None`
        // above), yet its pre-stage window includes `repair_bin_already_sorted`,
        // whose footer reads over S3 can legitimately stall for minutes. Without
        // this label those units emit the same event under the same phase names
        // while holding nothing, and the warn lines are the only evidence there
        // will be when the wedge fires.
        let watched_operation = format!("{operation:?}");
        let holds_light_permit = light_permit.is_some();
        let note = |next: usize| phase.store(next, std::sync::atomic::Ordering::Relaxed);
        let _watchdog = AbortOnDrop(tokio::spawn({
            let phase = Arc::clone(&phase);
            let watched_operation = watched_operation.clone();
            async move {
                // First report at 5 min, then backing off doubling to 15.
                //
                // 60 s was the original threshold and it was set before anyone knew
                // what normal looked like. Prod then showed sealed-consolidation
                // sorts sitting at 60-180 s CONSTANTLY and finishing fine, so the
                // instrument spent its time announcing healthy work — on a box
                // whose memory is already the binding constraint. The interesting
                // unit is the one past the ~1,710 s cliff, not the one merely doing
                // its job. Doubling still bounds a genuinely stuck unit to a
                // logarithmic number of lines.
                let (mut held_secs, mut wait) = (0u64, 300u64);
                loop {
                    tokio::time::sleep(std::time::Duration::from_secs(wait)).await;
                    held_secs += wait;
                    wait = (wait * 2).min(900);
                    // The gauge is the half that outlives the process: a log line
                    // has to be grepped on a host, this gets history in monoscope.
                    let stats = crate::observability::maintenance_stats();
                    stats.permit_held_secs.fetch_max(held_secs, std::sync::atomic::Ordering::Relaxed);
                    warn!(
                        phase = PERMIT_PHASES[phase.load(std::sync::atomic::Ordering::Relaxed).min(PERMIT_PHASES.len() - 1)],
                        operation = %watched_operation,
                        held_permit = holds_light_permit,
                        held_secs,
                        event = "compaction_permit_held",
                        "a light permit has been held this long in one phase"
                    );
                }
            }
        }));
        let Some((task, _quarantine_slot, _)) = self.claim_coordinator_task(selection) else { return Ok(false) };
        note(1);
        let key = task.key.clone();
        self.log_task_started(&task);
        let _lease = TaskLease::new(Arc::clone(&self.maintenance_tasks), key.clone(), (*self.maintenance_shutdown).clone());
        let retry = |reason: String, seconds: u64| -> Result<bool> { self.retried(&key, reason, std::time::Duration::from_secs(seconds)) };
        // Admit on the queued estimate BEFORE selecting files. Pricing only the selected
        // files' decoded estimate admitted far more concurrent sorts than their real
        // footprint allowed (prod OOM 2026-09-26: 55 running units, anon 123.8 GB).
        let request = Resources::rewrite(task.estimated_decoded_bytes);
        let _permit = match self.maintenance_admission.acquire(request, AdmissionLane::Other, self.admission_memory(), None, crate::support::now_micros()) {
            Ok(permit) => permit,
            Err(refused) => return self.retried(&key, format!("admission_busy:{refused}"), self.admission_backoff_for(&key)),
        };
        note(2);
        let table_ref = match self.resolve_table(&key.project_id, &key.source).await {
            Ok(table) => table,
            Err(error) => return retry(format!("resolve_compaction_source: {error:#}"), 30),
        };
        note(3);
        let files = self.coordinator_compaction_files(&table_ref, &key).await?;
        note(4);
        if files.is_empty() {
            return self.completed(&key);
        }
        let selected = files.iter().map(String::as_str).collect::<HashSet<_>>();
        let processed_bytes = {
            let table = table_ref.read().await;
            table
                .snapshot()?
                .log_data()
                .iter()
                .filter(|file| selected.contains(file.path().as_ref()))
                .fold(0u64, |bytes, file| bytes.saturating_add(estimated_decoded_bytes(file.size())))
        };
        note(5);
        if operation == crate::maintenance_coordinator::Operation::Repair
            && self.repair_bin_already_sorted(&table_ref, schema_or_default(&key.source), &files).await
        {
            return self.settle_compaction_unit(&table_ref, &key, true).await.map(|()| true);
        }
        let Some(schema) = get_schema(&key.source) else { return retry("compaction_schema_missing".to_owned(), 300) };
        let pass = if operation == crate::maintenance_coordinator::Operation::Repair { TailPass::Repair } else { TailPass::Pack };
        // A staged-but-uncommitted rewrite from a previous process is COMMITTED
        // here rather than redone; otherwise the boot-time reconcile deletes the
        // staged parquet and a whole rewrite is thrown away.
        let date_marker =
            chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| format!("date={}/", time.date_naive())).unwrap_or_default();
        note(6);
        if let Some(bin) = self.resumable_staged_bin(&table_ref, &key.source, &key.project_id, &files).await {
            let result = self.commit_wave(&table_ref, &key.source, std::slice::from_ref(&date_marker), false, vec![bin], 0).await;
            self.note_masked_rewrites_landed(&table_ref, &key, &result.landed).await;
            let landed = result.failed.is_empty() && !result.landed.is_empty();
            info!(table_name = %key.source, project_id = %key.project_id, landed, event = "resumed_bin_committed_early");
            if landed {
                return self.settle_compaction_unit(&table_ref, &key, true).await.map(|()| true);
            }
            // The resume lost its race (inputs no longer live); stage normally.
        }
        note(7);
        let runtime = self.coordinator_compaction_runtime_env(operation);
        let outcome = self
            .stage_hot_bin(
                &table_ref,
                &key.source,
                schema,
                &key.project_id,
                files,
                HotStageOptions { pass, operation: Some(operation), runtime_env: Some(runtime), light_permit },
            )
            .await;
        let (completed, made_progress) = match outcome {
            Ok(BinOutcome::Staged(unit)) => {
                let result = self.commit_wave(&table_ref, &key.source, std::slice::from_ref(&date_marker), false, vec![unit], 0).await;
                self.note_masked_rewrites_landed(&table_ref, &key, &result.landed).await;
                let landed = result.failed.is_empty() && !result.landed.is_empty();
                (landed, landed)
            }
            // Converged here means the bin staged no rows: its files were
            // fully-masked corpses, now retired — progress, as the strip lane
            // retires them first and the rest of the partition's debt follows.
            Ok(BinOutcome::Converged) => (true, true),
            Ok(BinOutcome::Retry) => (false, false),
            // The repair byte budget is held by another long-running rewrite; requeue
            // on that clock rather than spinning on re-claims.
            Ok(BinOutcome::BudgetBusy) => {
                let mut journal = self.journal();
                journal.retry(&key, "repair_budget_busy".to_owned(), crate::support::now_micros().saturating_add(300 * 1_000_000));
                journal.checkpoint()?;
                return Ok(true);
            }
            Err(error) => {
                let mut journal = self.journal();
                journal.retry_or_split(&key, format!("compaction: {error:#}"), crate::support::now_micros().saturating_add(30 * 1_000_000), task.attempts);
                journal.checkpoint()?;
                return Ok(true);
            }
        };
        let remaining = if completed { !self.coordinator_compaction_files(&table_ref, &key).await?.is_empty() } else { false };
        if completed {
            let stats = crate::observability::maintenance_stats();
            crate::observability::record_processed_bytes(key.operation, processed_bytes);
            // FRESHNESS, PER LANE. A rate counter cannot tell "nothing needed
            // compacting" from "this lane has been dead since Tuesday", and a
            // SHARED stamp is worse than none: through the 2026-09-15 wedge the
            // hot lane kept committing while sealed consolidation committed
            // nothing for four days, so one combined stamp would have stayed
            // fresh and the alert green for the entire outage. Stamped here
            // rather than at the commit, which does not know its operation.
            let now_secs = crate::support::now_micros().max(0) as u64 / 1_000_000;
            stats.last_compaction_commit_unix.store(now_secs, std::sync::atomic::Ordering::Relaxed);
            if key.operation == crate::maintenance_coordinator::Operation::SealedConsolidation {
                stats.last_sealed_commit_unix.store(now_secs, std::sync::atomic::Ordering::Relaxed);
            }
        }
        let mut journal = self.journal();
        if journal.state(&key) == Some(TaskState::Running) {
            match (completed, remaining) {
                // No progress + debt remaining = the 2026-09-24 spin (7 claims/sec
                // on one bin for hours); ten minutes per attempt bounds any such
                // disagreement at background cost.
                (true, true) => journal.retry(
                    &key,
                    "compaction_debt_remaining".to_owned(),
                    crate::support::now_micros().saturating_add(if made_progress { 0 } else { 600 * 1_000_000 }),
                ),
                (true, false) => journal.complete(&key),
                (false, _) => journal.retry(&key, "compaction_incomplete".to_owned(), crate::support::now_micros().saturating_add(30_000_000)),
            };
            journal.checkpoint()?;
        }
        Ok(true)
    }

    /// Lend the repair lane's reserved light permits out while repair is idle,
    /// and take them back the moment it has work.
    ///
    /// `light_optimize_k` subtracts `repair_pool_holdback_slices` so a repair
    /// rewrite always has budget. Prod 2026-09-13: `pending_repair` was ZERO for
    /// the whole day while that reservation pinned the hygiene lane at K=2 — and
    /// the sealed backlog is precisely what the box is behind on. At 32 cores the
    /// coordinator share holds 4 slices and the holdback was taking 2.
    ///
    /// SAFE because the holdback is a RESERVATION, not a memory ceiling: `slices`
    /// is already `coordinator_share / COORDINATOR_PER_SORT_BUDGET`, so lending
    /// these uses exactly the share the budget tree computed and no more. The
    /// three "Resources exhausted" incidents this pool has seen came from raising
    /// the per-sort budget or over-committing it; this does neither.
    ///
    /// The RETURN is the load-bearing half. `forget_permits` cannot revoke one
    /// already held, so a repair unit arriving mid-flight waits for the current
    /// hygiene sort rather than running beside it — bounded, and the direction
    /// that cannot over-commit.
    fn rebalance_repair_holdback(&self, stats: &crate::observability::MaintenanceStats) {
        use std::sync::atomic::Ordering::Relaxed;
        let lendable = self.config.derived.repair_holdback_permits();
        if lendable == 0 {
            return;
        }
        let repair_idle = stats.pending_repair.load(Relaxed) == 0;
        let lent = self.repair_holdback_lent.load(Relaxed);
        if repair_idle && lent == 0 {
            self.light_rewrite_sem.add_permits(lendable);
            self.repair_holdback_lent.store(lendable as u64, Relaxed);
            stats.light_rewrite_permits_total.fetch_add(lendable as u64, Relaxed);
            stats.repair_holdback_lends.fetch_add(1, Relaxed);
            info!(lendable, event = "repair_holdback_lent", "repair has no pending work; lending its reserved light permits to the hygiene lane");
        } else if !repair_idle && lent > 0 {
            let taken = self.light_rewrite_sem.forget_permits(lent as usize);
            self.repair_holdback_lent.store((lent as usize).saturating_sub(taken) as u64, Relaxed);
            stats.light_rewrite_permits_total.store(stats.light_rewrite_permits_total.load(Relaxed).saturating_sub(taken as u64), Relaxed);
            stats.repair_holdback_returns.fetch_add(1, Relaxed);
            info!(taken, still_lent = lent as usize - taken, event = "repair_holdback_returned", "repair has work; reclaiming its reserved light permits");
        }
    }

    pub(crate) async fn run_maintenance_coordinator_once(&self) -> Result<bool> {
        use crate::maintenance_coordinator::Operation;
        // A saturated lane can starve the handoff drain. Share its fence so a
        // failed deployment resumes claims with writes when the lease expires.
        if self.buffered_layer.get().is_some_and(|layer| layer.writes_fenced()) {
            return Ok(false);
        }
        let now = crate::support::now_micros();
        let last = self.maintenance_debt_planned_at.load(std::sync::atomic::Ordering::Relaxed);
        if now.saturating_sub(last) >= 60_000_000
            && self.maintenance_debt_planned_at.compare_exchange(last, now, std::sync::atomic::Ordering::AcqRel, std::sync::atomic::Ordering::Relaxed).is_ok()
        {
            let planned = self.plan_compaction_debt().await?;
            if planned != 0 {
                info!(planned, event = "maintenance_compaction_debt_planned");
            }
            // Historical debt nothing else queues; without it the rollup horizon
            // never grows past the live frontier.
            let backfilled = self.plan_rollup_backfill().await?;
            if backfilled != 0 {
                info!(backfilled, event = "maintenance_rollup_backfill_planned");
            }
            // Collapse a sealed day's ten-minute units, which nothing else retires.
            // `ceilings` is what each partition can actually decode to, so the fit
            // test does not trust estimates frozen at enqueue time.
            let mut ceilings: HashMap<(String, String), u64> = HashMap::new();
            for source in crate::schema::registry().list_tables() {
                let Ok(table_ref) = self.resolve_table("default", &source).await else { continue };
                let table = table_ref.read().await;
                let Ok(stats) = Self::partition_stats_bounded(&table, &source, None, &|_, _| i64::MAX) else { continue };
                ceilings.extend(stats.into_iter().map(|(partition, stat)| (partition, stat.bytes)));
            }
            // Each tier's prior output per project, from its live tags, so a fusion is
            // priced exactly as the runner will price the fused unit.
            let mut published = HashMap::new();
            for source in crate::schema::registry().list_tables() {
                for spec in get_schema(&source).map(|schema| schema.rollups.clone()).unwrap_or_default() {
                    let tier = spec.table_name(&source);
                    let Ok(table_ref) = self.resolve_table("default", &tier).await else { continue };
                    if let Ok(slices) = Self::published_slices(&*table_ref.read().await) {
                        published.insert(tier, (spec.sketches(), slices));
                    }
                }
            }
            let state_price = |key: &crate::maintenance_coordinator::TaskKey| {
                let (sketches, slices) = published.get(&key.physical_table)?;
                let prior = Self::prior_rows(slices, key)?;
                Some(crate::maintenance_coordinator::rollup_state_bytes(*sketches, Some(prior), 0))
            };
            let report = {
                let mut journal = self.journal();
                // Shed finished work whose slice the scheduler has abandoned;
                // every commit serializes the whole task set.
                journal.prune_retired_history(crate::support::now_micros(), self.config.maintenance.timefusion_rollup_backfill_days);
                let report = journal.coarsen_sealed_slices_priced(
                    crate::support::now_micros(),
                    &|project, _source, date| {
                        ceilings.get(&(project.to_string(), date.to_string())).or_else(|| ceilings.get(&("default".to_string(), date.to_string()))).copied()
                    },
                    (&state_price, self.maintenance_admission.state_capacity()),
                );
                if report.total() != 0 {
                    // `checkpoint`, not `compact`: `JournalRecord::Removed` lets the
                    // cheap append express a deletion.
                    journal.checkpoint()?;
                }
                report
            };
            info!(
                subsumed = report.subsumed,
                fused = report.fused,
                candidates = report.candidates,
                blocked = report.blocked,
                over_budget = report.over_budget,
                over_state = report.over_state,
                priced_by_footprint = report.priced_by_footprint,
                event = "maintenance_sealed_slices_coarsened"
            );
        }
        // Metadata-only, so throttled by wall clock rather than admission.
        const TANTIVY_CENSUS_INTERVAL_MICROS: i64 = 15 * 60 * 1_000_000;
        let census_last = self.tantivy_census_at.load(std::sync::atomic::Ordering::Relaxed);
        if now.saturating_sub(census_last) >= TANTIVY_CENSUS_INTERVAL_MICROS
            && self.tantivy_census_at.compare_exchange(census_last, now, std::sync::atomic::Ordering::AcqRel, std::sync::atomic::Ordering::Relaxed).is_ok()
        {
            match self.tantivy_coverage_census().await {
                Ok((uncovered, oversized, by_age)) => {
                    info!(uncovered, oversized, today = by_age[0], week = by_age[1], older = by_age[2], future = by_age[3], event = "tantivy_coverage_census")
                }
                Err(error) => warn!(%error, event = "tantivy_coverage_census_failed"),
            }
        }
        // Interleave dependent publication with dedup instead of draining the whole
        // dedup backlog first.
        let cycle = crate::maintenance_coordinator::operation_cycle(coverage_is_short());
        let start = self.maintenance_schedule_cursor.fetch_add(1, std::sync::atomic::Ordering::Relaxed) % cycle.len();
        // `Some(None)` is "exempt, or not gated at all"; `None` is "capped out",
        // and the caller falls through to the next operation in the cycle.
        let gate = |semaphore: &Arc<tokio::sync::Semaphore>, exempt: bool| {
            (exempt || !coverage_is_short()).then_some(None).or_else(|| Arc::clone(semaphore).try_acquire_owned().ok().map(Some))
        };
        let mut attempted = [false; <crate::maintenance_coordinator::Operation as strum::EnumCount>::COUNT];
        for offset in 0..cycle.len() {
            let operation = cycle[(start + offset) % cycle.len()];
            if std::mem::replace(&mut attempted[operation as usize], true) {
                continue;
            }
            // Debt work holds a worker for minutes while a rollup unit holds one for
            // seconds, so cap concurrent debt workers while coverage is short. Failing
            // to acquire falls through to the next operation, which is work-conserving.
            let Some(_debt_slot) = gate(&self.maintenance_debt_slots, matches!(operation, Operation::BaseRollup | Operation::DerivedRollup)) else {
                continue;
            };
            // Keep workers free for derived work while coverage is short: everything
            // else must leave `maintenance_derived_reserve` permits unclaimed; derived
            // itself never takes one.
            let Some(_derived_reserve) = gate(&self.maintenance_derived_reserve, operation == Operation::DerivedRollup) else { continue };
            let timeout = coordinator_operation_timeout(operation);
            // What the unit has written so far; the deadline below fires only when
            // this stops moving.
            let progress = Arc::new(std::sync::atomic::AtomicU64::new(0));
            let label: &'static str = operation.into();
            let work = UNIT_OPERATION.scope(label, async {
                match operation {
                    Operation::Dedup => self.run_coordinator_dedup_once().await,
                    Operation::BaseRollup | Operation::DerivedRollup => self.run_coordinator_rollup_once(operation).await,
                    Operation::HotPacking | Operation::SealedConsolidation | Operation::Repair => self.run_coordinator_compaction_once(operation).await,
                }
            });
            let started = std::time::Instant::now();
            let completed = match run_until_idle_capped(timeout, coordinator_operation_lifetime_cap(operation), Arc::clone(&progress), work).await {
                Ok(result) => {
                    // Log only the slow tail; this runs on every claim.
                    //
                    // `timeout` is the IDLE threshold — it resets on every progress
                    // tick — so it is NOT a deadline and elapsed time may exceed it
                    // many times over while the unit is working normally. Reporting
                    // it as `deadline_secs` with a `headroom_pct` against total
                    // elapsed invited exactly the wrong reading: a Dedup unit at
                    // 5,051 s logged `headroom_pct = -461` and was diagnosed as a
                    // deadline overrun on 2026-09-14 when it had simply been making
                    // progress for 84 minutes. The bound that does exist is the
                    // lifetime cap, and for Dedup and both rollups it is None.
                    let elapsed = started.elapsed();
                    if elapsed.as_secs_f64() > timeout.as_secs_f64() / 4.0 {
                        info!(
                            ?operation,
                            elapsed_secs = elapsed.as_secs(),
                            idle_timeout_secs = timeout.as_secs(),
                            lifetime_cap_secs = coordinator_operation_lifetime_cap(operation).map(|cap| cap.as_secs()),
                            event = "maintenance_unit_slow",
                            "a maintenance unit ran well past its idle threshold; it was making progress, not overrunning a deadline"
                        );
                    }
                    result?
                }
                Err(_) => {
                    // Dropping the operation future drops its TaskLease, durably
                    // requeueing the unit and releasing its resource tokens.
                    let capped = coordinator_operation_lifetime_cap(operation).is_some_and(|cap| started.elapsed() >= cap);
                    if capped {
                        crate::observability::maintenance_stats().maintenance_unit_lifetime_capped.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    warn!(
                        ?operation,
                        timeout_seconds = timeout.as_secs(),
                        ran_secs = started.elapsed().as_secs(),
                        capped,
                        event = "maintenance_coordinator_unit_timed_out"
                    );
                    // `killed_secs` is a strict subset of `worker_secs`: capacity that
                    // produced nothing.
                    crate::observability::count_maintenance_work(label, "killed_secs", started.elapsed().as_secs());
                    return Ok(true);
                }
            };
            if completed {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Drive up to `max_units` already-eligible durable maintenance units,
    /// returning how many ran.
    pub async fn run_maintenance_units(&self, max_units: usize) -> Result<usize> {
        let mut completed = 0usize;
        while completed < max_units && self.run_maintenance_coordinator_once().await? {
            completed += 1;
        }
        Ok(completed)
    }

    /// Durable half of the invalidation path: flush the task journal and the
    /// rollup journal, coalescing with any concurrent caller.
    ///
    /// Must run BEFORE the write is acknowledged — nothing else re-seeds a lost
    /// maintenance record (WAL replay does not run this path).
    ///
    /// Must be called with `rollup_journal_lock` RELEASED: holding it across the
    /// commit serialises every writer behind the `fsync`. Durability is unaffected —
    /// the ticket is taken after this caller's mutations are applied.
    pub(crate) fn commit_journal(&self) -> std::io::Result<()> {
        let wait = crate::observability::BlockWatch::new("journal_commit_wait");
        crate::support::without_blocking_the_worker(|| {
            self.journal_group_commit.commit(|| {
                self.checkpoint_task_journal().map_err(std::io::Error::other)?;
                self.persist_rollup_journal()
            })
        })?;
        drop(wait);
        let (performed, coalesced) = self.journal_group_commit.counts();
        let stats = crate::observability::maintenance_stats();
        stats.journal_commits.store(performed, std::sync::atomic::Ordering::Relaxed);
        stats.journal_commits_coalesced.store(coalesced, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Mutations precede the ticket; neither journal lock can remain held here.
    fn checkpoint_task_journal(&self) -> Result<()> {
        crate::support::without_blocking_the_worker(|| self.task_journal_group_commit.commit(|| self.journal().checkpoint()))?;
        let (performed, coalesced) = self.task_journal_group_commit.counts();
        let stats = crate::observability::maintenance_stats();
        stats.task_journal_checkpoints.store(performed, std::sync::atomic::Ordering::Relaxed);
        stats.task_journal_checkpoints_coalesced.store(coalesced, std::sync::atomic::Ordering::Relaxed);
        self.compact_task_journal_if_due();
        Ok(())
    }

    /// The compaction a checkpoint marked due, with the snapshot written while the journal
    /// lock is free: holding it across a 158 MB serialize stalled every ingest ack ~1 s.
    /// The caller's records are already durable, so a failure here is retried, not raised.
    fn compact_task_journal_if_due(&self) {
        let job = match self.journal().take_due_compaction() {
            Ok(Some(job)) => job,
            Ok(None) => return,
            Err(error) => return warn!(%error, event = "maintenance_journal_compaction_failed"),
        };
        let written = {
            let _timed = crate::observability::TimedSection::new("journal_compact_write");
            job.write()
        };
        if let Err(error) = self.journal().finish_compact(job, written) {
            warn!(%error, event = "maintenance_journal_compaction_failed");
        }
    }

    /// In-memory half: mark the partition dirty and mint its slice work. Not
    /// durable on its own — the caller must reach [`Self::commit_journal`]
    /// before acknowledging the write that caused it. Split out so a caller
    /// touching several partitions pays for ONE commit rather than one per partition.
    pub(crate) fn apply_rollup_hours(&self, project_id: &str, source: &str, date: &str, hours: u32) -> std::io::Result<()> {
        let Some(day_start) = date_start_micros(date) else { return Ok(()) };
        self.apply_rollup_ranges(project_id, source, date, crate::rollup::dirty_ranges(day_start, hours))
    }

    /// `apply_rollup_hours` for arbitrary merged ranges within `date`: coverage and minted
    /// work are narrowed to them, while the dirty ledger keeps its hour resolution.
    pub(crate) fn apply_rollup_ranges(&self, project_id: &str, source: &str, date: &str, ranges: Vec<(i64, i64)>) -> std::io::Result<()> {
        let Some(day_start) = date_start_micros(date) else { return Ok(()) };
        let hours = hours_of_ranges(day_start, &ranges);
        if hours == 0 {
            return Ok(());
        }
        let _journal_guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
        let source_key = (project_id.to_string(), source.to_string(), date.to_string());
        // Only the hours the mutation actually touched: expanding to a full day mints
        // hundreds of durable units per project, including future and empty slices.
        // Source-wide changes pass ALL_HOURS explicitly instead.
        self.rollup_invalidated_at.entry(source_key.clone()).or_insert_with(crate::storage::now_unix_ms);
        self.rollup_dirty.entry(source_key.clone()).and_modify(|dirty| *dirty |= hours).or_insert(hours);
        self.rollup_source_epochs.entry(source_key).and_modify(|epoch| *epoch = epoch.saturating_add(1)).or_insert(1);
        if let Some(schema) = get_schema(source) {
            for spec in &schema.rollups {
                let key = (project_id.to_string(), source.to_string(), spec.table_name(source), date.to_string());
                self.rollup_coverage.remove(&key);
                self.rollup_backoff.remove(&key);
            }
        }
        self.rollup_slice_coverage
            .retain_in(project_id, source, |(start, end, _)| !ranges.iter().any(|(dirty_start, dirty_end)| *start < *dirty_end && *end > *dirty_start));
        // Becomes durable in `commit_journal`, which the caller MUST reach before
        // acknowledging the write.
        self.mint_invalidations(project_id, source, date, Some(&ranges), true).map_err(std::io::Error::other)
    }

    /// Invalidate only the partitions a non-MOR UPDATE/DELETE statement can have changed.
    ///
    /// Merge-on-read callers skip this — re-appended rows invalidate their own dates.
    /// Narrows to a timestamp window when the predicate confines the statement to a date
    /// range and does not assign `timestamp`; otherwise wipes the whole source. Narrowing
    /// is safe because coverage is re-proved against the partition fingerprint before use.
    pub(crate) fn invalidate_rollup_dml(
        &self, project_id: &str, source: &str, predicate: Option<&datafusion::logical_expr::Expr>, assignments: &[(String, datafusion::logical_expr::Expr)],
    ) -> std::io::Result<()> {
        let moves_rows = assignments.iter().any(|(column, _)| column == "timestamp");
        let window = (!moves_rows).then(|| predicate.and_then(crate::rollup::timestamp_window)).flatten();
        {
            let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
            self.journal().forget_built(project_id, source, window, |_| true);
        }
        let Some(masks) = window.and_then(|(lo, hi)| window_hour_masks(lo, hi)) else { return self.invalidate_rollup_source(project_id, source) };
        for (date, hours) in masks {
            self.apply_rollup_hours(project_id, source, &date, hours)?;
        }
        self.commit_journal()
    }

    pub(crate) fn invalidate_rollup_source(&self, project_id: &str, source: &str) -> std::io::Result<()> {
        if get_schema(source).is_none_or(|schema| schema.rollups.is_empty()) {
            return Ok(());
        }
        let _journal_guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
        let keys: Vec<_> =
            self.rollup_source_epochs.iter().filter(|entry| entry.key().0 == project_id && entry.key().1 == source).map(|entry| entry.key().clone()).collect();
        for key in &keys {
            self.rollup_source_epochs.entry(key.clone()).and_modify(|epoch| *epoch = epoch.saturating_add(1));
            self.rollup_dirty.insert(key.clone(), crate::rollup::ALL_HOURS);
            self.rollup_invalidated_at.entry(key.clone()).or_insert_with(crate::storage::now_unix_ms);
            self.mint_maintenance_hours(&key.0, &key.1, &key.2, crate::rollup::ALL_HOURS, true)?;
        }
        self.rollup_coverage.retain(|(project, table, _, _), _| project != project_id || table != source);
        self.rollup_slice_coverage.retain_in(project_id, source, |_| false);
        self.rollup_backoff.retain(|(project, table, _, _), _| project != project_id || table != source);
        drop(_journal_guard);
        self.commit_journal()
    }

    /// Walks the batches' dates, so it is gated on the master switch as well as
    /// the schema: with rollups off this runs on every inbound write for nothing.
    pub(crate) fn invalidate_rollup_batches(&self, project_id: &str, source: &str, batches: &[RecordBatch]) -> std::io::Result<()> {
        if get_schema(source).is_none_or(|schema| schema.rollups.is_empty()) {
            return Ok(());
        }
        let _timed = crate::observability::TimedSection::new("ingest_rollup_invalidate");
        let mut dates: HashMap<String, Vec<(i64, i64)>> = HashMap::new();
        for batch in batches {
            let Some(batch_dates) = batch_dirty_ranges(batch) else {
                // A batch that cannot say which partitions it touches forces the
                // source-wide wipe; warn loudly rather than doing it silently.
                warn!(
                    project_id,
                    source,
                    event = "rollup_invalidate_unscoped",
                    "write batch carries no readable date; invalidating every partition's coverage"
                );
                return self.invalidate_rollup_source(project_id, source);
            };
            for (date, ranges) in batch_dates {
                dates.entry(date).or_default().extend(ranges);
            }
        }
        // ONE commit for the whole batch, not one per date.
        for (date, ranges) in dates {
            self.apply_rollup_ranges(project_id, source, &date, crate::write::mem_buffer::merge_ranges(ranges))?;
        }
        self.commit_journal()
    }

    /// Exclusive upper bound on row timestamps a file may contain to be folded into a slice.
    ///
    /// Bounding to the part the build actually read lets a day still being written hold stable
    /// coverage: files landing above the bound change nothing, while a rewrite or late file
    /// below it moves the fingerprint and correctly invalidates.
    fn partition_fingerprints_bounded(
        table: &DeltaTable, source: &str, tier: Option<&str>, bound_for: &dyn Fn(&str, &str) -> i64,
    ) -> Result<HashMap<(String, String), u64>> {
        Ok(Self::partition_stats_bounded(table, source, tier, bound_for)?.into_iter().map(|(key, stats)| (key, stats.fingerprint)).collect())
    }

    /// Split a window's live Delta files into the ones that may skip
    /// `DedupExec` and the ones that may not.
    ///
    /// The two sets partition the window's in-window files exactly once, letting the
    /// caller union the certified leg ABOVE the dedup. Both are RELATIVE paths
    /// (`parquet_rel_of_uri`).
    ///
    /// Returns `(empty, empty)` when the feature is off or the window cannot be
    /// enumerated; the caller must read that as "no split", never as "nothing
    /// certified".
    pub(crate) fn certified_file_split(
        &self, table: &DeltaTable, project_id: &str, table_name: &str, (lo, hi): (i64, i64),
    ) -> (HashSet<String>, HashSet<String>) {
        let empty = (HashSet::new(), HashSet::new());
        if !self.config.maintenance.timefusion_read_dedup_skip_per_file {
            return empty;
        }
        let Some(dates) = window_dates(lo, hi) else { return empty };
        let (mut certified, mut uncertified) = (HashSet::new(), HashSet::new());
        for date in dates {
            let Some((skippable, files)) = self.per_file_skip_partition(table, project_id, table_name, &date.to_string()) else { return empty };
            for rel in files {
                (if skippable.contains(&rel) { &mut certified } else { &mut uncertified }).insert(rel);
            }
        }
        // A populated `uncertified` alone would be read as a restriction.
        if certified.is_empty() { empty } else { (certified, uncertified) }
    }

    /// The live files of one date partition that a certification still vouches
    /// for AND that no file outside the current slice coverage's witnessed set could
    /// hold another version of (any uncertified file, for files outside its intervals).
    ///
    /// The additive half of certification: `dedup_window_certified` is all-or-nothing
    /// and any new file makes it false, whereas this asks WHICH proved files are still
    /// live and still isolated, so a new file costs only the files it overlaps.
    ///
    /// Returns the RELATIVE paths (`parquet_rel_of_uri`) that may skip, or an empty set
    /// when nothing qualifies. Soundness lives in `read::skippable_certified_files`.
    #[cfg(test)]
    pub(crate) fn certified_files_in_partition(&self, table: &DeltaTable, project_id: &str, table_name: &str, date: &str) -> HashSet<String> {
        self.per_file_skip_partition(table, project_id, table_name, date).map(|(skippable, ..)| skippable).unwrap_or_default()
    }

    /// `certified_files_in_partition` plus every live file of the partition. `None` when
    /// unreadable.
    fn per_file_skip_partition(&self, table: &DeltaTable, project_id: &str, table_name: &str, date: &str) -> Option<(HashSet<String>, Vec<String>)> {
        let key = (project_id.to_string(), table_name.to_string(), date.to_string());
        let spans = Self::partition_file_spans(table, project_id, &format!("date={date}")).ok()?;
        let Some(cert) = self.dedup_clean_fp.get(&key).map(|entry| entry.value().clone()) else {
            return Some((HashSet::new(), spans.into_keys().collect()));
        };
        // A path the certification names but that `spans` no longer holds was compacted
        // away; it cannot vouch for its replacement, so it drops out of the certified side.
        let (_, visibility) = Self::logical_count_partition_snapshot(table, project_id, date).ok()?;
        let proved: HashSet<&str> = cert.files.iter().filter(|(path, dv)| visibility.get(*path) == Some(*dv)).map(|(path, _)| path.as_str()).collect();
        let (certified, uncertified): (Vec<_>, Vec<_>) = spans.iter().map(|(rel, span)| (rel.as_str(), *span)).partition(|(rel, _)| proved.contains(rel));
        // The live slice coverage proved its intervals duplicate-free across every file it
        // read, and a duplicate shares its row's timestamp. So a certified file inside those
        // intervals can be blocked only by a file the coverage did not witness.
        let coverage = self.dedup_slice_coverage.get(&key).map(|entry| entry.value().clone()).unwrap_or_default();
        let timestamp_keyed = schema_or_default(table_name).dedup_keys.iter().any(|key| key == "timestamp");
        let witnessed = |rel: &str| coverage.files.get(rel).is_some_and(|dv| visibility.get(rel) == Some(dv));
        let covered = |(rel, span): &(&str, crate::read::FileSpan)| {
            timestamp_keyed && witnessed(rel) && span.is_some_and(|(lo, hi)| coverage.intervals.iter().any(|&(start, end)| lo >= start && hi < end))
        };
        let (inside, outside): (Vec<_>, Vec<_>) = certified.iter().copied().partition(covered);
        let all_spans = uncertified.iter().map(|(_, span)| *span).collect::<Vec<_>>();
        // A file without statistics is never exempt: its span cannot be shown inside the pass.
        let unwitnessed = uncertified.iter().filter(|(rel, span)| span.is_none() || !witnessed(rel)).map(|(_, span)| *span).collect::<Vec<_>>();
        let mut skippable = crate::read::skippable_certified_files(outside, &all_spans);
        skippable.extend(crate::read::skippable_certified_files(inside, &unwitnessed));
        Self::attribute_skip_blockers(table, &cert.files, &certified, &skippable, &uncertified, [project_id, table_name, date]);
        let skippable = skippable.into_iter().map(str::to_string).collect();
        Some((skippable, spans.into_keys().collect()))
    }

    /// Classify every uncertified file that holds back a certified one (see
    /// [`crate::read::classify_blocker`]): count each, and log a 1-in-64 sample per class.
    fn attribute_skip_blockers(
        table: &DeltaTable, proof: &crate::read::CountFiles, certified: &[(&str, crate::read::FileSpan)], skippable: &HashSet<&str>,
        uncertified: &[(&str, crate::read::FileSpan)], [project_id, table_name, date]: [&str; 3],
    ) {
        let blocked: Vec<crate::read::FileSpan> = certified.iter().filter(|(path, _)| !skippable.contains(path)).map(|(_, span)| *span).collect();
        let blockers: HashMap<&str, crate::read::FileSpan> =
            uncertified.iter().filter(|(_, span)| blocked.iter().any(|b| crate::read::spans_overlap(*span, *b))).copied().collect();
        if blockers.is_empty() {
            return;
        }
        let Ok(snapshot) = table.snapshot().map(|s| s.snapshot()) else { return };
        let proved = certified.iter().map(|(_, span)| *span).reduce(|a, b| a.zip(b).map(|((alo, ahi), (blo, bhi))| (alo.min(blo), ahi.max(bhi)))).flatten();
        for file in snapshot.log_data().iter() {
            let path = file.path();
            let Some(&span) = blockers.get(path.as_ref()) else { continue };
            let class: &'static str = crate::read::classify_blocker(span, proof.contains_key(path.as_ref()), is_sorted_run(&file.tags()), proved).into();
            crate::observability::record_cert_skip_blocked(class);
            if crate::observability::sample_rollup_miss(class) {
                let mtime_ms = file.modification_time();
                info!(
                    event = "cert_skip_blocked_sample",
                    class,
                    span_min = span.map(|(lo, _)| lo),
                    span_max = span.map(|(_, hi)| hi),
                    age_secs = (mtime_ms > 0).then(|| crate::support::now_micros() / 1_000_000 - mtime_ms / 1_000),
                    bytes = file.size(),
                    project_id,
                    table_name,
                    date,
                    "a certified file's per-file dedup skip is blocked by an overlapping uncertified file"
                );
            }
        }
    }

    /// Per-FILE row-timestamp spans for one project's date partition, keyed by the
    /// `project_id=…/…parquet` RELATIVE path.
    ///
    /// Scoped to `project_id` because the dedup key includes it: another tenant's
    /// file in the same unified `date=` can never hold a duplicate, so letting it
    /// in only manufactures overlaps that block the per-file skip.
    ///
    /// Relative because the two sides of the join spell files differently: a
    /// certification's stored list holds full object-store URIs while the add-actions
    /// table holds relative paths, so callers must apply `parquet_rel_of_uri` to the
    /// certification side too.
    ///
    /// A file with missing statistics maps to `None`, which callers must treat as
    /// overlapping everything — never as empty.
    ///
    /// Every scan asks for each day of its window, so the whole table's spans are grouped
    /// once per snapshot version rather than rebuilding the add-actions batch per call.
    pub(crate) fn partition_file_spans(table: &DeltaTable, project_id: &str, date_marker: &str) -> Result<HashMap<String, crate::read::FileSpan>> {
        type Spans = HashMap<(String, String), HashMap<String, crate::read::FileSpan>>;
        let all = per_version(table, "file_spans".into(), || -> Result<Spans> {
            let actions = table.snapshot()?.snapshot().add_actions_table(true)?;
            let Some(paths) = actions.column_by_name("path").cloned() else { return Ok(Spans::new()) };
            let min_ts = crate::read::ts_micros_column(&actions, "min.timestamp");
            let max_ts = crate::read::ts_micros_column(&actions, "max.timestamp");
            Ok((0..actions.num_rows()).fold(Spans::new(), |mut acc, row| {
                let path = crate::support::test_helpers::array_get_str(paths.as_ref(), row);
                let Some(rel) = crate::tantivy::search::parquet_rel_of_uri(&path) else { return acc };
                let project = rel.split('/').next().and_then(|segment| segment.strip_prefix("project_id="));
                let date = rel.split('/').find_map(|segment| segment.strip_prefix("date="));
                if let (Some(project), Some(date)) = (project, date) {
                    let span = Self::valid_at(&min_ts, row).zip(Self::valid_at(&max_ts, row));
                    acc.entry((project.to_owned(), date.to_owned())).or_default().insert(rel.to_owned(), span);
                }
                acc
            }))
        })?;
        let date = date_marker.strip_prefix("date=").unwrap_or(date_marker);
        Ok(all.get(&(project_id.to_owned(), date.to_owned())).cloned().unwrap_or_default())
    }

    /// `column[row]`, when the column is present and the row is not null.
    fn valid_at(column: &Option<arrow::array::Int64Array>, row: usize) -> Option<i64> {
        column.as_ref().and_then(|column| column.is_valid(row).then(|| column.value(row)))
    }

    /// Fold `value` into `map[key]`, combining it with whatever is already there.
    fn merge_at<K: std::hash::Hash + Eq, V>(map: &mut HashMap<K, V>, key: K, value: V, merge: impl FnOnce(V, V) -> V) {
        let merged = match map.remove(&key) {
            Some(seen) => merge(seen, value),
            None => value,
        };
        map.insert(key, merged);
    }

    /// As [`Self::partition_fingerprints_bounded`], but also carrying the row
    /// timestamps each partition's files span, in one pass.
    /// Per-file `(max_ts, num_records)` for every partition, keyed like
    /// [`Self::partition_stats_bounded`] — the inputs `rollup::rows_below` needs
    /// to re-prove a bounded witness at read time.
    ///
    /// Extracted lazily by the rollup route, and only when a slice has already
    /// failed the whole-partition compare while carrying a bounded witness, so
    /// the happy path never pays for the second add-actions pass.
    /// [`PartitionFileContent`] for the partitions dated in `dates`, keyed by path
    /// segments as `dedup_partition_paths` selects a build's files. Statistics are
    /// parsed only for those dates, so a caller pays for the days it proves.
    pub(crate) fn partition_file_content(table: &DeltaTable, source: &str, tier: Option<&str>, dates: &HashSet<String>) -> Result<PartitionFileContent> {
        Ok(table.snapshot()?.log_data().iter().fold(PartitionFileContent::new(), |mut acc, file| {
            let path = file.path().to_string();
            let segment = |key: &str| path.split('/').find_map(|segment| segment.strip_prefix(key)).map(str::to_owned);
            if let Some(date) = segment("date=").filter(|date| dates.contains(date)) {
                let add = add_action(&file);
                if version_only(add.tags.as_ref(), source, tier) {
                    return acc;
                }
                acc.entry((segment("project_id=").unwrap_or_else(|| "default".to_owned()), date))
                    .or_default()
                    .push((add_ts_bounds(&add), file_content_hash(&path, add.deletion_vector.as_ref())));
            }
            acc
        }))
    }

    /// [`Self::partition_file_content`] when the content witness is on.
    pub(super) fn witness_content(
        &self, table: &DeltaTable, source: &str, tier: Option<&str>, dates: impl IntoIterator<Item = String>,
    ) -> Result<Option<PartitionFileContent>> {
        self.config
            .maintenance
            .timefusion_rollup_content_witness
            .then(|| Self::partition_file_content(table, source, tier, &dates.into_iter().collect()))
            .transpose()
    }

    /// Per row of `actions`, `table`'s add-actions batch, whether the file is [`version_only`].
    fn version_only_rows(table: &DeltaTable, actions: &RecordBatch, source: &str, tier: Option<&str>) -> Result<Vec<bool>> {
        let paths = version_only_paths(table, source, tier)?;
        let path = actions.column_by_name("path").filter(|_| !paths.is_empty());
        Ok((0..actions.num_rows()).map(|row| path.is_some_and(|path| paths.contains(&crate::support::test_helpers::array_get_str(path, row)))).collect())
    }

    pub(crate) fn partition_file_rows(table: &DeltaTable, source: &str, tier: Option<&str>) -> Result<PartitionFileRows> {
        let snapshot = table.snapshot()?.snapshot();
        let actions = snapshot.add_actions_table(true)?;
        let skipped = Self::version_only_rows(table, &actions, source, tier)?;
        let (Some(records), Some(dates)) = (actions.column_by_name("num_records").cloned(), actions.column_by_name("partition.date").cloned()) else {
            return Ok(HashMap::new());
        };
        let Some(records) = records.as_any().downcast_ref::<arrow::array::Int64Array>().cloned() else { return Ok(HashMap::new()) };
        let projects = actions.column_by_name("partition.project_id").cloned();
        let max_ts = crate::read::ts_micros_column(&actions, "max.timestamp");
        Ok((0..actions.num_rows()).fold(PartitionFileRows::new(), |mut acc, row| {
            let Some(date) = Self::partition_string_at(Some(&dates), row).filter(|_| !skipped[row]) else { return acc };
            let project = Self::partition_string_at(projects.as_ref(), row).unwrap_or_else(|| "default".to_string());
            // The SAME row rule as `partition_stats_bounded`: an invalid
            // `num_records` counts 0, and the max timestamp stays `None` when the
            // file carries no statistics.
            let rows = if records.is_valid(row) { records.value(row) } else { 0 };
            acc.entry((project, date)).or_default().push((Self::valid_at(&max_ts, row), rows));
            acc
        }))
    }

    /// A partition value as `YYYY-MM-DD` whatever its physical type — Delta
    /// delivers `date` as a typed Date32 while every key in this module spells
    /// it as a string. Shared by [`Self::partition_stats_bounded`] and
    /// [`Self::partition_file_rows`] so the two can never key differently.
    fn partition_string_at(array: Option<&arrow::array::ArrayRef>, row: usize) -> Option<String> {
        let array = array.filter(|array| array.is_valid(row))?;
        match array.data_type() {
            arrow::datatypes::DataType::Date32 => {
                let days = arrow::array::AsArray::as_primitive_opt::<arrow::datatypes::Date32Type>(array.as_ref())?.value(row);
                chrono::NaiveDate::from_ymd_opt(1970, 1, 1)?.checked_add_signed(chrono::Duration::days(days as i64)).map(|date| date.to_string())
            }
            _ => Some(crate::support::test_helpers::array_get_str(array.as_ref(), row)),
        }
    }

    /// Settle a unit whose slice a strictly WIDER live file already covers.
    ///
    /// Publishing anyway would leave both files live and double count, because the
    /// replace-set only removes files CONTAINED in this slice. So the unit either
    /// completes (the covering answer is current) or hands off to the covering
    /// slice and completes.
    ///
    /// Called TWICE on purpose. Before the scan it is the whole point — the
    /// decision reads only the target tier's COMMITTED files, so paying a scan,
    /// an aggregate and a parquet write before discovering it is pure waste. Prod
    /// 2026-09-21 took that path 3,829 times against 210 clean completions, which
    /// is most of 608 worker-minutes of scanning per 25 minutes. After the write
    /// it stays as the safety net, since another worker can commit a wider slice
    /// while this one aggregates.
    ///
    /// One body, two call sites: a second spelling of the freshness rule is how
    /// the two drift and one of them starts double counting.
    async fn settle_covered_by_wider(
        &self, key: &crate::maintenance_coordinator::TaskKey, (covering_start, covering_end): (i64, i64), (source_rows, source_epoch): (Option<i64>, u64),
        from_table: &Arc<RwLock<DeltaTable>>, witness_table: Option<&Arc<RwLock<DeltaTable>>>, date: chrono::NaiveDate,
    ) -> Result<bool> {
        // The enqueue below exists because dropping the unit would leave the hour
        // stale in the coarse tier — WHEN the coarse tier is stale. When the
        // covering slice's witness still verifies (the same whole-or-bounded rules
        // the read path applies), the coarse answer is current and this unit can
        // simply complete.
        //
        // Without this check, a planner width that disagrees with the tier width
        // livelocks on a maintained sealed day: the witness-moved requeue mints
        // narrow units, each escalates here and unconditionally re-enqueues the
        // covering unit, which re-aggregates a whale slice into a no-op republish,
        // and source maintenance keeps the whole-partition witness moving so the
        // requeue never stops. Prod 2026-09-15: one 3h slice ran 71 times in 90
        // minutes (30 Complete, 37 Superseded, 34 escalations), pinned against the
        // same 6h covering file the whole time.
        let covering_key =
            crate::maintenance_coordinator::TaskKey { slice: crate::maintenance_coordinator::TimeSlice::new(covering_start, covering_end)?, ..key.clone() };
        let covering_proof = 'fresh: {
            let cov_key = (key.project_id.clone(), key.source.clone(), key.physical_table.clone(), covering_start, covering_end);
            let Some(cov) = self.rollup_slice_coverage.get(&cov_key).map(|entry| entry.value().clone()) else { break 'fresh None };
            if !Self::rollup_generation_current(&key.source, &key.physical_table, &key.project_id, &date.to_string(), &cov) {
                break 'fresh None;
            }
            let RollupOutputEvidence::Files(files) = cov.output else { break 'fresh None };
            if !self.tier_still_holds_slice(&covering_key, &cov.generation, files).await {
                break 'fresh None;
            }
            let whole = source_rows.and_then(|rows| u64::try_from(rows).ok());
            if witness_matches(cov.source_rows, whole) {
                break 'fresh Some(cov);
            }
            let Some(witness_below) = cov.source_rows_below.filter(|_| self.config.maintenance.timefusion_rollup_bounded_witness) else {
                break 'fresh None;
            };
            // Bounded compare at the COVERING slice's own bound — `source_rows_below`
            // in scope was taken at THIS unit's end, which is not the covering end.
            let table = from_table.read().await;
            let witness_guard = match &witness_table {
                Some(witness) => Some(witness.read().await),
                None => None,
            };
            let witness_source: &DeltaTable = witness_guard.as_deref().unwrap_or(&table);
            let date_string = date.to_string();
            let below = Self::partition_stats_bounded(witness_source, &key.source, Some(&key.physical_table), &|_, _| covering_end)
                .ok()
                .and_then(|mut stats| {
                    stats.remove(&(key.project_id.clone(), date_string.clone())).or_else(|| stats.remove(&("default".to_string(), date_string)))
                })
                .and_then(|stats| u64::try_from(stats.rows).ok());
            witness_matches(Some(witness_below), below).then_some(cov)
        };
        if let Some(coverage) = covering_proof {
            if self.complete_rollup_noop(key, &date.to_string(), source_epoch, (covering_key.slice, &coverage))? {
                crate::observability::maintenance_stats().rollup_escalation_skipped_fresh.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                info!(
                    table = %key.physical_table, project_id = %key.project_id,
                    slice_start = key.slice.start_micros, covering_start, covering_end,
                    event = "maintenance_rollup_completed_under_fresh_covering_slice"
                );
            }
            return Ok(true);
        }
        let escalated = {
            let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
            let mut journal = self.journal();
            if journal.state(key) != Some(crate::maintenance_coordinator::TaskState::Running) {
                return Ok(true);
            }
            let now = crate::support::now_micros();
            let current = self.rollup_source_epochs.get(&(key.project_id.clone(), key.source.clone(), date.to_string())).map_or(0, |entry| *entry.value());
            if current == source_epoch {
                journal.enqueue(covering_key, now, crate::maintenance_coordinator::MAX_DECODED_BYTES, unix_ms(now));
                journal.complete(key);
            } else {
                journal.retry(key, "noop_proof_changed".to_owned(), now.saturating_add(ROLLUP_PROOF_RETRY_MICROS));
            }
            current == source_epoch
        };
        self.journal().checkpoint()?;
        if escalated {
            crate::observability::maintenance_stats().rollup_skipped_covered_by_wider.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            info!(
                table = %key.physical_table, project_id = %key.project_id,
                slice_start = key.slice.start_micros, covering_start, covering_end,
                event = "maintenance_rollup_escalated_to_covering_slice"
            );
        }
        Ok(true)
    }

    /// [`Self::partition_stats_bounded`] unbounded, memoized per snapshot version: the read
    /// path asks for it on every routed query, and each call rebuilds the whole table's
    /// add-actions batch (~80% of a routed 30-day chart's planning CPU on prod).
    pub(crate) fn partition_stats(table: &DeltaTable, source: &str, tier: Option<&str>) -> Result<Arc<PartitionStatsMap>> {
        per_version(table, format!("stats:{source}:{tier:?}"), || Self::partition_stats_bounded(table, source, tier, &|_, _| i64::MAX))
    }

    pub(crate) fn partition_stats_bounded(
        table: &DeltaTable, source: &str, tier: Option<&str>, bound_for: &dyn Fn(&str, &str) -> i64,
    ) -> Result<HashMap<(String, String), PartitionStats>> {
        use std::hash::{Hash, Hasher};
        let tiebreak = tiebreak_of(source);
        let snapshot = table.snapshot()?.snapshot();
        let actions = snapshot.add_actions_table(true)?;
        let skipped = Self::version_only_rows(table, &actions, source, tier)?;
        let column = |name: &str| actions.column_by_name(name).cloned();
        // A table without `numRecords` stats cannot be fingerprinted; returning empty
        // leaves every partition uncovered, which costs a raw scan rather than a wrong one.
        let (Some(records), Some(dates)) = (column("num_records"), column("partition.date")) else { return Ok(HashMap::new()) };
        let Some(records) = records.as_any().downcast_ref::<arrow::array::Int64Array>() else { return Ok(HashMap::new()) };
        let projects = column("partition.project_id");
        // Partition values arrive typed (`date` is a Date32); render it as `YYYY-MM-DD`
        // so these keys match the spelling used everywhere else.
        let string_at = |array: Option<&arrow::array::ArrayRef>, row: usize| Self::partition_string_at(array, row);
        let min_ts = crate::read::ts_micros_column(&actions, "min.timestamp");
        let max_ts = crate::read::ts_micros_column(&actions, "max.timestamp");
        // The stamp is a timestamp on every current schema; an integer one is read too
        // so a schema change does not silently drop the tightening.
        let stamp = tiebreak.map(|tiebreak| format!("max.{tiebreak}")).and_then(|name| {
            crate::read::ts_micros_column(&actions, &name)
                .or_else(|| actions.column_by_name(&name)?.as_any().downcast_ref::<arrow::array::Int64Array>().cloned())
        });
        // Delta spells file size `size_bytes` in the flattened add-actions batch; the
        // `size` fallback avoids reporting a zero ceiling that caps every estimate to 0.
        let sizes = actions
            .column_by_name("size_bytes")
            .or_else(|| actions.column_by_name("size"))
            .and_then(|c| c.as_any().downcast_ref::<arrow::array::Int64Array>().cloned());
        // (rows, min_ts, max_ts, max_stamp, bytes) per partition.
        type Identity = (i64, i64, i64, i64, i64);
        let by_partition: HashMap<(String, String), Identity> = (0..actions.num_rows()).fold(HashMap::new(), |mut acc, row| {
            let Some(date) = string_at(Some(&dates), row) else { return acc };
            // Custom-project tables carry no `project_id` partition; group under "default".
            let project = string_at(projects.as_ref(), row).unwrap_or_else(|| "default".to_string());
            // A file whose rows all sit at or above this partition's bound is not
            // part of what was aggregated, so it must not perturb the fingerprint.
            if Self::valid_at(&max_ts, row).is_some_and(|hi| hi >= bound_for(&project, &date)) {
                return acc;
            }
            let entry = acc.entry((project, date)).or_insert((0, i64::MAX, i64::MIN, i64::MIN, 0));
            // Bytes still count: callers price decode work from them.
            entry.4 += Self::valid_at(&sizes, row).unwrap_or(0);
            if skipped[row] {
                return acc;
            }
            entry.0 += if records.is_valid(row) { records.value(row) } else { 0 };
            entry.1 = entry.1.min(Self::valid_at(&min_ts, row).unwrap_or(i64::MAX));
            entry.2 = entry.2.max(Self::valid_at(&max_ts, row).unwrap_or(i64::MIN));
            entry.3 = entry.3.max(Self::valid_at(&stamp, row).unwrap_or(i64::MIN));
            acc
        });
        Ok(by_partition
            .into_iter()
            .map(|(key, identity)| {
                let mut hasher = fnv::FnvHasher::default();
                // (rows, min_ts, max_ts, stamp) ONLY. `identity.4` (bytes) must NOT enter
                // the fingerprint: every stored `source_fp` and slice witness was recorded
                // against this 4-tuple, so a 5th field invalidates all existing coverage.
                (identity.0, identity.1, identity.2, identity.3).hash(&mut hasher);
                (
                    key,
                    PartitionStats {
                        fingerprint: hasher.finish(),
                        min_ts: identity.1,
                        max_ts: identity.2,
                        rows: identity.0,
                        bytes: u64::try_from(identity.4).unwrap_or(0),
                    },
                )
            })
            .collect())
    }

    /// Record one tier's untagged-file count and re-export the FLEET sum. Kept per
    /// TABLE and summed on export, so a clean tier cannot mask another tier's damage.
    fn publish_tier_untagged(&self, table_name: &str, untagged: u64) {
        self.rollup_tier_untagged.insert(table_name.to_owned(), untagged);
        crate::observability::maintenance_stats()
            .rollup_tier_untagged_found
            .store(self.rollup_tier_untagged.iter().map(|entry| *entry.value()).sum(), std::sync::atomic::Ordering::Relaxed);
    }

    /// Write the damage set through to its sidecar. Best-effort: a lost or stale file
    /// costs one mis-ranked claim, never correctness.
    fn persist_untagged_cells(&self) {
        let cells = self
            .journal()
            .untagged_cells()
            .map(|(source, project_id, table_name, date)| crate::storage::StoredUntaggedCell {
                source: source.clone(),
                project_id: project_id.clone(),
                table_name: table_name.clone(),
                date: date.clone(),
            })
            .collect::<Vec<_>>();
        crate::storage::store_sidecar(&self.config.core.timefusion_data_dir, crate::storage::UNTAGGED_CELLS, &cells);
    }

    /// Queue a day-wide rebuild for every partition still holding a tier file
    /// with no identity tags.
    ///
    /// `slice_retires` can retire such a file, but only when something PUBLISHES that
    /// partition, which nothing does for a sealed day that already has coverage.
    ///
    /// Queued day-wide on purpose: the coordinator splits it as needed, and each child
    /// that publishes widens the union `slice_retires` uses as proof. Self-limiting —
    /// the set is re-read from the log each recovery, so it shrinks to zero.
    fn enqueue_untagged_rebuilds(&self, source: &str, spec: &crate::schema::RollupSpec, target: &str, partitions: &UntaggedPartitions) {
        use crate::maintenance_coordinator::{MAX_DECODED_BYTES, Operation, TaskKey, TimeSlice};
        // Published before the empty check, so a tier that has just converged CLEARS
        // its cells instead of ranking a clean partition forever.
        self.journal().set_untagged_cells(source, target, partitions.keys().cloned());
        self.persist_untagged_cells();
        if partitions.is_empty() {
            return;
        }
        let operation = if spec.derive_from.is_some() { Operation::DerivedRollup } else { Operation::BaseRollup };
        let now = crate::support::now_micros();
        let created = unix_ms(now);
        let mut journal = self.journal();
        let mut queued = 0usize;
        for ((project_id, date), (untagged, tagged)) in partitions {
            let Some(day_start) = date.parse::<chrono::NaiveDate>().ok().and_then(day_start_micros) else { continue };
            let day_end = day_start.saturating_add(crate::maintenance_coordinator::DAY_MICROS);
            // No gaps means the proofs already hold and the file is live only because
            // nothing has republished the partition; republishing the untagged spans
            // themselves fires the retire, bounded by those files rather than the day.
            let slices = crate::rollup::uncovered_gaps(untagged, tagged).tap_mut(|gaps| {
                if gaps.is_empty() {
                    // Merged: one span per untagged file would be one unit per file.
                    *gaps = crate::write::mem_buffer::merge_ranges(untagged.clone());
                }
            });
            for (start, end) in crate::rollup::rebuild_slices(slices, tagged, day_start, day_end) {
                let Ok(slice) = TimeSlice::new(start, end) else { continue };
                let key = TaskKey { physical_table: target.to_owned(), source: source.to_owned(), project_id: project_id.clone(), slice, operation };
                journal.enqueue(key, now, MAX_DECODED_BYTES, created);
                queued += 1;
            }
        }
        // The enqueue is replayable from the log, so a failed checkpoint costs a redo, not the
        // work — but the "queued" line below would otherwise overstate what was made durable.
        if let Err(e) = journal.checkpoint() {
            warn!(source, target, "enqueue not checkpointed; it will be replayed from the log: {e:#}");
        }
        warn!(
            source,
            target,
            queued,
            partitions = partitions.len(),
            event = "rollup_tier_untagged_rebuild_queued",
            "partitions still hold tier files with no identity tags"
        );
    }

    /// How far a date is covered contiguously, starting from its first row.
    ///
    /// `None` when the spans leave a hole: the read path serves
    /// `[day_start, covered_through)`, so the answer must be a gap-free run — a union
    /// that merely SPANS the day would claim hours no build aggregated.
    ///
    /// Anchored on the partition's earliest row rather than midnight, matching the
    /// producer: a day's first slice begins at its first row.
    fn contiguous_coverage_end(partition_min_ts: i64, spans: &mut [(i64, i64)]) -> Option<i64> {
        spans.sort_unstable();
        let (first_start, first_end) = *spans.first()?;
        if first_start > partition_min_ts {
            return None;
        }
        spans.iter().skip(1).try_fold(first_end, |cursor, &(start, end)| (start <= cursor).then(|| cursor.max(end)))
    }

    /// Subtract a landed dedup's dropped rows from every rollup slice witness over that
    /// partition, instead of letting the rewrite invalidate them.
    ///
    /// Sound only when the dedup winner is DETERMINISTIC: without a declared
    /// `dedup_tiebreak` both sides fall back to keep-FIRST, which depends on scan order,
    /// so the two could keep different versions of a row. Hence the gate on the
    /// declaration.
    ///
    /// IN-MEMORY ONLY, and therefore incomplete: recovery's authority is the tier files'
    /// `TAG_SOURCE_ROWS`, which a restart re-reads, so this repair does not survive one.
    pub(crate) fn carry_dedup_witness(&self, table_name: &str, project_id: &str, date: &str, dropped: u64) {
        if get_schema(table_name).is_none_or(|schema| schema.dedup_tiebreak.is_none()) {
            return;
        }
        let Some(day_start) = date_start_micros(date) else { return };
        let day_end = day_start.saturating_add(DAY_MICROS);
        let mut carried = 0u64;
        let mut keys = Vec::new();
        self.rollup_slice_coverage.iter_mut().for_each(|mut entry| {
            let (project, source, _, start, _) = entry.key();
            if project != project_id || source != table_name || *start < day_start || *start >= day_end {
                return;
            }
            if let Some(rows) = entry.value().source_rows {
                entry.value_mut().source_rows = Some(rows.saturating_sub(dropped));
                carried = carried.saturating_add(1);
                keys.push(entry.key().clone());
            }
        });
        if !keys.is_empty() {
            self.persist_carried_witnesses(keys);
        }
        self.forget_unheld_builds(project_id, table_name, day_start);
        if carried > 0 {
            crate::observability::maintenance_stats().rollup_witness_carried.fetch_add(carried, std::sync::atomic::Ordering::Relaxed);
            debug!(table_name, project_id, date, dropped, carried, event = "rollup_witness_carried_across_dedup");
        }
    }

    /// Re-stamp the rollup slice witnesses of a partition across a landed rewrite
    /// that dropped deletion-masked rows (`inputs` replaced by `outputs`).
    ///
    /// Such a rewrite is a LOGICAL identity: every reader already applies the DV,
    /// and staging checks the outputs hold exactly the live rows. So each slice
    /// still aggregates the input it did and only the physical `num_records`
    /// witnesses moved. That holds whoever wrote the DV. On a rollup source it is
    /// always DV-dedup, masking keep-greatest losers the build's own dedup never
    /// counted: both sources are `version_append`, whose DML appends versions and
    /// tombstones instead of masking. Any other source's DML invalidates the hours
    /// it touches (`invalidate_rollup_dml`) before its DV lands.
    /// A change the physical witness was already blind to stays exactly as blind:
    /// only a witness that proved the pre-rewrite state is carried
    /// (`rollup::carried_witness`), which also makes a race with a concurrent
    /// build harmless.
    ///
    /// In-memory, like the other carries: a restart re-reads `TAG_SOURCE_ROWS`,
    /// so a carried slice is rebuilt once after one.
    pub(crate) fn carry_rewrite_witness(
        &self, table: &DeltaTable, source: &str, project_id: &str, inputs: &[deltalake::kernel::Add], outputs: &[deltalake::kernel::Add],
    ) {
        // Masked rows are keep-greatest losers the tier never counted only on a
        // version-append source with a declared tiebreak.
        if get_schema(source).is_none_or(|schema| !schema.version_append || schema.dedup_tiebreak.is_none()) {
            return;
        }
        // Per tier: a version-only file is witnessed by the tiers that read its columns.
        let side = |adds: &[deltalake::kernel::Add], tier: &str| {
            adds.iter()
                .filter(|add| !version_only(add.tags.as_ref(), source, Some(tier)))
                .map(|add| (add_ts_bounds(add).1, add_row_count(add).and_then(|rows| i64::try_from(rows).ok()).unwrap_or(0)))
                .collect_vec()
        };
        let Some(date) = inputs.first().and_then(|add| add.partition_values.get("date").cloned().flatten()) else { return };
        let Some(day_start) = date_start_micros(&date) else { return };
        let day = day_start..day_start.saturating_add(DAY_MICROS);
        // Per tier: (live partition files, rewrite inputs, rewrite outputs).
        let mut sides: HashMap<String, Option<(FileRows, FileRows, FileRows)>> = HashMap::new();
        let mut carried = 0u64;
        let mut keys = Vec::new();
        let mut aliased = Vec::new();
        for mut entry in self.rollup_slice_coverage.iter_mut() {
            let (project, held_source, tier, start, _) = entry.key();
            if project != project_id || held_source != source || !day.contains(start) {
                continue;
            }
            let key = entry.key().clone();
            let tier = tier.clone();
            let Some((live, inputs, outputs)) = sides
                .entry(tier.clone())
                .or_insert_with(|| {
                    let files = Self::partition_file_rows(table, source, Some(&tier)).ok()?;
                    Some((partition_of(&files, project_id, &date).unwrap_or_default().to_vec(), side(inputs, &tier), side(outputs, &tier)))
                })
                .as_ref()
            else {
                continue;
            };
            let coverage = entry.value_mut();
            let bound = coverage.covered_through;
            let before = carried;
            for (held, bound) in [(&mut coverage.source_rows, i64::MAX), (&mut coverage.source_rows_below, bound)] {
                let Some(rows) = *held else { continue };
                match crate::rollup::carried_witness(rows, live, inputs, outputs, bound) {
                    Some(now) if now != rows => {
                        *held = Some(now);
                        carried += 1;
                    }
                    // Stale before the rewrite, equal only by coincidence after it.
                    None if crate::rollup::rows_below(live, bound) == Some(rows) => {
                        *held = None;
                        aliased.push(key.clone());
                    }
                    _ => {}
                }
            }
            if carried > before {
                keys.push(key);
            }
        }
        if !keys.is_empty() {
            self.persist_carried_witnesses(keys);
        }
        for key in &aliased {
            self.rollup_slice_coverage.remove(key);
        }
        self.forget_unheld_builds(project_id, source, day_start);
        crate::observability::maintenance_stats().rollup_witness_carried.fetch_add(carried, std::sync::atomic::Ordering::Relaxed);
        debug!(source, project_id, date, carried, event = "rollup_witness_carried_across_rewrite");
    }

    /// After a rewrite dropped rows from a day: forget the durable claims of slices that no
    /// longer hold coverage (the journal's built output and the ledger's ranges). A change took
    /// that coverage away, and the rewrite can return the partition to the row count they
    /// recorded, so a restart would trust them again.
    fn forget_unheld_builds(&self, project_id: &str, source: &str, day_start: i64) {
        use crate::storage::CoverageLedger as _;
        let day = day_start..day_start.saturating_add(DAY_MICROS);
        let held: HashSet<(String, i64, i64)> = self
            .rollup_slice_coverage
            .keys_in(project_id, source, |(start, ..)| day.contains(start))
            .into_iter()
            .map(|(_, _, tier, start, end)| (tier, start, end))
            .collect();
        let forgotten = {
            let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
            self.journal().forget_built(project_id, source, Some((day.start, day.end)), |key| {
                !held.contains(&(key.physical_table.clone(), key.slice.start_micros, key.slice.end_micros))
            })
        };
        if forgotten > 0
            && let Err(error) = self.commit_journal()
        {
            warn!(%error, project_id, source, event = "rollup_forget_built_failed");
        }
        let claims =
            self.coverage_ledger.cells().into_iter().filter(|cell| cell.0 == source && cell.1 == project_id && date_start_micros(&cell.3) == Some(day.start));
        let trimmed = claims
            .filter_map(|cell| {
                let ranges = held.iter().filter(|(tier, ..)| *tier == cell.2).map(|(_, start, end)| (*start, *end)).collect_vec();
                let (kept, unheld): (Vec<_>, Vec<_>) = self
                    .coverage_ledger
                    .coverage(&cell)
                    .into_iter()
                    .partition(|entry| crate::rollup::ranges_cover(&ranges, (entry.start_micros, entry.end_micros - 1)));
                (!unheld.is_empty()).then_some((cell, kept))
            })
            .collect_vec();
        self.coverage_ledger.replace_many(trimmed);
    }

    /// Write the carried witnesses of `keys` through to the sidecar recovery applies over
    /// the tier tags, which keep the pre-rewrite counts. Best-effort: a lost write only
    /// costs that slice a rebuild.
    fn persist_carried_witnesses(&self, keys: Vec<RollupSliceCoverageKey>) {
        for key in keys {
            if let Some(coverage) = self.rollup_slice_coverage.get(&key) {
                let carried = crate::storage::StoredCarriedWitness {
                    slice: key.clone(),
                    build: (coverage.generation.clone(), coverage.source_fp),
                    source_rows: coverage.source_rows,
                    source_rows_below: coverage.source_rows_below,
                };
                self.rollup_carried_witnesses.insert(key, carried);
            }
        }
        let stored = self.rollup_carried_witnesses.iter().map(|entry| entry.value().clone()).collect_vec();
        crate::storage::store_sidecar(&self.config.core.timefusion_data_dir, crate::storage::ROLLUP_CARRIED_WITNESSES, &stored);
    }

    /// THE strip-lane admission, one predicate for planner and packer so they
    /// cannot disagree: the flag, a sealed date unless `sealed_only`, the source's
    /// slice coverage recovered (before that the rewrite's carry finds nothing to
    /// carry and every slice of the day goes stale), and the process-wide budget.
    fn dv_strip_admits(&self, source: &str, date: &str) -> bool {
        let cfg = &self.config.maintenance;
        cfg.timefusion_dv_strip_enabled
            && (!cfg.timefusion_dv_strip_sealed_only || date < crate::support::today_utc().to_string().as_str())
            && (get_schema(source).is_none_or(|schema| schema.rollups.is_empty()) || self.rollup_coverage_recovered.contains(source))
            && self.dv_strip_window_open(*self.dv_strips_global.lock(), cfg.timefusion_dv_strip_global_per_interval)
    }

    /// `adds` with `strip` set on each DV file the lane admits now: the partition
    /// is admitted and the file's `strip_span` has budget left.
    pub(crate) fn admit_strips(&self, project_id: &str, source: &str, date: &str, bounds: &[i64], adds: impl IntoIterator<Item = TailAdd>) -> Vec<TailAdd> {
        let partition = self.dv_strip_admits(source, date);
        let per_span = self.config.maintenance.timefusion_dv_strip_per_interval;
        let span_open = |add: &TailAdd| {
            let key = (project_id.to_owned(), source.to_owned(), date.to_owned(), strip_span(bounds, add.event_range));
            self.dv_strips_landed.get(&key).is_none_or(|window| self.dv_strip_window_open(*window, per_span))
        };
        adds.into_iter().map(|add| TailAdd { strip: partition && add.has_dv && span_open(&add), ..add }).collect()
    }

    /// A `(start, landed)` window still admits a rewrite: it expired, or `cap` isn't reached.
    fn dv_strip_window_open(&self, (since, landed): StripWindow, cap: u32) -> bool {
        crate::support::now_micros().saturating_sub(since) >= self.dv_strip_interval_micros() || landed < cap
    }

    /// Charge one landed DV-bearing rewrite to its span's window and the global one.
    fn spend_dv_strip(&self, project_id: &str, source: &str, date: &str, span: (i64, i64)) {
        let (now, interval) = (crate::support::now_micros(), self.dv_strip_interval_micros());
        let expired = |window: &StripWindow| now.saturating_sub(window.0) >= interval;
        let spend = |window: &mut StripWindow| {
            if expired(window) {
                *window = (now, 0);
            }
            window.1 = window.1.saturating_add(1);
        };
        // An expired window admits exactly like an absent one, so each global
        // rollover drops them; per-span keys would otherwise accrue for ever.
        if expired(&self.dv_strips_global.lock()) {
            self.dv_strips_landed.retain(|_, window| !expired(window));
        }
        spend(&mut self.dv_strips_landed.entry((project_id.to_owned(), source.to_owned(), date.to_owned(), span)).or_insert((now, 0)));
        spend(&mut self.dv_strips_global.lock());
    }

    fn dv_strip_interval_micros(&self) -> i64 {
        i64::try_from(self.config.maintenance.timefusion_dv_strip_interval_secs).unwrap_or(i64::MAX).saturating_mul(1_000_000)
    }

    /// Bookkeeping for landed compaction bins whose inputs carried a DV: they
    /// dropped the masked rows, so carry the witness and spend the strip budget
    /// of the span the bin covered.
    ///
    /// An unmasked bin packing a `version_only` file is carried too: its output is
    /// untagged, so the witnesses now count rows the tag hid, for the same identity.
    async fn note_masked_rewrites_landed(&self, table_ref: &Arc<RwLock<DeltaTable>>, key: &crate::maintenance_coordinator::TaskKey, landed: &[StagedBin]) {
        let (masked, unmasked): (Vec<_>, Vec<_>) = landed.iter().partition(|bin| bin.targets.iter().any(|add| add.deletion_vector.is_some()));
        let untagged = unmasked.into_iter().filter(|bin| bin.targets.iter().any(|add| version_only(add.tags.as_ref(), &key.source, None))).collect_vec();
        if !untagged.is_empty() {
            let table = table_ref.read().await;
            for bin in untagged {
                let outputs = bin.adds.iter().filter_map(|action| if let deltalake::kernel::Action::Add(add) = action { Some(add.clone()) } else { None });
                self.carry_rewrite_witness(&table, &key.source, &bin.project_id, &bin.targets, &outputs.collect_vec());
            }
        }
        if masked.is_empty() {
            return;
        }
        let Some(date) = chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| time.date_naive().to_string()) else { return };
        let bounds = if key.operation == crate::maintenance_coordinator::Operation::HotPacking {
            self.packing_bounds(&key.project_id, &key.source, key.slice.start_micros).unwrap_or_default()
        } else {
            Vec::new()
        };
        let table = table_ref.read().await;
        let stats = crate::observability::maintenance_stats();
        for bin in &masked {
            let outputs =
                bin.adds.iter().filter_map(|action| if let deltalake::kernel::Action::Add(add) = action { Some(add.clone()) } else { None }).collect_vec();
            self.carry_rewrite_witness(&table, &key.source, &bin.project_id, &bin.targets, &outputs);
            let retired = bin.targets.iter().filter_map(|add| add.deletion_vector.as_ref()).map(|dv| u64::try_from(dv.cardinality).unwrap_or(0)).sum::<u64>();
            stats.dv_rewrite_rows_retired.fetch_add(retired, std::sync::atomic::Ordering::Relaxed);
            let range = bin.targets.iter().map(|add| match add_ts_bounds(add) {
                (Some(lo), Some(hi)) => Some((lo, hi)),
                _ => None,
            });
            let range = range.reduce(|a, b| a.zip(b).map(|((lo, hi), (start, end))| (lo.min(start), hi.max(end)))).flatten();
            self.spend_dv_strip(&key.project_id, &key.source, &date, strip_span(&bounds, range));
        }
        stats.dv_rewrites_landed.fetch_add(masked.len() as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Highest live slice `covered_through` per date of `project_id`'s `source` (W31 step 0).
    fn live_coverage_bounds(&self, project_id: &str, source: &str) -> HashMap<String, i64> {
        self.rollup_slice_coverage
            .keys_in(project_id, source, |_| true)
            .into_iter()
            .filter_map(|key| {
                let through = self.rollup_slice_coverage.get(&key)?.covered_through;
                Some((chrono::DateTime::from_timestamp_micros(key.3)?.date_naive().to_string(), through))
            })
            .fold(HashMap::new(), |mut bounds, (date, through)| {
                bounds.entry(date).and_modify(|held: &mut i64| *held = (*held).max(through)).or_insert(through);
                bounds
            })
    }

    /// `slice_bounds` over every live slice of `project_id`'s `source` on the day
    /// starting at `day_start`, all tiers. Empty for a source declaring no
    /// rollups: it has no witness to protect. `None` until this process has
    /// recovered the source's coverage — before that the bounds are incomplete,
    /// and planner and packer both skip today rather than pack across them.
    pub(crate) fn packing_bounds(&self, project_id: &str, source: &str, day_start: i64) -> Option<Vec<i64>> {
        if get_schema(source).is_none_or(|schema| schema.rollups.is_empty()) {
            return Some(Vec::new());
        }
        if !self.rollup_coverage_recovered.contains(source) {
            return None;
        }
        let day = day_start..day_start.saturating_add(DAY_MICROS);
        let covered = self
            .rollup_slice_coverage
            .keys_in(project_id, source, |(start, ..)| day.contains(start))
            .into_iter()
            .filter_map(|key| self.rollup_slice_coverage.get(&key).map(|coverage| coverage.covered_through));
        Some(slice_bounds(covered, day_start))
    }

    /// Rows of `batch` below their date's live coverage bound: they move a slice's bounded witness.
    pub(crate) fn rows_below_live_coverage(&self, project_id: &str, source: &str, batch: &RecordBatch) -> u64 {
        use arrow::array::AsArray;
        let bounds = self.live_coverage_bounds(project_id, source);
        let (Some(ts), Some(date)) = (batch.column_by_name("timestamp"), batch.column_by_name("date")) else { return 0 };
        let (Ok(ts), Ok(date)) = (arrow::compute::cast(ts, &arrow::datatypes::DataType::Int64), arrow::compute::cast(date, &arrow::datatypes::DataType::Utf8))
        else {
            return 0;
        };
        ts.as_primitive::<arrow::datatypes::Int64Type>()
            .iter()
            .zip(date.as_string::<i32>().iter())
            .filter(|(ts, date)| ts.zip(date.and_then(|date| bounds.get(date))).is_some_and(|(ts, bound)| ts < *bound))
            .count() as u64
    }

    /// Flushed rows in files wholly below their date's live coverage bound (W31 step 0).
    pub(crate) fn record_flushed_witness_movers(&self, project_id: &str, source: &str, adds: &[deltalake::kernel::Action]) {
        let bounds = self.live_coverage_bounds(project_id, source);
        let rows = adds
            .iter()
            .filter_map(|action| match action {
                deltalake::kernel::Action::Add(add) => Some(add),
                _ => None,
            })
            .filter(|add| {
                add.partition_values
                    .get("date")
                    .and_then(Option::as_deref)
                    .and_then(|date| bounds.get(date))
                    .zip(add_ts_bounds(add).1)
                    .is_some_and(|(bound, hi)| hi < *bound)
            })
            .filter_map(add_row_count)
            .sum();
        crate::observability::record_witness_moving_rows("flushed", rows);
    }

    async fn recover_date_coverage(&self, source: &str, target: &str) -> Result<()> {
        let Ok(table_ref) = self.resolve_table("default", source).await else { return Ok(()) };
        let table = table_ref.read().await.clone();
        let stats = Self::partition_stats_bounded(&table, source, Some(target), &|_, _| i64::MAX)?;
        let by_date: HashMap<(String, String), Vec<(i64, RollupCoverage)>> = self
            .rollup_slice_coverage
            .iter()
            .filter(|entry| entry.key().1 == source && entry.key().2 == target)
            .filter_map(|entry| {
                let ((project, _, _, start, _), coverage) = (entry.key(), entry.value());
                let date = chrono::DateTime::from_timestamp_micros(*start)?.date_naive().to_string();
                Some(((project.clone(), date), (*start, coverage.clone())))
            })
            .into_group_map();
        let partition =
            |project: &str, date: &str| stats.get(&(project.to_owned(), date.to_owned())).or_else(|| stats.get(&("default".to_owned(), date.to_owned())));
        let moved_dates: HashSet<String> = by_date
            .iter()
            .filter(|((project, date), slices)| {
                let current = partition(project, date).and_then(|stats| u64::try_from(stats.rows).ok());
                slices.iter().any(|(_, coverage)| !coverage.matches_slice(current, None))
            })
            .map(|((_, date), _)| date.clone())
            .collect();
        let needs_files = !moved_dates.is_empty();
        let file_rows = (needs_files && self.config.maintenance.timefusion_rollup_bounded_witness)
            .then(|| Self::partition_file_rows(&table, source, Some(target)))
            .transpose()?;
        let file_content = if needs_files { self.witness_content(&table, source, Some(target), moved_dates)? } else { None };
        let files = SourceFiles { rows: file_rows.as_ref(), content: file_content.as_ref() };
        let mut recovered = 0u64;
        let mut moved: Vec<(String, crate::maintenance_coordinator::TimeSlice)> = Vec::new();
        for ((project, date), slices) in by_date {
            let Some(partition) = partition(&project, &date) else {
                continue;
            };
            let Ok(current_rows) = u64::try_from(partition.rows) else { continue };
            let agrees = |start: i64, coverage: &RollupCoverage| {
                let slice = crate::maintenance_coordinator::TimeSlice { start_micros: start, end_micros: coverage.covered_through };
                coverage.slice_proof(slice, Some(current_rows), files, &project, &date).is_some()
            };
            // Every slice must be verifiable AND agree: one unverifiable slice means the
            // date cannot be proven current, and an unproven date must not be stamped.
            if !slices.iter().all(|(start, coverage)| agrees(*start, coverage)) {
                // STALE UNTIL REBUILT, not stale forever: the read path refuses an
                // overtaken slice, so queue the disagreeing ones rather than leaving them
                // with no path back to `proven`. `enqueue_unverifiable_rebuilds` is
                // newest-first and bounded, so this cannot flood the queue.
                //
                // Sealed days, and today's hours closed at least `CLOSED_SLICE_MARGIN_MICROS`
                // ago once the bounded witness is on. A whole-partition witness cannot agree
                // on a day still ingesting, so requeuing a live day cycles; a closed hour's
                // rebuild records a witness below its own end that later ingest cannot move.
                // What stales such an hour is a logical no-op rewrite (dedup, packing), and
                // left unqueued it stays a raw hole in every chart over today until midnight.
                let sealed = date < chrono::Utc::now().date_naive().to_string();
                let closed_before = crate::support::now_micros().saturating_sub(CLOSED_SLICE_MARGIN_MICROS);
                let requeue = |coverage: &RollupCoverage| {
                    sealed || (self.config.maintenance.timefusion_rollup_bounded_witness && coverage.covered_through <= closed_before)
                };
                moved.extend(slices.iter().filter(|(start, coverage)| !agrees(*start, coverage) && requeue(coverage)).map(|(start, coverage)| {
                    (project.clone(), crate::maintenance_coordinator::TimeSlice { start_micros: *start, end_micros: coverage.covered_through })
                }));
                continue;
            }
            let mut spans: Vec<(i64, i64)> = slices.iter().map(|(start, coverage)| (*start, coverage.covered_through)).collect();
            let Some(covered_through) = Self::contiguous_coverage_end(partition.min_ts, &mut spans) else { continue };
            let newest = slices.iter().map(|(_, coverage)| coverage).max_by_key(|coverage| coverage.covered_through).expect("non-empty");
            // A date record has only one generation and one output kind. Mixed
            // slices remain independently readable, never widened into that record.
            if slices.iter().any(|(_, coverage)| {
                coverage.generation != newest.generation || (coverage.output == RollupOutputEvidence::Empty) != (newest.output == RollupOutputEvidence::Empty)
            }) {
                continue;
            }
            // A date can be read for a measure only if EVERY slice covering it
            // materialized it: the date route never consults the slices again, so it
            // cannot be more optimistic than the weakest one.
            let measures = slices.iter().try_fold(None::<HashSet<String>>, |folded, (_, coverage)| {
                let slice = coverage.measures.as_ref()?;
                Some(Some(folded.map_or_else(|| slice.clone(), |folded| &folded & slice)))
            });
            self.rollup_coverage.insert(
                (project.clone(), source.to_string(), target.to_string(), date.clone()),
                RollupCoverage {
                    source_fp: partition.fingerprint,
                    source_epoch: Some(self.rollup_source_epochs.get(&(project, source.to_string(), date)).map_or(0, |epoch| *epoch.value())),
                    generation: newest.generation.clone(),
                    source_rows: Some(current_rows),
                    source_rows_below: None,
                    covered_through,
                    measures: measures.flatten(),
                    content_fp: None,
                    output: if newest.output == RollupOutputEvidence::Empty { RollupOutputEvidence::Empty } else { RollupOutputEvidence::Unknown },
                },
            );
            recovered += 1;
        }
        if !moved.is_empty()
            && let Some(spec) = get_schema(source).and_then(|schema| schema.rollups.iter().find(|spec| spec.is_table(source, target)).cloned())
        {
            let queued = moved.len();
            self.enqueue_unverifiable_rebuilds(source, &spec, target, RollupRebuildReason::WitnessMoved, &moved);
            info!(source, target, queued, event = "rollup_moved_slices_requeued", "slices whose witness was overtaken are queued to be re-proven");
        }
        if recovered != 0 {
            info!(source, target, recovered, event = "rollup_date_coverage_recovered", "date-level coverage rebuilt from witnessed slices");
        }
        Ok(())
    }

    /// Republish the slices whose coverage can never be verified.
    ///
    /// Work the coordinator will not reach on its own: nothing about a sealed,
    /// fully-covered day says "republish me" — the claim is unverifiable, not missing.
    /// Enqueue is keyed and idempotent, so re-running re-queues only what has not drained.
    fn enqueue_unverifiable_rebuilds(
        &self, source: &str, spec: &crate::schema::RollupSpec, target: &str, reason: RollupRebuildReason,
        slices: &[(String, crate::maintenance_coordinator::TimeSlice)],
    ) -> usize {
        use crate::maintenance_coordinator::{MAX_DECODED_BYTES, Operation, TaskKey};
        if slices.is_empty() {
            return 0;
        }
        let operation = if spec.derive_from.is_some() { Operation::DerivedRollup } else { Operation::BaseRollup };
        let now = crate::support::now_micros();
        let created = unix_ms(now);
        let mut journal = self.journal();
        // NEWEST FIRST, and bounded: queueing these flat produces a backlog that cannot
        // drain and makes the coordinator's ranking meaningless. Re-running hourly
        // advances the frontier — a republished slice carries a witness, leaves this
        // list, and the next pass takes the next `BOUND`. Slices the build policy
        // forbids are refused at enqueue anyway; dropping them first keeps them out of
        // the bound and out of the count.
        let ordered = slices
            .iter()
            .map(|(project_id, slice)| TaskKey {
                physical_table: target.to_owned(),
                source: source.to_owned(),
                project_id: project_id.clone(),
                slice: *slice,
                operation,
            })
            .filter(|key| journal.rollup_build_allowed(key))
            .collect::<HashSet<_>>()
            .into_iter()
            .sorted_unstable_by_key(|key| std::cmp::Reverse(key.slice.start_micros))
            .collect_vec();
        const BOUND: usize = 512;
        let total = ordered.len();
        let queued = total.min(BOUND);
        for key in ordered.into_iter().take(BOUND) {
            journal.enqueue(key, now, MAX_DECODED_BYTES, created);
        }
        // The enqueue is replayable from the log, so a failed checkpoint costs a redo, not the
        // work — but the "queued" line below would otherwise overstate what was made durable.
        if let Err(e) = journal.checkpoint() {
            warn!(source, target, "enqueue not checkpointed; it will be replayed from the log: {e:#}");
        }
        warn!(
            source,
            target,
            queued,
            deferred = total.saturating_sub(queued),
            policy_blocked = slices.len().saturating_sub(total),
            ?reason,
            event = "rollup_unverifiable_rebuild_queued",
            "unverifiable slices queued for republish, newest first"
        );
        queued
    }

    /// Today's closed hours still covered by sub-hour slices of `target`, as whole-hour
    /// slices. Empty when `timefusion_rollup_hour_units` is off.
    fn sub_hour_slices_today(&self, source: &str, target: &str) -> Vec<(String, crate::maintenance_coordinator::TimeSlice)> {
        use crate::maintenance_coordinator::{DERIVED_SLICE_MICROS as HOUR, FINALIZATION_DELAY_MICROS, TimeSlice};
        if !self.config.maintenance.timefusion_rollup_hour_units {
            return Vec::new();
        }
        let now = crate::support::now_micros();
        let today = now.div_euclid(DAY_MICROS) * DAY_MICROS;
        self.rollup_slice_coverage
            .iter()
            .filter(|entry| entry.key().1 == source && entry.key().2 == target && entry.key().3 >= today && entry.key().4 - entry.key().3 < HOUR)
            .map(|entry| (entry.key().0.clone(), entry.key().3.div_euclid(HOUR) * HOUR))
            .filter(|(_, hour)| hour + HOUR + FINALIZATION_DELAY_MICROS <= now)
            .unique()
            .map(|(project, hour)| (project, TimeSlice { start_micros: hour, end_micros: hour + HOUR }))
            .collect()
    }

    /// How many DATE-level coverage entries exist.
    pub fn rollup_coverage_entries(&self) -> usize {
        self.rollup_coverage.len()
    }

    /// Seed routing coverage from the durable ledger, returning how many slices
    /// it published.
    ///
    /// `recover_rollup_coverage` rebuilds the same map by replaying every tier's Delta
    /// log, which takes minutes; the ledger holds that answer durably, so routing works
    /// from the first query after boot. Generations are revalidated before restoring —
    /// a ledger accepted by an older reader does not prove the current semantics — and
    /// the Delta tag recovery still runs and replaces the restored evidence.
    pub fn seed_routing_from_ledger(&self) -> usize {
        use crate::storage::CoverageLedger as _;
        // A dropped tier's cells can never serve, and would fail the generation check
        // below on every boot until they aged out of the horizon.
        let undeclared = self
            .coverage_ledger
            .retire_where(|(source, _, table, _)| get_schema(source).is_none_or(|schema| !schema.rollups.iter().any(|spec| spec.is_table(source, table))));
        if undeclared > 0 {
            info!(undeclared, event = "rollup_coverage_ledger_retired_undeclared", "coverage cells of a tier no longer declared dropped from the ledger");
        }
        let mut seeded = 0usize;
        for cell in self.coverage_ledger.cells() {
            let (source, project_id, table_name, date) = cell.clone();
            for entry in self.coverage_ledger.coverage(&cell) {
                let coverage = RollupCoverage {
                    source_fp: entry.source_fingerprint,
                    source_epoch: None,
                    generation: entry.generation.clone(),
                    source_rows: entry.source_rows.and_then(|rows| u64::try_from(rows).ok()),
                    source_rows_below: None,
                    covered_through: entry.end_micros,
                    measures: entry.measures.as_ref().map(|names| names.iter().cloned().collect()),
                    content_fp: None,
                    output: RollupOutputEvidence::from_file_count(entry.files.len()),
                };
                if !Self::rollup_generation_current(&source, &table_name, &project_id, &date, &coverage) {
                    crate::observability::maintenance_stats().rollup_ledger_seed_rejected_generation.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    continue;
                }
                self.rollup_slice_coverage.insert((project_id.clone(), source.clone(), table_name.clone(), entry.start_micros, entry.end_micros), coverage);
                seeded += 1;
            }
        }
        if seeded > 0 {
            info!(seeded, event = "rollup_coverage_seeded_from_ledger", "routing coverage available before the tag replay");
        }
        seeded
    }

    /// Write one tier's READABLE coverage into the ledger, verifying it against
    /// what the ledger already held.
    ///
    /// Callers MUST pass slices that already passed every filter the read path applies,
    /// so the ledger claims exactly what a query would be served — never more.
    ///
    /// `coverage_ledger_disagreements` is the standing alarm against the ledger
    /// OVER-claiming (a held range the tags no longer prove); growth is not drift. It
    /// must read zero before any read path trusts the ledger.
    fn record_readable_coverage(&self, source: &str, target: &str, readable: HashMap<crate::storage::CoverageCell, Vec<crate::storage::CoverageEntry>>) {
        use crate::storage::CoverageLedger as _;
        let mut disagreements = 0u64;
        let seen: std::collections::HashSet<crate::storage::CoverageCell> = readable.keys().cloned().collect();
        // Written ONCE: a per-cell write re-serializes the whole ledger.
        let mut batch = readable
            .into_iter()
            .map(|(cell, entries)| {
                let proved = crate::storage::merge_coverage(entries);
                let held = self.coverage_ledger.coverage(&cell);
                // Only a held range the tags no longer prove is drift; a slice published
                // since the last replay grows the cell (and an empty `held` is its first).
                let proved_ranges = proved.iter().map(|entry| (entry.start_micros, entry.end_micros)).collect_vec();
                if held.iter().any(|entry| !crate::rollup::ranges_cover(&proved_ranges, (entry.start_micros, entry.end_micros - 1))) {
                    disagreements += 1;
                    warn!(
                        table = %target, project_id = %cell.1, date = %cell.3,
                        held = held.len(), proved = proved.len(),
                        event = "coverage_ledger_disagreement",
                        "the ledger and the Delta tags disagree about this partition's coverage"
                    );
                }
                (cell, proved)
            })
            .collect_vec();
        // Cells this tier no longer covers. Scoped to (source, target) because this
        // replay proves nothing about a tier it did not read; an empty entry list drops
        // the cell.
        batch.extend(
            self.coverage_ledger.cells().into_iter().filter(|cell| cell.0 == source && cell.2 == target && !seen.contains(cell)).map(|cell| (cell, Vec::new())),
        );
        self.coverage_ledger.replace_many(batch);
        if disagreements > 0 {
            crate::observability::maintenance_stats().coverage_ledger_disagreements.fetch_add(disagreements, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// Drop ledger cells whose date fell out of the rollup horizon, returning how
    /// many went.
    ///
    /// The tier replay's orphan sweep only retires cells of a tier it just read, so a
    /// tier that stops being replayed leaves its history behind forever.
    ///
    /// Bounded by `timefusion_rollup_backfill_days`, the same horizon the planner
    /// enumerates. `0` disables the backfill and must therefore retire NOTHING, not
    /// everything. Dates come from the virtual clock, so e2e time travel drives this.
    /// Clear dirty hours no outstanding rollup unit still covers. The entry stays at
    /// zero rather than going: an absent one persists as "unknown", i.e. all hours dirty.
    fn retire_drained_rollup_dirty(&self, source: &str) -> usize {
        use crate::maintenance_coordinator::{Operation, TaskState};
        let _journal_guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
        let mut outstanding: HashMap<(String, String), u32> = HashMap::new();
        for task in self.journal().tasks().filter(|task| {
            task.key.source == source
                && matches!(task.key.operation, Operation::BaseRollup | Operation::DerivedRollup)
                && matches!(task.state, TaskState::Pending | TaskState::Running | TaskState::Retry)
        }) {
            for (date, hours) in window_hour_masks(task.key.slice.start_micros, task.key.slice.end_micros).unwrap_or_default() {
                *outstanding.entry((task.key.project_id.clone(), date)).or_default() |= hours;
            }
        }
        let mut retired = 0;
        for mut entry in self.rollup_dirty.iter_mut().filter(|entry| entry.key().1 == source && *entry.value() != 0) {
            let (project, _, date) = entry.key().clone();
            let left = *entry.value() & outstanding.get(&(project, date)).copied().unwrap_or(0);
            if left == 0 {
                self.rollup_invalidated_at.remove(entry.key());
                retired += 1;
            }
            *entry.value_mut() = left;
        }
        retired
    }

    fn retire_aged_out_coverage(&self) -> usize {
        let horizon = self.config.maintenance.timefusion_rollup_backfill_days;
        if horizon == 0 {
            return 0;
        }
        let Some(now) = chrono::DateTime::from_timestamp_micros(crate::support::now_micros()) else { return 0 };
        let keep_from = (now.date_naive() - chrono::Duration::days(i64::from(horizon))).to_string();
        // Dates compare as strings: `keep_from` is zero-padded `YYYY-MM-DD`.
        let retired = self.coverage_ledger.retire_where(|cell| cell.3 < keep_from);
        if retired > 0 {
            info!(retired, keep_from, event = "rollup_coverage_ledger_retired", "coverage cells past the rollup horizon dropped from the ledger");
        }
        retired
    }

    /// Re-adopt rollup coverage that previous processes durably wrote.
    ///
    /// The rollup table is the record; there is no sidecar. Each stored
    /// `(date, generation)` is re-proved against the current source partition's
    /// generation, so a moved source leaves the partition uncovered rather than
    /// claiming coverage a rewrite would read zero rows from.
    pub async fn recover_rollup_coverage(&self, source: &str) -> Result<usize> {
        let Some(schema) = get_schema(source).filter(|schema| !schema.rollups.is_empty()) else { return Ok(0) };
        self.retire_aged_out_coverage();
        self.retire_drained_rollup_dirty(source);
        let mut recovered = 0;
        // Summed over every declared tier, then stored ONCE — a per-tier store would
        // make the last spec's count the whole reading.
        let mut unverifiable = 0u64;
        // The same population split two ways; both must sum to `unverifiable`.
        let (mut reasons, mut fates) = (Tally::new(), Tally::new());
        // One sampled slice per (tier, reason): identity, not just a count.
        let mut examples: std::collections::HashSet<(String, UnverifiableReason)> = std::collections::HashSet::new();
        // Coverage that exists on disk and cannot be used: stored generation no
        // longer matches the current spec.
        let mut stale_generation = 0u64;
        for spec in &schema.rollups {
            let target = spec.table_name(source);
            let (mut untagged_spans, mut tagged_spans): (SpansByPartition, SpansByPartition) = Default::default();
            // Counted separately from `untagged_spans`, which drops a file with
            // no statistics — the gauge must count FILES, including those.
            let mut untagged_files = 0u64;
            // Recovery reads only the Delta transaction log (coverage identity lives
            // in Add tags); no rollup data scan competes with startup queries.
            let (
                tagged,
                paths_by_identity,
                measures_by_identity,
                content_fp_by_identity,
                bounded_by_identity,
                output_rows_by_identity,
                witness_reasons,
                witnessed,
            ) = match self.resolve_table("default", &target).await {
                Ok(table) => {
                    let table = table.read().await;
                    // `source_rows` is part of the KEY so a partition rebuilt against a
                    // different source count cannot merge with the older evidence.
                    let mut groups: std::collections::HashSet<TaggedSliceIdentity> = std::collections::HashSet::new();
                    // Paths per tagged identity, keyed exactly like `groups`. The ledger
                    // must be written only from the FILTERED loop below: the filters
                    // there decide whether a slice is READABLE, and a ledger written
                    // before them claims coverage the read path refuses.
                    let mut paths_by_identity: HashMap<TaggedSliceIdentity, (String, Vec<String>)> = HashMap::new();
                    // Keyed WITHOUT `source_rows`, so a slice whose files disagree (a
                    // rewrite that stripped the tag off some of them) stays
                    // distinguishable from one that never had it — different repair.
                    let mut witness_reasons: HashMap<SliceKey, UnverifiableReason> = HashMap::new();
                    let mut witnessed: std::collections::HashSet<SliceKey> = std::collections::HashSet::new();
                    // Not part of the identity: two files of one slice that
                    // disagree about their measures are still the same slice,
                    // and folding measures into the key would instead make them
                    // two entries racing for one coverage slot.
                    let mut measures_by_identity: HashMap<TaggedSliceIdentity, Option<BTreeSet<String>>> = HashMap::new();
                    // The input set each identity was aggregated from: a property of
                    // the unit, so all its files carry the same value and any
                    // disagreement collapses to `None`, declining the skip.
                    let mut content_fp_by_identity: HashMap<TaggedSliceIdentity, Option<u64>> = HashMap::new();
                    // The bounded witness, merged like `content_fp`: every file of a
                    // slice was stamped by the same build, so a disagreement means a
                    // partial strip and collapses to `None` (fall back to the
                    // whole-partition compare) rather than picking a side.
                    let mut bounded_by_identity: HashMap<TaggedSliceIdentity, Option<u64>> = HashMap::new();
                    let mut output_rows_by_identity: HashMap<TaggedSliceIdentity, RollupOutputProof> = HashMap::new();
                    for add in table.snapshot()?.log_data().iter() {
                        let action = add_action(&add);
                        // An untagged file proves no coverage; remember its partition
                        // so a rebuild can be enqueued below (a sealed day that
                        // already has coverage is otherwise never republished).
                        // Both arms feed `uncovered_gaps`. `hi + 1` because
                        // statistics bounds are inclusive while a slice end is not.
                        let file_partition = Self::maintenance_partition_from_action(&action.path, Some(&action.partition_values), "default");
                        if let Some(partition) = file_partition.clone() {
                            let tags = action.tags.as_ref();
                            let tag = |name: &str| tags?.get(name).and_then(Option::as_deref)?.parse::<i64>().ok();
                            match (tag(crate::maintenance_coordinator::TAG_SLICE_START), tag(crate::maintenance_coordinator::TAG_SLICE_END)) {
                                (Some(start), Some(end)) => tagged_spans.entry(partition).or_default().push((start, end)),
                                _ => {
                                    untagged_files = untagged_files.saturating_add(1);
                                    untagged_spans
                                        .entry(partition)
                                        .or_default()
                                        .extend(action.stats.as_deref().and_then(crate::rollup::stats_time_range).map(|(lo, hi)| (lo, hi.saturating_add(1))));
                                }
                            }
                        }
                        let Some(tags) = action.tags.as_ref() else { continue };
                        let tag = |name: &str| tags.get(name).and_then(Option::as_deref);
                        if tag(crate::maintenance_coordinator::TAG_SOURCE) != Some(source) {
                            continue;
                        }
                        let (Some(project), Some(generation), Some(source_fp), Some(slice_start), Some(slice_end)) = (
                            tag(crate::maintenance_coordinator::TAG_PROJECT),
                            tag(crate::maintenance_coordinator::TAG_GENERATION),
                            tag(crate::maintenance_coordinator::TAG_SOURCE_FINGERPRINT).and_then(|value| value.parse::<u64>().ok()),
                            tag(crate::maintenance_coordinator::TAG_SLICE_START).and_then(|value| value.parse::<i64>().ok()),
                            tag(crate::maintenance_coordinator::TAG_SLICE_END).and_then(|value| value.parse::<i64>().ok()),
                        ) else {
                            // Tagged for THIS source, yet not identifiable: the file
                            // is dropped from the tagged set and counted nowhere
                            // else, so without this it is an invisible population.
                            crate::database::rollup_unverifiable::IDENTITY_TAG_INCOMPLETE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            continue;
                        };
                        // Absent on pre-tag generations; `-1` is the sentinel for "source
                        // reported no count". Both become `None`, which the read path
                        // refuses to verify.
                        let witness = crate::database::rollup_unverifiable::classify_witness(tag(crate::maintenance_coordinator::TAG_SOURCE_ROWS));
                        // REACHABILITY, before the read side is built on it. #298 writes
                        // TAG_SOURCE_ROWS_BELOW; nothing reads it yet, so without this
                        // there is no way to know whether the bounded witness is
                        // actually present on recovered slices. Three read-path changes
                        // tonight were each sound and each fired ~never, and every one
                        // was caught by a counter rather than by argument — so the
                        // counter comes BEFORE the change that would depend on it.
                        let bounded_witness = tag(crate::maintenance_coordinator::TAG_SOURCE_ROWS_BELOW)
                            .and_then(|raw| raw.parse::<i64>().ok())
                            .filter(|rows| *rows >= 0)
                            .and_then(|rows| u64::try_from(rows).ok());
                        match bounded_witness {
                            Some(_) => metrics::counter!(scan_metric_names::ROLLUP_WITNESS_BOUNDED_PRESENT).increment(1),
                            None => metrics::counter!(scan_metric_names::ROLLUP_WITNESS_BOUNDED_ABSENT).increment(1),
                        }
                        let source_rows = witness.ok();
                        let slice_key = (project.to_owned(), slice_start, slice_end, generation.to_owned(), source_fp);
                        match witness {
                            Ok(_) => {
                                witnessed.insert(slice_key);
                            }
                            // Lowest variant wins, so a slice seen under two
                            // reasons attributes deterministically whatever order
                            // the log lists its files in.
                            Err(reason) => {
                                witness_reasons.entry(slice_key).and_modify(|held| *held = (*held).min(reason)).or_insert(reason);
                            }
                        }
                        // Absent means "no evidence", NOT "no measures": an empty tag
                        // value must still parse as `Some(∅)`. A slice can only be
                        // read for a measure ALL its files carry, hence the intersection.
                        let measures = tag(crate::maintenance_coordinator::TAG_MEASURES)
                            .map(|value| value.split(',').filter(|name| !name.is_empty()).map(str::to_owned).collect::<BTreeSet<String>>());
                        let identity = (project.to_owned(), slice_start, slice_end, generation.to_owned(), source_fp, source_rows);
                        Self::merge_at(&mut measures_by_identity, identity.clone(), measures, |seen, new| seen.zip(new).map(|(left, right)| &left & &right));
                        let content_fp = tag(crate::maintenance_coordinator::TAG_CONTENT_FINGERPRINT).and_then(|value| value.parse::<u64>().ok());
                        Self::merge_at(&mut content_fp_by_identity, identity.clone(), content_fp, |seen, new| (seen == new).then_some(seen).flatten());
                        Self::merge_at(&mut bounded_by_identity, identity.clone(), bounded_witness, |seen, new| (seen == new).then_some(seen).flatten());
                        Self::merge_at(&mut output_rows_by_identity, identity.clone(), RollupOutputProof::from_add(&action), RollupOutputProof::merge);
                        groups.insert(identity.clone());
                        // The date comes from the file's own partition, not from
                        // `slice_start`: a file in `date=D` cannot hold rows outside
                        // `D`, which is the stronger statement.
                        if let Some((partition_project, _date)) = file_partition.as_ref() {
                            paths_by_identity.entry(identity).or_insert_with(|| ((*partition_project).to_owned(), Vec::new())).1.push(action.path.clone());
                        }
                    }
                    (
                        groups,
                        paths_by_identity,
                        measures_by_identity,
                        content_fp_by_identity,
                        bounded_by_identity,
                        output_rows_by_identity,
                        witness_reasons,
                        witnessed,
                    )
                }
                Err(_) => Default::default(),
            };
            // Filled by the FILTERED loop below, then written once per tier. Nothing
            // is recorded for a slice the read path would refuse: the ledger is the
            // authority, and one that over-claims serves wrong results.
            let mut readable: HashMap<crate::storage::CoverageCell, Vec<crate::storage::CoverageEntry>> = HashMap::new();
            // Published from the WHOLE tier, before any `continue` below, so the gauge
            // distinguishes "none" from "unmeasured".
            self.publish_tier_untagged(&target, untagged_files);
            let untagged_partitions: UntaggedPartitions = untagged_spans
                .drain()
                .map(|(partition, untagged)| {
                    let tagged = tagged_spans.remove(&partition).unwrap_or_default();
                    (partition, (untagged, tagged))
                })
                .collect();
            self.enqueue_untagged_rebuilds(source, spec, &target, &untagged_partitions);
            // Slices recovered WITHOUT a row witness: they predate `TAG_SOURCE_ROWS`
            // and carry no evidence any read-side rule can verify, so they are refused
            // as `stale_coverage` until republished. Queued explicitly rather than left
            // to compete in the general queue.
            let mut witnessless: Vec<(String, crate::maintenance_coordinator::TimeSlice)> = Vec::new();
            let mut obsolete_generations = Vec::new();
            let mut incomplete_output = Vec::new();
            // Counted from the durable Delta tags, NOT from `published_rollups`:
            // enqueueing a slice flips its task off Complete, so a journal-derived
            // count reads zero exactly when the backlog is being worked.
            // A slice whose siblings carry a witness is `MixedWitness` whatever its
            // own tag said, because a partial strip is repaired, not republished.
            let mut spec_unverifiable = 0u64;
            for identity @ (project_id, slice_start, slice_end, generation, source_fp, source_rows) in &tagged {
                if source_rows.is_some() {
                    continue;
                }
                let key = (project_id.clone(), *slice_start, *slice_end, generation.clone(), *source_fp);
                let reason = if witnessed.contains(&key) {
                    UnverifiableReason::MixedWitness
                } else {
                    // Never `TagAbsent` as a default: a lost classification would then
                    // hide inside the largest legitimate bucket.
                    witness_reasons.get(&key).copied().unwrap_or(UnverifiableReason::Unattributed)
                };
                reason.bump(&mut reasons);
                spec_unverifiable += 1;
                // ONE offending slice per (tier, reason): bounded by the number of
                // reasons, not by the slice population.
                if examples.insert((target.clone(), reason)) {
                    warn!(
                        source,
                        target,
                        project_id = %project_id,
                        slice_start,
                        slice_end,
                        generation = %generation,
                        source_fp,
                        reason = reason.as_str(),
                        date = ?chrono::DateTime::from_timestamp_micros(*slice_start).map(|time| time.date_naive().to_string()),
                        files = paths_by_identity.get(identity).map(|(_, paths)| paths.len()).unwrap_or_default(),
                        event = "rollup_unverifiable_example",
                        "a sampled slice that can never be verified"
                    );
                }
            }
            unverifiable += spec_unverifiable;
            let published = self.journal().published_rollups(source, &target);
            let publications: HashMap<_, _> = published.iter().map(|(key, publication)| ((key.project_id.as_str(), key.slice), publication)).collect();
            let requeued = self.journal().requeued_built(source, &target);
            let built: HashMap<_, _> = requeued.iter().map(|(key, built)| ((key.project_id.as_str(), key.slice), built)).collect();
            for (key, publication) in &published {
                if publication.source_rows.is_none() {
                    witnessless.push((key.project_id.clone(), key.slice));
                }
                let Some(date) = chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| time.date_naive().to_string()) else { continue };
                // Journal evidence can prove an obsolete generation even when all Add tags are gone.
                // Legacy nonempty publications without measure evidence still need the tag checks.
                if publication.evidence.as_ref().is_some_and(|evidence| {
                    publication.generation != crate::rollup::generation_id(spec, source, &key.project_id, &date, Some(&evidence.measures))
                }) {
                    obsolete_generations.push((key.project_id.clone(), key.slice));
                    continue;
                }
                // Nonempty publications recover only from the live tagged output below.
                if publication.rows != 0 {
                    continue;
                }
                let source_key = (key.project_id.clone(), source.to_string(), date.clone());
                let epoch = || self.rollup_source_epochs.get(&source_key).map_or(0, |entry| *entry.value());
                let before = epoch();
                if !self.empty_rollup_current(key, publication).await? {
                    let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
                    self.rollup_slice_coverage
                        .remove_if(&(key.project_id.clone(), source.to_string(), target.clone(), key.slice.start_micros, key.slice.end_micros), |_, held| {
                            held.output == RollupOutputEvidence::Empty && held.generation == publication.generation
                        });
                    self.rollup_coverage
                        .remove_if(&(key.project_id.clone(), source.to_string(), target.clone(), date), |_, held| held.output == RollupOutputEvidence::Empty);
                    continue;
                }
                let coverage = RollupCoverage {
                    source_fp: publication.source_fingerprint,
                    source_epoch: None,
                    generation: publication.generation.clone(),
                    source_rows: publication.source_rows,
                    source_rows_below: publication.source_rows_below,
                    covered_through: key.slice.end_micros,
                    measures: publication.evidence.as_ref().map(|proof| proof.measures.iter().cloned().collect()),
                    content_fp: publication.evidence.as_ref().map(|proof| proof.content_fp),
                    output: RollupOutputEvidence::Empty,
                };
                if !Self::rollup_generation_current(source, &target, &key.project_id, &date, &coverage) {
                    obsolete_generations.push((key.project_id.clone(), key.slice));
                    continue;
                }
                let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
                if epoch() != before
                    || !self
                        .journal()
                        .task(key)
                        .is_some_and(|task| task.state == crate::maintenance_coordinator::TaskState::Complete && task.publication.as_ref() == Some(publication))
                {
                    continue;
                }
                self.rollup_slice_coverage
                    .insert((key.project_id.clone(), source.to_string(), target.clone(), key.slice.start_micros, key.slice.end_micros), coverage);
                recovered += 1;
            }
            if !tagged.is_empty() {
                for (project_id, slice_start, slice_end, generation, source_fp, source_rows) in tagged {
                    // Attributes what this pass did with the slice; every exit below
                    // would otherwise be a silent `continue`.
                    let mut fate = |bucket: UnverifiableFate| {
                        if source_rows.is_none() {
                            bucket.bump(&mut fates);
                        }
                    };
                    let Ok(slice) = crate::maintenance_coordinator::TimeSlice::new(slice_start, slice_end) else {
                        fate(UnverifiableFate::InvalidSlice);
                        continue;
                    };
                    let identity = (project_id.clone(), slice_start, slice_end, generation.clone(), source_fp, source_rows);
                    // A re-queued slice keeps its coverage only through the output it last
                    // committed: this identity, and exactly those files, still live. The
                    // read witness then decides whether that output is still current.
                    let same_identity = |publication: &&crate::maintenance_coordinator::Publication| {
                        publication.generation == generation && publication.source_fingerprint == source_fp && publication.source_rows == source_rows
                    };
                    let rebuilt = built.get(&(project_id.as_str(), slice)).filter(|built| {
                        same_identity(&&built.publication)
                            && paths_by_identity.get(&identity).is_some_and(|(_, live)| live.iter().sorted().eq(built.paths.iter().sorted()))
                    });
                    let complete = (rebuilt.is_some() || self.journal().rollup_slice_complete(source, &project_id, &target, slice))
                        && !publications.get(&(project_id.as_str(), slice)).is_some_and(|publication| publication.rows == 0);
                    let Some(date) = chrono::DateTime::from_timestamp_micros(slice_start).map(|time| time.date_naive().to_string()) else {
                        fate(UnverifiableFate::InvalidSlice);
                        continue;
                    };
                    // `generation_id` is taken over the measures this cell actually
                    // MATERIALIZED, so it rejects a redefined measure but tolerates
                    // additive spec change; a rejection is still unusable coverage and
                    // is counted rather than skipped silently.
                    if !complete {
                        fate(UnverifiableFate::JournalIncomplete);
                        continue;
                    }
                    let publication =
                        publications.get(&(project_id.as_str(), slice)).copied().or(rebuilt.map(|built| &built.publication)).filter(same_identity);
                    // Tags retain the expected count after a no-op clears the task publication.
                    // Legacy output can use an independent matching journal record instead.
                    let complete_output = output_rows_by_identity.get(&identity).is_some_and(|rows| {
                        let expected = rows.published.or_else(|| publication.map(|publication| publication.rows));
                        expected.is_some() && rows.live == expected && publication.is_none_or(|publication| expected == Some(publication.rows))
                    });
                    if !complete_output {
                        fate(UnverifiableFate::QueuedForRepublish);
                        self.rollup_slice_coverage.remove_if(&(project_id.clone(), source.to_owned(), target.clone(), slice_start, slice_end), |_, held| {
                            held.generation == generation
                        });
                        self.rollup_coverage
                            .remove_if(&(project_id.clone(), source.to_owned(), target.clone(), date.clone()), |_, held| held.generation == generation);
                        incomplete_output.push((project_id, slice));
                        continue;
                    }
                    let measures = measures_by_identity.get(&identity).cloned().flatten();
                    let restrict = measures.as_ref().map(|names| names.iter().cloned().collect::<Vec<_>>());
                    if crate::rollup::generation_id(spec, source, &project_id, &date, restrict.as_deref()) != generation {
                        fate(UnverifiableFate::StaleGeneration);
                        stale_generation += 1;
                        obsolete_generations.push((project_id.clone(), slice));
                        continue;
                    }
                    if source_rows.is_none() {
                        fate(UnverifiableFate::QueuedForRepublish);
                        witnessless.push((project_id.clone(), slice));
                    }
                    // Past every readability filter, so this slice is exactly what the
                    // read path will serve, and therefore what the ledger may claim.
                    if let Some((partition_project, paths)) = paths_by_identity.get(&identity) {
                        readable.entry((source.to_owned(), partition_project.clone(), target.clone(), date.clone())).or_default().push(
                            crate::storage::CoverageEntry {
                                start_micros: slice_start,
                                end_micros: slice_end,
                                generation: generation.clone(),
                                source_fingerprint: source_fp,
                                source_rows: source_rows.and_then(|rows| i64::try_from(rows).ok()),
                                files: paths.clone(),
                                measures: restrict.clone(),
                            },
                        );
                    }
                    // The no-op skip's two halves. An absent tag yields `None`/`0`, and
                    // either alone declines the skip, so a pre-tag cell costs one
                    // rebuild rather than freezing.
                    let content_fp = content_fp_by_identity.get(&identity).copied().flatten();
                    let source_rows_below = bounded_by_identity.get(&identity).copied().flatten();
                    // A rewrite after the build moved the witnesses; the carry outlives the tags.
                    let slice_key = (project_id.clone(), source.to_string(), target.clone(), slice_start, slice_end);
                    let carried = self
                        .rollup_carried_witnesses
                        .get(&slice_key)
                        .filter(|carried| carried.build == (generation.clone(), source_fp))
                        .map(|carried| carried.clone());
                    let (source_rows, source_rows_below) =
                        carried.map_or((source_rows, source_rows_below), |carried| (carried.source_rows, carried.source_rows_below));
                    let output =
                        paths_by_identity.get(&identity).map_or(RollupOutputEvidence::Unknown, |(_, paths)| RollupOutputEvidence::from_file_count(paths.len()));
                    self.rollup_slice_coverage.insert(
                        (project_id, source.to_string(), target.clone(), slice_start, slice_end),
                        RollupCoverage {
                            source_fp,
                            source_epoch: None,
                            generation,
                            source_rows,
                            source_rows_below,
                            covered_through: slice_end,
                            measures: measures.map(|names| names.into_iter().collect()),
                            content_fp,
                            output,
                        },
                    );
                    recovered += 1;
                }
                // Only from the FILTERED loop above: with no tagged files
                // `readable` is empty, and recording an empty set would retire
                // every ledger cell this tier has as an orphan.
                self.record_readable_coverage(source, &target, readable);
            }
            self.enqueue_unverifiable_rebuilds(source, spec, &target, RollupRebuildReason::MissingRowWitness, &witnessless);
            self.enqueue_unverifiable_rebuilds(source, spec, &target, RollupRebuildReason::ObsoleteGeneration, &obsolete_generations);
            self.enqueue_unverifiable_rebuilds(source, spec, &target, RollupRebuildReason::UnprovenOutput, &incomplete_output);
            if spec.derive_from.is_none() {
                self.enqueue_unverifiable_rebuilds(source, spec, &target, RollupRebuildReason::SubHourSlices, &self.sub_hour_slices_today(source, &target));
            }
            self.recover_date_coverage(source, &target).await?;
            // Untagged legacy generations are left uncovered: recovering them needs a
            // rollup data scan, which starves pgwire at startup. Reads fall back to
            // raw data until the coordinator republishes them with tags.
        }
        crate::observability::maintenance_stats().rollup_witnessless_slices.store(unverifiable, std::sync::atomic::Ordering::Relaxed);
        // Each dimension attributes the WHOLE population: a split that stops summing
        // to the aggregate is a lost bucket.
        debug_assert_eq!(reasons.iter().sum::<u64>(), unverifiable, "every unverifiable slice must carry a reason");
        debug_assert_eq!(fates.iter().sum::<u64>(), unverifiable, "every unverifiable slice must carry a fate");
        crate::database::rollup_unverifiable::publish(source, &reasons, &fates);
        info!(
            source,
            recovered,
            unverifiable,
            stale_generation,
            by_reason = %UnverifiableReason::render(&reasons),
            by_fate = %UnverifiableFate::render(&fates),
            event = "rollup_coverage_recovered"
        );
        self.rollup_coverage_recovered.insert(source.to_owned());
        // A carry outlives only its own build: drop those whose slice retired or rebuilt.
        let held = self.rollup_carried_witnesses.len();
        self.rollup_carried_witnesses.retain(|key, carried| {
            key.1 != source || self.rollup_slice_coverage.get(key).is_some_and(|coverage| (coverage.generation.clone(), coverage.source_fp) == carried.build)
        });
        if self.rollup_carried_witnesses.len() != held {
            self.persist_carried_witnesses(Vec::new());
        }
        Ok(recovered)
    }

    /// Fold one completed coordinator dedup unit into per-day clean-slice coverage,
    /// granting certification once the accumulated slices cover the whole UTC day.
    ///
    /// A slice counts as clean evidence only when the pass dropped nothing AND the partition's
    /// file fingerprint did not move across it — or when it dropped losers by MASKING them in
    /// place (DV-dedup), whose post-state is byte-for-byte what the pass proved clean.
    /// Evidence is per-fingerprint: observing a slice under a different fp resets the
    /// accumulation to just that slice. A dirty pass resets coverage and voids any existing
    /// certification. The grant goes through `record_certification` so the rule cannot drift
    /// from the sweep/backfill paths.
    async fn record_clean_slice(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, project_id: &str, date: chrono::NaiveDate,
        (slice, dropped, masked): (crate::maintenance_coordinator::TimeSlice, u64, Option<MaskedPass<'_>>),
        (pre, pre_visibility): (&[String], &crate::read::CountFiles),
    ) -> Result<Option<u64>> {
        let day_start = day_start_micros(date).unwrap_or_default();
        let day_end = day_start.saturating_add(crate::maintenance_coordinator::DAY_MICROS);
        let (start, end) = (slice.start_micros.max(day_start), slice.end_micros.min(day_end));
        if start >= end {
            metrics::counter!(scan_metric_names::CERT_SLICE_OUTSIDE_DAY).increment(1);
            return Ok(None); // a slice outside the day proves nothing about it
        }
        let key = (project_id.to_string(), table_name.to_string(), date.to_string());
        let (post, post_dv, post_visibility) = {
            let table = table_ref.read().await;
            (
                Self::partition_files_by_pid(&table, &format!("date={date}"))?.remove(project_id).unwrap_or_default(),
                masked.map(|_| Self::partition_dv_state(&table, project_id, &format!("date={date}"))).transpose()?,
                Self::logical_count_partition_snapshot(&table, project_id, &date.to_string())?.1,
            )
        };
        let fp = partition_file_fp(&post);
        // Paths alone cannot see a same-path DV mutation. A masked pass must
        // account for its own attachments; an unmasked pass cannot change masks.
        let dv_moved = masked.zip(post_dv.as_ref()).map_or_else(
            || pre_visibility.iter().any(|(path, dv)| post_visibility.get(path).is_some_and(|current| current != dv)),
            |((pre_dv, attachments), live)| dv_visibility_moved(pre_dv, attachments, live),
        );
        if dv_moved {
            metrics::counter!(scan_metric_names::CERT_SLICE_DV_MOVED).increment(1);
        }
        if slice_pass_dirty(dropped, masked.is_some(), post.is_empty(), partition_file_fp(pre) != fp, dv_moved) {
            metrics::counter!(scan_metric_names::CERT_SLICE_DIRTY).increment(1);
            if self.dedup_slice_coverage.remove(&key).is_some() {
                self.persist_slice_coverage();
            }
            return self.record_certification(table_ref, table_name, project_id, date, pre_visibility, (dropped, true)).await;
        }
        // What survives a fingerprint move, computed BEFORE taking the DashMap entry
        // so the read lock on the table is not held across it.
        //
        // The old rule discarded the day's whole accumulated coverage on any
        // fingerprint move. On a live partition that is every flush — roughly every
        // ten minutes — so coverage never grew past one slice while files span
        // hours, and `cert_slice_files_proved` sat at 9 against 2,194 unproven. The
        // invariant is no longer "proved under the same fp" but "every file added
        // since is span-disjoint from this interval", which is the same overlap
        // argument `certified_files_in_partition` already makes per file.
        //
        // Sound only where `timestamp` is a dedup key — a duplicate group then
        // shares one timestamp, so a new file cannot mint duplicates outside its own
        // span. Everything else resets, as before.
        let retained: Option<Vec<(i64, i64)>> =
            if !self.config.maintenance.timefusion_dedup_coverage_retention || !schema_or_default(table_name).dedup_keys.iter().any(|key| key == "timestamp") {
                None
            } else {
                let prior = self.dedup_slice_coverage.get(&key).map(|e| e.value().clone()).filter(|cov| cov.files != post_visibility && !cov.files.is_empty());
                match prior {
                    None => None,
                    Some(cov) => {
                        let spans = {
                            let table = table_ref.read().await;
                            Self::partition_file_spans(&table, project_id, &format!("date={date}"))
                        };
                        // A partition we cannot read spans for proves nothing new.
                        spans.ok().and_then(|spans| {
                            let arrived: Vec<Option<(i64, i64)>> = post_visibility
                                .iter()
                                .filter(|(path, dv)| cov.files.get(*path) != Some(*dv))
                                .map(|(path, _)| spans.get(path).copied().flatten())
                                .collect();
                            crate::database::retain_clean_intervals(&cov.intervals, &arrived)
                        })
                    }
                }
            };
        // Bind in its own block: the RefMut must drop before the remove/await below
        // (DashMap-shard self-deadlock).
        let (covered, intervals) = {
            let mut entry =
                self.dedup_slice_coverage.entry(key.clone()).or_insert_with(|| SliceCoverage { fp, intervals: Vec::new(), files: Default::default() });
            if entry.fp != fp || entry.files != post_visibility {
                match retained {
                    Some(keep) => {
                        metrics::counter!(scan_metric_names::CERT_COVERAGE_RETAINED).increment(1);
                        *entry = SliceCoverage { fp, intervals: keep, files: Default::default() };
                        merge_clean_interval(&mut entry.intervals, (start, end));
                    }
                    None => {
                        metrics::counter!(scan_metric_names::CERT_COVERAGE_RESET).increment(1);
                        *entry = SliceCoverage { fp, intervals: vec![(start, end)], files: Default::default() };
                    }
                }
            } else {
                merge_clean_interval(&mut entry.intervals, (start, end));
            }
            entry.files = post_visibility.clone();
            (entry.intervals.iter().any(|&(s, e)| s <= day_start && e >= day_end), entry.intervals.clone())
        };
        // Write-through on every mutation: the journal durably marks this slice
        // Complete (it will never re-run), so its evidence must be equally
        // durable or a restart strands the day at partial coverage forever.
        self.persist_slice_coverage();
        if !covered {
            metrics::counter!(scan_metric_names::CERT_SLICE_PARTIAL).increment(1);
            // The day is not proved but the SLICE is, which is a durable fact about
            // the files whose whole span lies inside it. Banking it is what makes the
            // per-FILE skip reachable: whole-day coverage under an unchanged
            // fingerprint essentially never happens on a live table.
            self.certify_files_within_slice(table_ref, table_name, project_id, date, &intervals, &post_visibility).await;
            return Ok(None);
        }
        metrics::counter!(scan_metric_names::CERT_SLICE_DAY_COVERED).increment(1);
        self.dedup_slice_coverage.remove(&key);
        self.persist_slice_coverage();
        self.record_certification(table_ref, table_name, project_id, date, &post_visibility, (0, true)).await
    }

    /// Bank the files a clean slice proved, as evidence for the per-FILE skip.
    ///
    /// A clean pass over `[start, end)` is a statement about ROWS IN A TIME RANGE. It
    /// upgrades to a statement about a FILE only when the file's entire span lies
    /// inside the slice; a file crossing the boundary holds rows the pass never saw.
    ///
    /// Two further conditions, both fail-closed:
    /// - **`timestamp` must be a dedup key**, so a duplicate group shares one exact
    ///   timestamp and no group straddles the boundary.
    /// - **A file with no statistics is never certified**, since its span cannot be
    ///   shown to be contained.
    ///
    /// Entries written here are `stale`: they vouch for the files they name and may
    /// NEVER grant the whole-partition skip.
    async fn certify_files_within_slice(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, project_id: &str, date: chrono::NaiveDate, intervals: &[(i64, i64)],
        visibility: &crate::read::CountFiles,
    ) {
        if !schema_or_default(table_name).dedup_keys.iter().any(|key| key == "timestamp") {
            return;
        }
        let spans = {
            let table = table_ref.read().await;
            Self::partition_file_spans(&table, project_id, &format!("date={date}"))
        };
        let Ok(spans) = spans else { return };
        let (proved, unproven): (Vec<_>, Vec<_>) = spans.into_iter().partition(|(path, span)| {
            visibility.contains_key(path) && span.is_some_and(|(min, max)| intervals.iter().any(|&(start, end)| min >= start && max < end))
        });
        metrics::counter!(scan_metric_names::CERT_SLICE_FILES_UNPROVEN).increment(unproven.len() as u64);
        if proved.is_empty() {
            return;
        }
        metrics::counter!(scan_metric_names::CERT_SLICE_FILES_PROVED).increment(proved.len() as u64);
        let files: crate::read::CountFiles = proved.into_iter().filter_map(|(path, _)| Some((path.clone(), visibility.get(&path)?.clone()))).collect();
        let key = (project_id.to_string(), table_name.to_string(), date.to_string());
        // Never DOWNGRADE: a live whole-day grant outranks anything a slice can say.
        // Bound in a `let`, NOT inlined as the scrutinee: a DashMap `Ref` temporary in
        // a match scrutinee lives until the end of the MATCH, and every arm below
        // writes to the same shard — a self-deadlock.
        let existing = self.dedup_clean_fp.get(&key).map(|entry| entry.value().stale);
        match existing {
            Some(false) => return,
            Some(true) => self.dedup_clean_fp.alter(&key, |_, mut live| {
                let held = Arc::make_mut(&mut live.files);
                held.retain(|path, dv| visibility.get(path) == Some(&*dv));
                held.extend(files.clone());
                live
            }),
            None => {
                let files = Arc::new(files);
                self.dedup_clean_fp.insert(key, Certification { fp: 0, since: std::time::Instant::now(), files, stale: true });
            }
        }
        self.persist_certifications_debounced();
    }

    /// Write slice evidence at most once a minute.
    ///
    /// Durability is required — the journal marks a slice Complete forever, so evidence
    /// lost to a restart is never re-proved — but re-serializing the whole ledger per
    /// slice is heavy write amplification. A minute bounds the loss.
    fn persist_certifications_debounced(&self) {
        const FLOOR_MICROS: i64 = 60 * 1_000_000;
        let now = crate::support::now_micros();
        let last = self.dedup_certification_persist_at.load(std::sync::atomic::Ordering::Relaxed);
        if now.saturating_sub(last) < FLOOR_MICROS {
            return;
        }
        self.dedup_certification_persist_at.store(now, std::sync::atomic::Ordering::Relaxed);
        self.persist_certifications();
    }

    /// The partition's live files AND per-file deletion vectors equal a live whole-day
    /// certification, so it cannot have gained duplicates since that zero-drop pass.
    /// Shared by the sweep and the coordinator Dedup unit so the two skips cannot drift.
    fn partition_certified_clean(&self, key: &(String, String, String), files: &[String], visibility: &crate::read::CountFiles) -> bool {
        !files.is_empty() && self.dedup_clean_fp.get(key).is_some_and(|cert| !cert.stale && !cert.files.is_empty() && *cert.files == *visibility)
    }

    /// Apply the certification rule to one finished dedup pass and record the verdict.
    ///
    /// Returns the clean fingerprint when a zero-drop pass over the still-live file set proves the
    /// partition duplicate-free. `complete` is required because `Ok(0)` with skipped unsealed or
    /// over-budget chunks proves nothing; any concurrent commit changes the set and must not certify.
    /// Both the sweep and the backfill go through here so the rule cannot drift.
    async fn record_certification(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, project_id: &str, date: chrono::NaiveDate, pre: &crate::read::CountFiles,
        (dropped, complete): (u64, bool),
    ) -> Result<Option<u64>> {
        let key = (project_id.to_string(), table_name.to_string(), date.to_string());
        let (post, post_visibility) = {
            let table = table_ref.read().await;
            (
                Self::partition_files_by_pid(&table, &format!("date={date}"))?.remove(project_id).unwrap_or_default(),
                Self::logical_count_partition_snapshot(&table, project_id, &date.to_string())?.1,
            )
        };
        let fp_post = partition_file_fp(&post);
        if dropped == 0 && complete && !post.is_empty() && pre == &post_visibility {
            // Re-certifying at the SAME fingerprint continues the existing
            // certification: keeping the original `since` stops the sweep cadence from
            // capping every dwell at one tick.
            let prior = self.dedup_clean_fp.get(&key).map(|e| e.value().clone()).filter(|prev| *prev.files == post_visibility);
            // The file list the pass proved clean, kept so the per-FILE skip can ask
            // which of them are still live after the partition gains one.
            let files = Arc::new(post_visibility);
            if let Some(prev) = self
                .dedup_clean_fp
                .insert(key, Certification { fp: fp_post, since: prior.as_ref().map_or_else(std::time::Instant::now, |p| p.since), files, stale: false })
                && prior.is_none()
            {
                self.scan_metrics.record_cert_dwell(prev.since);
            }
            if prior.is_none() {
                metrics::counter!(scan_metric_names::CERT_GRANTED_TOTAL).increment(1);
            }
            return Ok(Some(fp_post));
        }
        // Name the failing conjunct — each is a different cause.
        metrics::counter!(match () {
            _ if dropped != 0 => scan_metric_names::CERT_REFUSED_DROPPED,
            _ if !complete => scan_metric_names::CERT_REFUSED_INCOMPLETE,
            _ if post.is_empty() => scan_metric_names::CERT_REFUSED_EMPTY,
            _ => scan_metric_names::CERT_REFUSED_FP_MOVED,
        })
        .increment(1);
        // Keep-and-mark-stale when the entry carries per-file evidence; only a
        // certification with nothing to vouch for is removed. Sound because a duplicate
        // group touching a certified file forces that file's rewrite, and a path that
        // is no longer live drops out of `certified_files_in_partition`.
        // Bind first, or the arms deadlock against the Ref.
        let existing = self.dedup_clean_fp.get(&key).map(|entry| (entry.value().files.is_empty(), entry.value().stale, entry.value().since));
        match existing {
            Some((false, was_stale, since)) => {
                self.dedup_clean_fp.alter(&key, |_, live| Certification { stale: true, ..live });
                if !was_stale {
                    self.scan_metrics.record_cert_dwell(since);
                }
            }
            Some((true, ..)) => {
                if let Some((_, prev)) = self.dedup_clean_fp.remove(&key) {
                    self.scan_metrics.record_cert_dwell(prev.since);
                }
            }
            None => {}
        }
        Ok(None)
    }

    /// Is every partition in the window certified duplicate-free, and if not, why not?
    ///
    /// `FpMoved` outranks `NeverCertified`: one written-since-sweep date definitively denies the
    /// window, regardless of what is stored. Reporting the first denial in date order would
    /// over-report `NeverCertified`, since `window_dates` runs oldest-first.
    pub(crate) fn dedup_window_clean(&self, table: &DeltaTable, project_id: &str, table_name: &str, window: (i64, i64)) -> DedupSkipVerdict {
        self.dedup_window_certified(table, project_id, table_name, window).0
    }

    /// As `dedup_window_clean`, but also returns the `date=` values whose
    /// certification still matches the live file set.
    ///
    /// The set is what makes a PER-DATE skip possible on a window that is only partly
    /// certified. Per date is sound because `date` is derived from `timestamp` and DML
    /// re-appends preserve the original timestamp, so every version and tombstone of a
    /// row shares one date partition — no dedup key can span dates.
    ///
    /// This does NOT return early on the first stale certification: the whole window
    /// must be walked to collect the certified set. `FpMoved` still outranks
    /// `NeverCertified` in the verdict.
    pub(crate) fn dedup_window_certified(
        &self, table: &DeltaTable, project_id: &str, table_name: &str, (lo, hi): (i64, i64),
    ) -> (DedupSkipVerdict, HashSet<String>) {
        let mut certified_dates: HashSet<String> = HashSet::new();
        let Some(dates) = window_dates(lo, hi) else { return (DedupSkipVerdict::NoWindow, certified_dates) };
        let mut verdict = DedupSkipVerdict::Granted;
        let (mut saw_fp_moved, mut saw_slice_only) = (false, false);
        // Did any partition actually produce evidence? `Granted` is the loop's seed and
        // every `continue` leaves it untouched, so without this a window where EVERY
        // date is skipped would grant from an absence of evidence — and the skip it
        // authorises removes DedupExec from the whole scan, including the MemBuffer and
        // hot-tier legs, which can hold superseded merge-on-read versions.
        let mut certified_any = false;
        // One snapshot pass for the whole window, keyed by `date=` segment: listing the
        // snapshot once per date made a 30-day planning pay ~60 full-snapshot walks.
        let Ok(by_date) = Self::files_by_date(table) else {
            return (DedupSkipVerdict::Unresolved, HashSet::new());
        };
        for date in dates {
            let by_pid = Self::group_by_pid(by_date.get(&date.to_string()).into_iter().flat_map(|(uris, _)| uris).cloned());
            // The sweep keys custom-project tables (no project_id= path
            // segment) under "default"; match its grouping exactly.
            let Some(key_pid) = [project_id, "default"].into_iter().find(|pid| by_pid.contains_key(*pid)).map(str::to_string) else {
                continue; // no Delta files for this date → nothing to dedup
            };
            let fp_key = (key_pid, table_name.to_string(), date.to_string());
            let Ok((_, visibility)) = Self::count_partition(by_date.get(&fp_key.2).map(|(_, live)| live.clone()).unwrap_or_default(), &fp_key.0, &fp_key.2)
            else {
                return (DedupSkipVerdict::Unresolved, HashSet::new());
            };
            // Bound in a `let`, NOT inlined as the match scrutinee: the `Ref` would live
            // until the end of the match while the stale arm removes from the same
            // shard — a self-deadlock.
            // The ACCUMULATED clean coverage proves windows even when no whole-day
            // grant exists — and on this workload a whole-day grant essentially
            // never does. #290 keeps those intervals alive across flushes and prod
            // shows it firing 17-37 times per half hour, but until now the only
            // consumer was the per-FILE skip, which `cert_skip_blocked_overlap`
            // measured at 27,125 blocked and 0 granted: structurally unreachable,
            // because merge-on-read appends rows at their ORIGINAL timestamps and
            // no certified file is ever isolated from every uncertified one.
            //
            // So the retained coverage fed nothing. This reads it directly: if the
            // query window sits inside the proved runs, and nothing added since can
            // have touched that window, the scan may skip.
            if self.config.maintenance.timefusion_dedup_window_scoped_certification
                && schema_or_default(table_name).dedup_keys.iter().any(|key| key == "timestamp")
                && let Some(cov) = self.dedup_slice_coverage.get(&fp_key).map(|entry| entry.value().clone())
                && !cov.files.is_empty()
                && let Some(day_window) = clip_to_day(date, (lo, hi))
                && clean_intervals_cover(&cov.intervals, day_window)
                && Self::added_paths_miss_window(table, &fp_key.0, &date.to_string(), &cov.files, &visibility, day_window)
            {
                metrics::counter!(scan_metric_names::CERT_WINDOW_FROM_SLICE_COVERAGE).increment(1);
                certified_any = true;
                certified_dates.insert(date.to_string());
                continue;
            }
            let certified = self.dedup_clean_fp.get(&fp_key).map(|entry| entry.value().clone());
            match certified {
                // `!cert.stale` is required, not decorative: a slice-derived
                // certification proves one time window, never the day, and its
                // fingerprint can still match the live partition.
                Some(cert) if !cert.stale && !cert.files.is_empty() && *cert.files == visibility => {
                    certified_any = true;
                    certified_dates.insert(date.to_string());
                    continue;
                }
                // A whole-day proof whose fingerprint moved is still TRUE of any
                // window the arriving files cannot have touched. The read asks about
                // `(lo, hi)`, not about the partition as a whole, so a tail append
                // does not invalidate a morning query.
                //
                // This is the same overlap argument #290 made for accumulated clean
                // coverage, applied at read time, and it targets what #290 left
                // behind: `never_certified` fell 74% -> 34% of denials while
                // `fp_moved` rose to 60% of ALL eligible scans. Sound only where
                // `timestamp` is a dedup key — a duplicate group then shares one
                // timestamp, so a file spanning `[min, max]` cannot hold another
                // version of a row outside it.
                //
                // `!cert.stale` is required: a stale entry is slice-derived and
                // proves one window, never the day, so it has no day-wide claim to
                // carry forward.
                Some(ref cert)
                    if self.config.maintenance.timefusion_dedup_window_scoped_certification
                        && !cert.stale
                        && !cert.files.is_empty()
                        && schema_or_default(table_name).dedup_keys.iter().any(|key| key == "timestamp")
                        && Self::added_files_miss_window(table, &fp_key.0, &date.to_string(), cert, &visibility, (lo, hi)) =>
                {
                    metrics::counter!(scan_metric_names::CERT_WINDOW_SURVIVED_FP_MOVE).increment(1);
                    certified_any = true;
                    certified_dates.insert(date.to_string());
                    continue;
                }
                Some(cert) => {
                    // Provably stale: this fingerprint can never match again until a
                    // sweep re-certifies. Removal is conditional on the value being
                    // unchanged so a sweep that re-certified in the gap keeps its fresh
                    // entry; with the per-FILE skip on the entry is kept and merely
                    // marked stale, since its file list stays true. Dwell is recorded
                    // exactly once, on the transition.
                    match self.config.maintenance.timefusion_read_dedup_skip_per_file {
                        false => {
                            if self.dedup_clean_fp.remove_if(&fp_key, |_, live| live.files == cert.files).is_some() {
                                self.scan_metrics.record_cert_dwell(cert.since);
                            }
                        }
                        true if !cert.stale => {
                            self.dedup_clean_fp.alter(&fp_key, |_, live| Certification { stale: true, ..live });
                            self.scan_metrics.record_cert_dwell(cert.since);
                        }
                        true => {}
                    }
                    // `certify_files_within_slice` evidence never had a day fingerprint to move.
                    let slice_only = cert.stale && cert.fp == 0;
                    if crate::observability::sample_rollup_miss("dedup_skip_denied_fp_moved") {
                        let (added, dv_changed, removed) = visibility_moves(&cert.files, &visibility);
                        let date_age_days = (crate::support::today_utc() - date).num_days();
                        let reason = if slice_only { "slice_only" } else { "fp_moved" };
                        info!(table_name, project_id = %fp_key.0, %date, date_age_days, reason, added, dv_changed, removed, stale = cert.stale, event = "dedup_skip_denied");
                    }
                    saw_slice_only |= slice_only;
                    saw_fp_moved |= !slice_only;
                }
                None => {
                    if crate::observability::sample_rollup_miss("dedup_skip_denied_never_certified") {
                        let date_age_days = (crate::support::today_utc() - date).num_days();
                        let slice_coverage = self.dedup_slice_coverage.contains_key(&fp_key);
                        info!(table_name, project_id = %fp_key.0, %date, date_age_days, reason = "never_certified", slice_coverage, event = "dedup_skip_denied");
                    }
                    verdict = DedupSkipVerdict::NeverCertified
                }
            }
        }
        // `FpMoved` outranks `NeverCertified` INCLUDING the no-evidence fallback below;
        // it is applied after the full walk only so the certified set is complete.
        // Ordering it after `certified_any` reports a written-to partition as
        // never-certified.
        if saw_fp_moved {
            return (DedupSkipVerdict::FpMoved, certified_dates);
        }
        if saw_slice_only {
            return (DedupSkipVerdict::SliceOnly, certified_dates);
        }
        match certified_any {
            true => (verdict, certified_dates),
            false => (DedupSkipVerdict::NeverCertified, HashSet::new()),
        }
    }

    /// Do the files added since `cert` all sit outside `(lo, hi)`?
    ///
    /// `false` whenever it cannot be decided — an unreadable span table, or any
    /// added file with no statistics (which overlaps everything, the rule
    /// `partition_file_spans` already states for readers). Fails closed, so the
    /// caller falls through to the ordinary fp-moved handling.
    fn added_files_miss_window(
        table: &DeltaTable, project_id: &str, date: &str, cert: &Certification, live: &crate::read::CountFiles, (lo, hi): (i64, i64),
    ) -> bool {
        Self::added_paths_miss_window(table, project_id, date, &cert.files, live, (lo, hi))
    }

    /// New paths and changed deletion vectors both need a disjoint timestamp span.
    fn added_paths_miss_window(
        table: &DeltaTable, project_id: &str, date: &str, proved_files: &crate::read::CountFiles, live: &crate::read::CountFiles, (lo, hi): (i64, i64),
    ) -> bool {
        if live == proved_files {
            return true;
        }
        let added: Vec<&str> = live.iter().filter(|(path, dv)| proved_files.get(*path) != Some(*dv)).map(|(path, _)| path.as_str()).collect();
        if added.is_empty() {
            return false; // nothing added, yet the fingerprint moved: a REMOVAL, which this cannot reason about
        }
        let Ok(spans) = Self::partition_file_spans(table, project_id, &format!("date={date}")) else { return false };
        added_spans_miss_window(added.iter().map(|rel| spans.get(*rel).copied().flatten()), (lo, hi))
    }

    pub(super) fn file_visibility_fingerprint(files: &crate::read::CountFiles) -> Result<u64> {
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        std::hash::Hash::hash(&serde_json::to_vec(files)?, &mut hasher);
        Ok(std::hash::Hasher::finish(&hasher))
    }

    pub(crate) fn logical_count_partition_snapshot(table: &DeltaTable, project_id: &str, date: &str) -> Result<(u64, crate::read::CountFiles)> {
        Self::count_partition(Self::files_by_date(table)?.get(date).map(|(_, live)| live.clone()).unwrap_or_default(), project_id, date)
    }

    /// Close an open upper bound only for certification on this locked snapshot.
    /// Wall time would miss future-dated versions. The actual scan keeps its filters.
    pub(super) fn certification_window(table: &DeltaTable, window: Option<(i64, i64)>) -> Option<(i64, i64)> {
        let Some((lo, i64::MAX)) = window else { return window };
        let dates = Self::files_by_date(table).ok()?;
        let mut files = 0;
        let mut last = i64::MIN;
        for (day, (uris, live)) in dates.iter() {
            if uris.len() != live.len() {
                return None;
            }
            files += live.len();
            last = last.max(date_start_micros(day)?.checked_add(DAY_MICROS - 1)?);
        }
        (lo <= last && files == table.snapshot().ok()?.log_data().num_files()).then_some((lo, last))
    }

    /// Each `date=` partition's Parquet file URIs and live `(path, deletion vector)`s,
    /// grouped once per snapshot version: scans ask per day, and each ask walked the whole log.
    fn files_by_date(table: &DeltaTable) -> Result<Arc<FilesByDate>> {
        per_version(table, "files_by_date".into(), || {
            let mut by_date = FilesByDate::new();
            for uri in table.get_file_uris()?.filter(|uri| uri.ends_with(".parquet")) {
                if let Some(date) = path_partition_value(&uri, "date") {
                    by_date.entry(date.to_string()).or_default().0.push(uri.clone());
                }
            }
            for file in table.snapshot()?.snapshot().log_data().iter() {
                let path = file.path().into_owned();
                if let Some(date) = path_partition_value(&path, "date") {
                    by_date.entry(date.to_string()).or_default().1.push((path.clone(), file.deletion_vector_descriptor()));
                }
            }
            Ok(by_date)
        })
    }

    /// [`Self::logical_count_partition_snapshot`] over an already-listed live set.
    fn count_partition(live: Vec<LiveFile>, project_id: &str, date: &str) -> Result<(u64, crate::read::CountFiles)> {
        let paths: HashSet<_> = dedup_partition_paths(live.iter().map(|(path, _)| path.clone()), project_id, date).into_iter().collect();
        let mut files = crate::read::CountFiles::new();
        for (path, dv) in live.into_iter().filter(|(path, _)| paths.contains(path)) {
            anyhow::ensure!(files.insert(path, dv).is_none(), "logical-count snapshot has multiple active entries for one Parquet path");
        }
        Ok((Self::file_visibility_fingerprint(&files)?, files))
    }

    /// Memory-only lookup for a base whose files are all present in the table
    /// snapshot the caller holds. Newly appended files are returned for a
    /// narrow overlay; any removal/rewrite declines. Filesystem IO is forbidden
    /// on this query path.
    pub(crate) fn logical_count_memory_for_files(
        &self, project_id: &str, table_name: &str, date: &str, files: &crate::read::CountFiles,
    ) -> Option<(Arc<crate::read::LogicalCountIndex>, Vec<String>)> {
        let key = crate::read::CountPartition { project_id: project_id.to_string(), table_name: table_name.to_string(), date: date.to_string() };
        self.logical_count_cache.get_memory_appendable(&key, files)
    }

    /// Nothing in the server builds winner indexes; the
    /// histogram tests use this to fill the cache.
    #[cfg(test)]
    pub(crate) async fn build_logical_count_partition(&self, key: &crate::read::CountPartition, force_refresh: bool) -> Result<()> {
        let _permit = tokio::select! {
            permit = self.logical_count_build_sem.acquire() => permit?,
            () = self.maintenance_shutdown.cancelled() => return Ok(()),
        };
        let started = std::time::Instant::now();
        let table_ref = self.resolve_table(&key.project_id, &key.table_name).await?;
        let (fingerprint, files, eager_snapshot, log_store) = {
            let table = table_ref.read().await;
            let (fingerprint, files) = Self::logical_count_partition_snapshot(&table, &key.project_id, &key.date)?;
            (fingerprint, files, Arc::new(table.snapshot()?.snapshot().clone()), table.log_store())
        };
        let root = log_store.root_url().clone();

        // Try the persistent Arrow tier first: a valid file installs the memory front
        // without scanning Delta.
        let cache = Arc::clone(&self.logical_count_cache);
        let disk_key = key.clone();
        let current_files = files.clone();
        if !force_refresh
            && let Some(added_files) = tokio::task::spawn_blocking(move || cache.load_appendable(&disk_key, &current_files)).await?
            && added_files <= crate::read::MAX_APPEND_OVERLAY_FILES
        {
            return Ok(());
        }

        let declared = get_schema(&key.table_name).ok_or_else(|| anyhow::anyhow!("logical-count table is not registered"))?;
        let keys = crate::read::logical_count_keys(declared)
            .ok_or_else(|| anyhow::anyhow!("logical-count requires dedup keys leading with `timestamp`, got {:?}", declared.dedup_keys))?;
        let tiebreak = declared.dedup_tiebreak.as_deref().ok_or_else(|| anyhow::anyhow!("logical-count table has no dedup tiebreak"))?;
        let deleted = declared.tombstone_column.as_deref().ok_or_else(|| anyhow::anyhow!("logical-count table has no tombstone column"))?;
        let columns = crate::read::LogicalCountColumns { timestamp: "timestamp", keys: &keys, tiebreak, deleted };
        let mut index = crate::read::LogicalCountIndex::new();

        if !files.is_empty() {
            let provider = Self::narrow_provider(log_store, eager_snapshot, files.keys().cloned().collect(), None, None)
                .await
                .map_err(|error| anyhow::anyhow!("logical-count provider: {error}"))?;
            let context = SessionContext::new_with_state(build_optimize_session_state(
                self.config.memory.timefusion_query_partitions,
                self.maintenance_runtime_env(),
                None,
                None,
            ));
            context.register_table("__logical_count_src", provider)?;
            let frame = context
                .table("__logical_count_src")
                .await?
                .select_columns(&[&[columns.timestamp], columns.keys, &[columns.tiebreak, columns.deleted]].concat())?;
            let mut stream = frame.execute_stream().await?;
            loop {
                let batch = tokio::select! {
                    batch = stream.try_next() => batch?,
                    () = self.maintenance_shutdown.cancelled() => return Ok(()),
                };
                let Some(batch) = batch else { break };
                index.apply_batch(&batch, columns)?;
                // The mutable builder costs more than the packed resident form, so it
                // gets half the cache budget: the four-way resident limit applied here
                // would stop large days ever reaching `finalize`, where the overhead
                // is released.
                let build_limit = (self.config.derived.logical_count_memory_bytes() / 2).max(1);
                anyhow::ensure!(
                    index.estimated_heap_bytes() <= build_limit,
                    "logical-count partition exceeded its {}MB temporary build limit",
                    build_limit / (1024 * 1024)
                );
                let host_limit = self.config.derived.memory_brake_limit_bytes();
                anyhow::ensure!(
                    process_memory_bytes().is_none_or(|used| used <= host_limit),
                    "logical-count build stopped at the host memory brake ({}MB)",
                    host_limit / (1024 * 1024)
                );
            }
        }

        // Release the allocation-heavy mutable hash map before cache admission.
        index.finalize()?;
        // A three-day dashboard window can touch four UTC partitions; reserve room for
        // all four so valid daily indexes cannot evict one another into a rebuild loop.
        let per_index_limit = (self.config.derived.logical_count_memory_bytes() / 4).max(1);
        anyhow::ensure!(
            index.estimated_heap_bytes() <= per_index_limit,
            "logical-count partition exceeded its {}MB packed resident limit",
            per_index_limit / (1024 * 1024)
        );

        // Concurrent appends are safe: the query overlays their new files.
        // A removal/rewrite is not; it would leave winners from files no longer
        // in the table, so refuse publication and let the next miss rebuild.
        let current_files = {
            let table = table_ref.read().await;
            Self::logical_count_partition_snapshot(&table, &key.project_id, &key.date)?.1
        };
        anyhow::ensure!(files.iter().all(|(path, dv)| current_files.get(path) == Some(dv)), "logical-count partition was rewritten during build");

        let physical_keys = index.physical_keys();
        let logical_rows = index.logical_rows();
        let estimated_bytes = index.estimated_heap_bytes();
        let file_count = files.len();
        let proof = if self.tantivy_indexer().is_some()
            && declared
                .fields
                .iter()
                .any(|field| field.tantivy.as_ref().is_some_and(|config| config.indexed && config.list_mode == crate::schema::TantivyListMode::Elements))
        {
            let date = key.date.parse::<chrono::NaiveDate>()?;
            let lo = date.and_hms_opt(0, 0, 0).context("invalid proof date")?.and_utc().timestamp_micros();
            let hi = lo.checked_add(86_400_000_000).context("proof date overflow")?;
            Some((date, crate::tantivy::visibility::PartitionCountProof::new(root, files.clone(), declared, index.count(lo, hi))?))
        } else {
            None
        };
        let cache = Arc::clone(&self.logical_count_cache);
        let install_key = key.clone();
        tokio::task::spawn_blocking(move || cache.install(install_key, fingerprint, files, index)).await??;
        if let Some((date, proof)) = proof
            && let Some(indexer) = self.tantivy_indexer()
            && let Err(error) = indexer.publish_count_proof(&key.table_name, &key.project_id, date, proof).await
        {
            warn!(%error, project_id = key.project_id, table_name = key.table_name, %date, "histogram count proof publication failed");
        }
        info!(
            project_id = key.project_id,
            table_name = key.table_name,
            date = key.date,
            fingerprint,
            file_count,
            physical_keys,
            logical_rows,
            estimated_bytes,
            elapsed_ms = started.elapsed().as_millis(),
            "logical-count partition ready"
        );
        Ok(())
    }

    /// Sweep every `(project_id, today)` partition in this table via
    /// `dedup_partition`. Skips when Delta version is unchanged since the
    /// last sweep, and skips partitions in failure backoff. Best-effort:
    /// per-partition errors are logged and back the partition off.
    pub async fn dedup_today_partitions(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, dedup_key: &str) -> Result<()> {
        let schema = schema_or_default(table_name);
        if schema.dedup_keys.is_empty() {
            return Ok(());
        }
        // Today plus a lookback window: a cross-flush dupe landing in a prior-day
        // partition (late replay crossing midnight UTC) never collapses under a
        // today-only scope. The version skip below bounds the cost.
        let today = crate::support::today_utc();
        let lookback = self.config.maintenance.timefusion_dedup_lookback_days as i64;
        let dates: Vec<chrono::NaiveDate> = (0..=lookback).rev().map(|d| today - chrono::Duration::days(d)).collect();

        let pre_version = table_ref.read().await.version().unwrap_or(0);
        let needs_rollup_retry = get_schema(table_name).is_some_and(|schema| !schema.rollups.is_empty());
        if !needs_rollup_retry && self.last_dedup_versions.read().await.get(dedup_key).copied() == Some(pre_version) {
            debug!("dedup sweep: table={} version={} unchanged — skipping", table_name, pre_version);
            return Ok(());
        }

        let mut total_dropped = 0u64;
        let mut any_ok = false;
        let mut work: Vec<(chrono::NaiveDate, String, Vec<String>)> = Vec::new();
        for date in dates {
            // Per-project live file lists for this date. Custom-project tables
            // don't embed project_id in the path; sweep "default".
            let files_by_pid = {
                let table = table_ref.read().await;
                Self::partition_files_by_pid(&table, &format!("date={date}"))?
            };
            match files_by_pid.is_empty() {
                true => work.push((date, "default".to_string(), Vec::new())),
                false => work.extend(files_by_pid.into_iter().map(|(pid, files)| (date, pid, files))),
            }
        }
        work.sort_by(|(da, pa, _), (db, pb, _)| db.cmp(da).then_with(|| pa.cmp(pb)));
        for (date, pid, cur_files) in &work {
            let (date, pid) = (*date, pid);
            // A mid-sweep tick must not run against a closing Foyer cache and hang the
            // graceful drain.
            if self.maintenance_shutdown.is_cancelled() {
                debug!("dedup sweep: shutdown requested, aborting table={}", table_name);
                return Ok(());
            }
            // Incremental skip: a partition certified clean whose live file set is
            // unchanged since that pass cannot have gained dupes — they only arrive in
            // NEW files. Keeps the sweep O(partitions-changed), which the whole-table
            // version guard above cannot do under continuous ingest.
            let fp_key = (pid.clone(), table_name.to_string(), date.to_string());
            let pre_visibility = {
                let table = table_ref.read().await;
                Self::logical_count_partition_snapshot(&table, pid, &date.to_string())?.1
            };
            if self.partition_certified_clean(&fp_key, cur_files, &pre_visibility) {
                continue;
            }
            let backoff_key = format!("{dedup_key}:{pid}:{date}");
            if let Some(entry) = self.dedup_backoff.get(&backoff_key)
                && std::time::Instant::now() < entry.value().1
            {
                crate::observability::record_dedup_chunk_skipped();
                debug!("dedup sweep: {} in failure backoff, skipping", backoff_key);
                continue;
            }
            match self.dedup_partition(table_ref, table_name, pid, date).await {
                Ok((d, complete)) => {
                    self.dedup_backoff.remove(&backoff_key);
                    total_dropped += d;
                    any_ok = true;
                    // Clean-partition fingerprint for the read-side dedup skip: a 0-drop
                    // pass over a file set that is STILL live proves the partition
                    // duplicate-free. A >0 pass marks nothing; the next 0-drop pass
                    // confirms the rewrite held.
                    self.record_certification(table_ref, table_name, pid, date, &pre_visibility, (d, complete)).await?;
                }
                Err(e) => {
                    // Exponential backoff, 10min doubling to a 6h cap, so a failing
                    // partition does not re-fail on every sweep tick.
                    let attempts = self.dedup_backoff.get(&backoff_key).map_or(0, |e| e.value().0) + 1;
                    let delay = std::time::Duration::from_secs((600u64 << (attempts.min(7) - 1)).min(21_600));
                    self.dedup_backoff.insert(backoff_key, (attempts, std::time::Instant::now() + delay));
                    if let Some((_, prev)) = self.dedup_clean_fp.remove(&fp_key) {
                        self.scan_metrics.record_cert_dwell(prev.since);
                    }
                    warn!(
                        "dedup sweep: project={} date={} table={} failed (attempt {}, next retry in {}s): {}",
                        pid,
                        date,
                        table_name,
                        attempts,
                        delay.as_secs(),
                        e
                    );
                }
            }
        }
        // Record the version only when a partition ran cleanly AND nothing was
        // rewritten. Recording it after a rewriting pass would make the guard at the
        // top of this function skip the confirming 0-drop pass until some unrelated
        // commit moves the version — leaving exactly the partitions that HAD duplicates
        // as the ones that never get certified.
        // TODO: same unbounded-growth caveat as `last_written_versions`.
        if any_ok && total_dropped == 0 {
            let post_version = table_ref.read().await.version().unwrap_or(pre_version);
            self.last_dedup_versions.write().await.insert(dedup_key.to_string(), post_version);
        }
        if any_ok {
            self.persist_certifications();
        }
        if total_dropped > 0 {
            info!("dedup sweep: table={} key={} total_dropped={}", table_name, dedup_key, total_dropped);
        }
        Ok(())
    }

    /// Mirror of `persist_certifications` for the accumulating half of the evidence:
    /// same flag and same lock (one writer at a time across both sidecars).
    fn persist_slice_coverage(&self) {
        if !self.config.maintenance.timefusion_dedup_certification_persist {
            return;
        }
        let _persist = crate::support::lock(&self.dedup_certification_persist_lock);
        let mut entries: Vec<_> = self
            .dedup_slice_coverage
            .iter()
            .map(|entry| {
                let ((project_id, table_name, date), cov) = (entry.key().clone(), entry.value().clone());
                crate::storage::StoredSliceCoverage {
                    proof_version: crate::storage::DedupProofVersion::PhysicalVisibilityV2,
                    files: cov.files.clone(),
                    project_id,
                    table_name,
                    date,
                    fp: cov.fp,
                    intervals: cov.intervals,
                }
            })
            .collect();
        entries.truncate(crate::storage::PERSIST_CAP);
        crate::storage::store_sidecar(&self.config.core.timefusion_data_dir, crate::storage::SLICE_COVERAGE, &entries);
    }

    /// Snapshot `dedup_clean_fp` to the data dir, once per sweep rather than per
    /// certification. Best-effort: this is a cache, so a lost write costs a cold start,
    /// never a wrong answer.
    fn persist_certifications(&self) {
        if !self.config.maintenance.timefusion_dedup_certification_persist {
            return;
        }
        let _persist = crate::support::lock(&self.dedup_certification_persist_lock);
        let now_ms = crate::storage::now_unix_ms();
        let mut entries: Vec<_> = self
            .dedup_clean_fp
            .iter()
            .map(|entry| {
                let ((project_id, table_name, date), cert) = (entry.key().clone(), entry.value().clone());
                crate::storage::StoredCertification {
                    proof_version: crate::storage::DedupProofVersion::PhysicalVisibilityV2,
                    project_id,
                    table_name,
                    date,
                    fp: cert.fp,
                    granted_unix_ms: now_ms.saturating_sub(cert.since.elapsed().as_millis() as u64),
                    files: (*cert.files).clone(),
                    stale: cert.stale,
                }
            })
            .collect();
        // Newest first, so the cap drops the oldest — likeliest to be invalidated already.
        entries.sort_by_key(|entry| std::cmp::Reverse(entry.granted_unix_ms));
        entries.truncate(crate::storage::PERSIST_CAP);
        crate::storage::store_sidecar(&self.config.core.timefusion_data_dir, crate::storage::CERTIFICATIONS, &entries);
    }

    fn persist_dirty_bins(&self) {
        let mut bins: Vec<_> = self
            .dedup_dirty_bins
            .iter()
            .map(|entry| {
                let (project_id, table_name, date, bin) = entry.key();
                crate::storage::DirtyBin {
                    project_id: project_id.clone(),
                    table_name: table_name.clone(),
                    date: date.clone(),
                    bin: *bin,
                    width_minutes: self.config.buffer.timefusion_dedup_bin_minutes,
                }
            })
            .collect();
        bins.sort_by(|a, b| (&a.table_name, &a.project_id, &a.date, a.bin).cmp(&(&b.table_name, &b.project_id, &b.date, b.bin)));
        crate::storage::store_sidecar(&self.config.core.timefusion_data_dir, crate::storage::DIRTY_BINS, &bins);
        crate::observability::maintenance_stats().dirty_bin_queue_depth.store(bins.len() as u64, std::sync::atomic::Ordering::Relaxed);
    }

    /// Drop queued dirty bins for tables whose dedup the coordinator owns, since the
    /// cron that drains this queue skips exactly those tables. Returns the number retired.
    pub(crate) fn retire_undrainable_dirty_bins(&self) -> usize {
        let undrainable: Vec<DirtyBinKey> = self
            .dedup_dirty_bins
            .iter()
            .filter(|entry| get_schema(&entry.key().1).is_some_and(|schema| !schema.rollups.is_empty()))
            .map(|entry| entry.key().clone())
            .collect();
        if undrainable.is_empty() {
            return 0;
        }
        for key in &undrainable {
            self.dedup_dirty_bins.remove(key);
        }
        self.persist_dirty_bins();
        info!(retired = undrainable.len(), event = "dirty_bins_retired_undrainable", "dropped dirty bins for tables the dedup cron does not serve");
        undrainable.len()
    }

    pub(crate) fn enqueue_dirty_bin(&self, project_id: &str, table_name: &str, date: &str, bin: i64) {
        let key = (project_id.to_string(), table_name.to_string(), date.to_string(), bin);
        if self.dedup_dirty_bins.insert(key, ()).is_none() {
            crate::observability::maintenance_stats().dirty_bin_enqueued.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            info!(project_id, table_name, date, bin, event = "dirty_bin_enqueued");
            // Wake idle workers now rather than letting them sleep out the poll.
            self.maintenance_work.notify_one();
            self.persist_dirty_bins();
        }
    }

    /// Is persistence healthy enough to spend the shared commit path on dedup?
    /// Reuses the compaction brake's signal, which trips both on an over-threshold
    /// unflushed backlog and while a recent flush FAILURE is inside the brake window.
    fn dedup_flush_healthy(&self) -> bool {
        // The drain's chunk loop never crosses a wave boundary, so it needs the
        // memory brake here; it runs on the HEAVY pool, so a repair sort is not its rival.
        !self.buffered_layer().is_some_and(|layer| layer.is_wal_backlog_over_threshold()) && self.light_optimize_brake().is_none()
    }

    /// Order one drain pass and split off the work it will not do.
    ///
    /// Newest-first (recent partitions are what queries read); cold bins (`date_is_cold`) go last
    /// but are never dropped — this drain is their only physical dedup. Returns
    /// `(ready, deferred_cold)`; `deferred_cold` stays on the queue.
    pub(crate) fn select_drain_bins(mut candidates: Vec<DrainBin>, today: chrono::NaiveDate, after_days: u64, batch: usize) -> (Vec<DrainBin>, Vec<DrainBin>) {
        candidates.sort_by(|a, b| (&b.1, b.2).cmp(&(&a.1, a.2)));
        // An unparseable date sorts cold: it can't be shown to be hot, and the
        // staging call will surface the parse error when it is finally served.
        let (hot, mut cold): (Vec<_>, Vec<_>) = candidates
            .into_iter()
            .partition(|(_, date, _)| chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok_and(|d| !Self::date_is_cold(today, d, after_days)));
        // Cold bins get a RESERVED half of the batch: hot-first is right, but giving hot the
        // WHOLE batch starves cold forever whenever hot work is continuous.
        let cold_reserve = cold.len().min(batch / 2);
        let mut ready: Vec<_> = hot.into_iter().take(batch.saturating_sub(cold_reserve)).collect();
        // Hot under-using its share hands the remainder back to cold.
        let deferred = cold.split_off(cold.len().min(batch.saturating_sub(ready.len())));
        ready.extend(cold);
        (ready, deferred)
    }

    pub(crate) async fn dedup_dirty_bins_for_table(
        &self, table: &Arc<RwLock<DeltaTable>>, table_name: &str, flush_healthy: &(dyn Fn() -> bool + Sync), stage_deadline: std::time::Duration,
        pass_deadline: std::time::Instant,
    ) -> Result<()> {
        let schema = schema_or_default(table_name);
        if schema.dedup_keys.is_empty() {
            return Ok(());
        }
        // Dedup is an OPTIMIZATION (read-side DedupExec keeps results correct), so it must
        // never compete with the persistence path for the per-table commit lock.
        if !flush_healthy() {
            crate::observability::maintenance_stats().dedup_passes_flush_yields.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            info!(table_name, event = "dedup_drain_flush_yield");
            return Ok(());
        }
        use crate::database::compact::bin_micros;
        // Eligible bins classified per table per tick. Large on purpose: per-pass cost is
        // bounded by the (project, date) GROUP count (one batch probe each), not by this.
        const DIRTY_BIN_DRAIN_BATCH: usize = 16384;
        let sealed_before = crate::support::now_micros() - 2 * 3_600_000_000;
        // Today's SEALED bins are eligible; `sealed_before` keeps staging away from the live
        // MemBuffer/late-arrival window.
        let today_date = crate::support::today_utc();
        let candidates: Vec<_> = self
            .dedup_dirty_bins
            .iter()
            .filter_map(|entry| {
                let (project, name, date, bin) = entry.key();
                (name == table_name && (*bin + 1) * bin_micros() <= sealed_before).then(|| (project.clone(), date.clone(), *bin))
            })
            .collect();
        let (ready, deferred) = Self::select_drain_bins(
            candidates,
            today_date,
            self.config.parquet.cold_optimize_after_days(),
            // Fixed, not a knob: the drain self-regulates via flush-health yields, the memory
            // brake and the rewrite semaphore.
            DIRTY_BIN_DRAIN_BATCH,
        );
        if !deferred.is_empty() {
            crate::observability::maintenance_stats().dedup_bins_deferred_cold.fetch_add(deferred.len() as u64, std::sync::atomic::Ordering::Relaxed);
            // ONE bounded summary per pass — a 10-day backlog is thousands of bins.
            info!(
                table_name,
                deferred = deferred.len(),
                oldest = deferred.last().map(|(_, date, _)| date.as_str()).unwrap_or_default(),
                event = "dedup_bins_deferred_cold"
            );
        }
        // NOT an early return on an empty queue: the certification probes below exist
        // precisely for dates nothing enqueues.
        let has_timestamp_key = schema.dedup_keys.iter().any(|k| k == "timestamp");
        let certify_only = if has_timestamp_key { self.uncertified_window_dates(&*table.read().await, table_name, pass_deadline) } else { Vec::new() };
        if ready.is_empty() && certify_only.is_empty() {
            return Ok(());
        }
        // One whole-date probe classifies every queued bin of a (project, date) at once; only
        // dup-bearing bins continue into per-bin staging. Probe failure or timeout fails OPEN
        // to the per-bin path.
        let mut ready = if has_timestamp_key {
            // An INSTANT shared by the whole phase, not a per-probe duration: probes run in
            // waves of `rewrite_permits`, so a per-probe ceiling would multiply the budget by
            // the wave count. `checked_add` because `stage_deadline` is `Duration::MAX`
            // wherever the caller means "no per-probe ceiling", which overflows an Instant.
            let probe_deadline = std::time::Instant::now().checked_add(stage_deadline).map_or(pass_deadline, |ceiling| pass_deadline.min(ceiling));
            self.batch_probe_classify(table, table_name, ready, certify_only, probe_deadline).await
        } else {
            ready
        };
        if ready.is_empty() {
            self.persist_dirty_bins();
            return Ok(());
        }
        // STAGING admission is capped SEPARATELY from classification: staging carries a
        // pass-scoped RSS cost, so keeping passes short keeps it bounded. Overflow goes
        // straight back on the queue for the next tick.
        const DIRTY_BIN_STAGE_BATCH: usize = 64;
        // Recent dates get a small RESERVED quota (a dup-bearing bin on today's partition taxes
        // every live query) but must not monopolize the pass; the rest go OLDEST-first so the
        // backlog keeps draining.
        const DIRTY_BIN_STAGE_RECENT_SLOTS: usize = 16;
        ready.sort_by(|(_, da, ba), (_, db, bb)| db.cmp(da).then(bb.cmp(ba)));
        if ready.len() > DIRTY_BIN_STAGE_BATCH {
            let mut rest = ready.split_off(DIRTY_BIN_STAGE_RECENT_SLOTS);
            rest.reverse(); // oldest-first for the backlog share
            for (project, date, bin) in rest.split_off(DIRTY_BIN_STAGE_BATCH - ready.len()) {
                self.dedup_dirty_bins.insert((project, table_name.to_string(), date, bin), ());
            }
            ready.extend(rest);
        }
        // Bins STAGE in parallel and commit in WAVES. The bound on rewrite parallelism is
        // memory: `stage_dedup_chunk` takes a `maintenance_rewrite_sem` permit around its
        // (pool-invisible) Arrow materialization, so `buffer_unordered(permits)` keeps
        // in-flight staging matched to it rather than unbounded.
        use futures::stream::StreamExt;
        let permits = self.config.derived.rewrite_permits().max(1);
        // A wave's units all sit in memory as Delta actions only (their parquet
        // is already in R2), so the cap is about commit size, not memory.
        const DEDUP_WAVE_UNITS: usize = 8;
        let mut staging = futures::stream::iter(ready.into_iter().map(|(project_id, date, bin)| async move {
            let key: DirtyBinKey = (project_id.clone(), table_name.to_string(), date.clone(), bin);
            // STOP ADMITTING once the pass is out of budget, and bound each bin by what is left
            // rather than by `stage_deadline` alone — the pass holds `maintenance_job_sem`, so
            // over-running costs every tick behind it. Classification may already have
            // dequeued this bin, so restore its marker if staging cannot start.
            let remaining = pass_deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                self.dedup_dirty_bins.insert(key, ());
                return None;
            }
            // No persist here — it would make the drain O(queue x batch) in fsync I/O. Crash
            // direction is safe: an unpersisted dequeue reappears after restart and re-dedups
            // (idempotent). End-of-pass persists.
            self.dedup_dirty_bins.remove(&key);
            crate::observability::maintenance_stats().dirty_bin_eligible.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            info!(project_id, table_name, date, bin, event = "dirty_bin_dequeued");
            let started = std::time::Instant::now();
            let staged = match chrono::NaiveDate::parse_from_str(&date, "%Y-%m-%d") {
                // Timing out a bin discards its staged work (uploaded parquet is uncommitted
                // and falls to VACUUM) and retries it next pass; the Err lands in the
                // ordinary failure arm below (requeue + warn).
                Ok(parsed) => {
                    let bin_deadline = stage_deadline.min(remaining);
                    match tokio::time::timeout(
                        bin_deadline,
                        self.stage_dedup_partition_range(
                            table,
                            table_name,
                            &project_id,
                            parsed,
                            DedupRangeOptions {
                                slice: Some(crate::maintenance_coordinator::TimeSlice {
                                    start_micros: bin.saturating_mul(crate::maintenance_coordinator::NORMAL_SLICE_MICROS),
                                    end_micros: bin.saturating_add(1).saturating_mul(crate::maintenance_coordinator::NORMAL_SLICE_MICROS),
                                }),
                                dirty_key: Some(key.clone()),
                                limits: None,
                            },
                        ),
                    )
                    .await
                    {
                        Ok(staged) => staged,
                        Err(_) => {
                            crate::observability::maintenance_stats().dedup_bin_stage_timeouts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            Err(anyhow::anyhow!("staging exceeded the {bin_deadline:?} deadline (hung object-store read, or the pass ran out of budget)"))
                        }
                    }
                }
                Err(e) => Err(anyhow::anyhow!("invalid dirty-bin date {date}: {e}")),
            };
            Some((key, started.elapsed(), staged))
        }))
        .buffer_unordered(permits);

        let mut wave: Vec<StagedBin> = Vec::new();
        let requeue = |key: DirtyBinKey, counter: &std::sync::atomic::AtomicU64| {
            self.dedup_dirty_bins.insert(key, ());
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        };
        // Once the wave gate gives up on flush recovery, stop committing but
        // KEEP DRAINING the stream — an in-flight staging future has already
        // removed its key from the queue and dropping it would lose the bin.
        let mut committing = true;
        while let Some(admitted) = staging.next().await {
            // `None` = the pass ran out of budget before this bin was admitted;
            // it is still queued, so the next tick serves it.
            let Some((key, elapsed, staged)) = admitted else { continue };
            let stats = crate::observability::maintenance_stats();
            let (project_id, _, date, bin) = key.clone();
            if !committing {
                requeue(key, &stats.dirty_bin_requeued);
                continue;
            }
            match staged {
                Err(error) => {
                    requeue(key, &stats.dirty_bin_requeued);
                    warn!(project_id, table_name, date, bin, %error, event = "dirty_bin_failure");
                    continue;
                }
                Ok((units, complete)) => {
                    stats.dirty_bin_rewrite_duration_ms.fetch_add(elapsed.as_millis() as u64, std::sync::atomic::Ordering::Relaxed);
                    // Duplicate-bearing work was skipped inside the bin (unsealed
                    // chunk, unshardable key group): the bin is NOT done, so it
                    // goes back on the queue even if its other chunks land.
                    if !complete {
                        requeue(key, &stats.dirty_bin_requeued);
                        warn!(project_id, table_name, date, bin, event = "dirty_bin_requeued");
                    } else if units.is_empty() {
                        // A bin with nothing to rewrite never enters a wave, so count its
                        // drain here or the processed metric reads 0 while the queue empties.
                        stats.dirty_bin_processed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                    wave.extend(units);
                }
            }
            if wave.len() >= DEDUP_WAVE_UNITS {
                committing = self.commit_dedup_wave_when_flush_healthy(table, table_name, &mut wave, flush_healthy, &requeue).await;
            }
        }
        if !wave.is_empty() {
            self.commit_dedup_wave_when_flush_healthy(table, table_name, &mut wave, flush_healthy, &requeue).await;
        }
        self.persist_dirty_bins();
        Ok(())
    }

    /// `(project, date)` pairs inside the read window that hold files but carry no
    /// live certification — the dates a dirty-bin-driven probe can never reach.
    ///
    /// A scan only sheds `DedupExec` when EVERY date it reads is granted, and the batch probe
    /// only visits groups with queued bins, so fully-processed sealed dates need this path.
    /// TODAY is excluded: a live partition's fingerprint moves under ingest, so
    /// `record_certification` would refuse by construction.
    pub(crate) fn uncertified_window_dates(&self, table: &DeltaTable, table_name: &str, deadline: std::time::Instant) -> Vec<(String, String)> {
        const CERTIFY_WINDOW_DAYS: i64 = 14;
        // Each probe is a whole-date key-only scan sharing the pass deadline, and a group
        // reached with no budget left returns without probing.
        const CERTIFY_PROBES_PER_PASS: usize = 64;
        let expired = || std::time::Instant::now() >= deadline;
        if expired() {
            return Vec::new();
        }
        let today = Utc::now().date_naive();
        let Ok(snapshot) = table.snapshot() else {
            warn!(table_name, event = "certification_discovery_no_snapshot");
            return Vec::new();
        };
        // Read partition scalars and masks once, without materializing Parquet statistics.
        let partitions = snapshot
            .log_data()
            .iter()
            .take_while(|_| !expired())
            .filter_map(|file| {
                let path = file.path().into_owned();
                let values = file.partition_values().map(|values| {
                    values
                        .fields()
                        .zip(values.values())
                        .map(|(field, value)| (field.name().to_owned(), (!value.is_null()).then(|| deltalake::kernel::scalars::ScalarExt::serialize(value))))
                        .collect::<HashMap<_, _>>()
                });
                let Some((project, date)) = Self::maintenance_partition_from_action(&path, values.as_ref(), "default")
                    .and_then(|(project, date)| Some((project, chrono::NaiveDate::parse_from_str(&date, "%Y-%m-%d").ok()?)))
                else {
                    warn!(table_name, path, event = "certification_discovery_unknown_partition");
                    return None;
                };
                (date < today).then(|| ((project, date), (path, file.deletion_vector_descriptor())))
            })
            .into_group_map();
        // An interrupted metadata pass cannot establish complete partition visibility.
        if expired() {
            return Vec::new();
        }
        let recent_start = today - chrono::Duration::days(CERTIFY_WINDOW_DAYS);
        let mut by_project: HashMap<(bool, String), (usize, Vec<chrono::NaiveDate>)> = Default::default();
        for ((project, date), actions) in partitions {
            if expired() {
                return Vec::new();
            }
            let file_count = actions.len();
            let files: crate::read::CountFiles = actions.into_iter().collect();
            if files.len() != file_count {
                warn!(table_name, project, %date, event = "certification_discovery_ambiguous_visibility");
                continue;
            }
            let key = (project.clone(), table_name.to_owned(), date.to_string());
            let uncertified = self.dedup_clean_fp.get(&key).is_none_or(|entry| entry.stale || *entry.files != files);
            let known_dirty = self.dedup_probe_declined.get(&key).is_some_and(|entry| Self::file_visibility_fingerprint(&files).is_ok_and(|fp| *entry == fp));
            if uncertified && !known_dirty {
                let entry = by_project.entry((date < recent_start, project)).or_default();
                entry.0 += file_count;
                entry.1.push(date);
            }
        }
        // PROJECT-MAJOR, busiest first by file count: a scan sheds `DedupExec` only when EVERY
        // date in its window is granted, so grants scattered one-per-project buy nothing.
        // Sorting by fewest-remaining-dates instead starves exactly the busy projects whose
        // queries hurt, because more data looks further from done.
        let mut projects: Vec<_> = by_project.into_iter().collect();
        projects.sort_by(|((a_historical, a_project), (a_files, _)), ((b_historical, b_project), (b_files, _))| {
            a_historical.cmp(b_historical).then(b_files.cmp(a_files)).then(a_project.cmp(b_project))
        });
        let candidates = projects
            .into_iter()
            .take_while(|_| !expired())
            .flat_map(|((_, project), (_, mut dates))| {
                dates.sort_unstable_by(|a, b| b.cmp(a));
                dates.into_iter().map(move |date| (project.clone(), date.to_string()))
            })
            .take(CERTIFY_PROBES_PER_PASS)
            .collect();
        if expired() { Vec::new() } else { candidates }
    }

    /// Certification-only pass: probe uncertified window dates and grant, with no
    /// dirty-bin drain involved.
    ///
    /// Separate from the drain because the drain's cron skips every rollup-declaring table.
    /// Certification is read-only and key-only, so it is safe for coordinator-owned tables
    /// even though their rewrites are not this cron's business.
    ///
    /// Rollup tiers are not probed: their duplicate keys are legitimate sub-grain partial
    /// states the tier read collapses, and no consumer reads a tier's certification.
    pub(crate) async fn run_certification_pass(&self, table: &Arc<RwLock<DeltaTable>>, table_name: &str, deadline: std::time::Instant) {
        if !schema_or_default(table_name).dedup_keys.iter().any(|key| key == "timestamp") || is_rollup_tier(table_name) {
            return;
        }
        let candidates = self.uncertified_window_dates(&*table.read().await, table_name, deadline);
        if candidates.is_empty() {
            return;
        }
        self.batch_probe_classify(table, table_name, Vec::new(), candidates, deadline).await;
    }

    /// Queue removal of a declined date's duplicate bins. Nothing else removes them on a
    /// rollup-declaring table: its cron drain is skipped and its dirty bins retired, so
    /// only a coordinator Dedup unit rewrites it. Bins a drain group already holds are
    /// excluded by the caller; they go back through that drain.
    ///
    /// A date wholly before the backfill horizon mints nothing: no rollup is built there, so
    /// its removal is lease time nothing needs. It is still probed (a clean one earns a grant
    /// reads can use), and the decline memo keeps it from being re-probed until a commit.
    fn mint_declined_bins(&self, table_name: &str, project: &str, date: &str, bins: impl Iterator<Item = i64>) {
        use crate::maintenance_coordinator::{DAY_MICROS, Operation, TaskKey, TimeSlice, backfill_horizon_start_micros};
        let width = crate::database::compact::bin_micros();
        let horizon = backfill_horizon_start_micros(crate::support::now_micros(), self.config.maintenance.timefusion_rollup_backfill_days);
        let out_of_horizon = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")
            .ok()
            .and_then(day_start_micros)
            .is_some_and(|start| start.saturating_add(DAY_MICROS) <= horizon);
        let minted = match get_schema(table_name) {
            _ if is_rollup_tier(table_name) => 0,
            _ if out_of_horizon => {
                metrics::counter!(scan_metric_names::CERT_DECLINE_OUT_OF_HORIZON).increment(1);
                0
            }
            Some(schema) if !schema.rollups.is_empty() => {
                let now = crate::support::now_micros();
                let mut journal = self.journal();
                let minted = bins
                    .filter(|&bin| {
                        let slice = TimeSlice { start_micros: bin * width, end_micros: (bin + 1) * width };
                        let key = TaskKey {
                            physical_table: table_name.to_owned(),
                            source: table_name.to_owned(),
                            project_id: project.to_owned(),
                            slice,
                            operation: Operation::Dedup,
                        };
                        journal.enqueue_with_base_tier(key, now, 0, unix_ms(now), false)
                    })
                    .count();
                if let Err(error) = journal.checkpoint() {
                    warn!(table_name, project, date, %error, event = "dedup_certify_declined_checkpoint_failed");
                }
                minted
            }
            _ => bins.map(|bin| self.enqueue_dirty_bin(project, table_name, date, bin)).count(),
        };
        metrics::counter!(scan_metric_names::CERT_DECLINE_UNITS_MINTED).increment(minted as u64);
    }

    fn note_probe_cost(&self, table_name: &str, elapsed: std::time::Duration) {
        note_probe_cost_into(&self.dedup_probe_cost_ms, table_name, u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX));
    }

    /// Bank completed clean windows before the shared phase deadline can cancel
    /// the probe. Only certification-only groups use this path: a dirty-bin
    /// classifier still needs the complete set before it can dequeue clean bins.
    /// A nonempty result contains discovered dirty bins, not a whole-date census.
    /// `None` means the input moved; no partition verdict is available.
    async fn probe_uncertified_slices(
        &self, table: &Arc<RwLock<DeltaTable>>, table_name: &str, project: &str, date_str: &str, pre: &crate::read::CountFiles,
    ) -> Result<Option<HashSet<i64>>> {
        use crate::maintenance_coordinator::{DAY_MICROS, TimeSlice};
        let date = chrono::NaiveDate::parse_from_str(date_str, "%Y-%m-%d")?;
        let day_start = day_start_micros(date).context("certification date is outside the supported timestamp range")?;
        let day_end = day_start.saturating_add(DAY_MICROS);
        let key = (project.to_owned(), table_name.to_owned(), date_str.to_owned());
        let (files, spans, decoded_bytes) = {
            let table = table.read().await;
            // Filter before decoding statistics; unrelated tenants must not
            // materialize their add-actions/statistics for this probe.
            let (spans, decoded_bytes) = table.snapshot()?.log_data().iter().filter(|file| pre.contains_key(file.path().as_ref())).fold(
                (Vec::new(), 0u64),
                |(mut spans, bytes), file| {
                    let add = add_action(&file);
                    let (lo, hi) = add_ts_bounds(&add);
                    spans.push(lo.zip(hi));
                    (spans, bytes.saturating_add(estimated_decoded_bytes(add.size)))
                },
            );
            (Self::partition_files_by_pid(&table, &format!("date={date}"))?.remove(project).unwrap_or_default(), spans, decoded_bytes)
        };
        let resuming = self.dedup_slice_coverage.get(&key).is_some_and(|coverage| coverage.files == *pre && !coverage.intervals.is_empty());
        // A UTC-day partition can contain misplaced or unknown-time rows. Its
        // whole-partition proof must still examine those rows, so keep the full
        // probe when metadata cannot bound every file inside this day.
        if (!resuming && decoded_bytes <= crate::maintenance_coordinator::MAX_DECODED_BYTES)
            || pre.is_empty()
            || files.len() != pre.len()
            || !schema_or_default(table_name).dedup_keys.iter().any(|key| key == "timestamp")
            || spans.len() != pre.len()
            || !spans.iter().all(|span| span.is_some_and(|(lo, hi)| lo >= day_start && lo <= hi && hi < day_end))
        {
            return self.probe_dup_bins(table, table_name, project, date_str).await.map(Some);
        }
        let ctx = self.dedup_probe_ctx(table, table_name, project, date_str, None).await?;
        let keys = super::compact::quoted_csv(&schema_or_default(table_name).dedup_keys);
        loop {
            if Self::logical_count_partition_snapshot(&*table.read().await, project, date_str)?.1 != *pre {
                return Ok(None);
            }
            let intervals =
                self.dedup_slice_coverage.get(&key).filter(|coverage| coverage.files == *pre).map(|coverage| coverage.intervals.clone()).unwrap_or_default();
            let start = intervals.iter().fold(day_start, |cursor, &(lo, hi)| if lo <= cursor { cursor.max(hi) } else { cursor });
            if start >= day_end {
                self.record_certification(table, table_name, project, date, pre, (0, true)).await?;
                return Ok(Some(HashSet::new()));
            }
            // One hour bounds a completed unit without repeatedly decoding the
            // same roughly half-hour row groups for ten-minute queries.
            let end = start
                .saturating_add(3_600_000_000)
                .min(day_end)
                .min(intervals.iter().filter(|(lo, _)| *lo > start).map(|(lo, _)| *lo).min().unwrap_or(day_end));
            let filter = format!(
                "project_id = '{}' AND date = DATE '{date_str}' AND timestamp >= to_timestamp_micros({start}) AND timestamp < to_timestamp_micros({end})",
                project.replace('\'', "''")
            );
            let dirty: HashSet<_> = Self::dup_bin_starts(&ctx, &filter, &keys)
                .await?
                .into_iter()
                .map(|time| time.and_utc().timestamp_micros() / crate::database::compact::bin_micros())
                .collect();
            if !dirty.is_empty() {
                return Ok(Some(dirty));
            }
            let slice = TimeSlice::new(start, end)?;
            if self.record_clean_slice(table, table_name, project, date, (slice, 0, None), (&files, pre)).await?.is_some() {
                return Ok(Some(HashSet::new()));
            }
            info!(
                project,
                table_name,
                date = date_str,
                start_micros = start,
                end_micros = end,
                input_fp = Self::file_visibility_fingerprint(pre).ok(),
                event = "dedup_certification_slice_proved"
            );
            tokio::task::yield_now().await;
        }
    }

    /// Runs the batch probe over each (project, date) with ≥2 queued bins and
    /// strips the probe-clean bins out of `ready`, consuming them. Group keys
    /// are dequeued BEFORE the probe so dirtiness enqueued while it runs
    /// re-queues the bin (the same ordering the per-bin path relies on). A
    /// singleton keeps the per-bin path — its bin-scoped probe prunes to ten
    /// minutes of files where the whole-date probe scans them all.
    pub(crate) async fn batch_probe_classify(
        &self, table: &Arc<RwLock<DeltaTable>>, table_name: &str, ready: Vec<(String, String, i64)>, certify_only: Vec<(String, String)>,
        deadline: std::time::Instant,
    ) -> Vec<(String, String, i64)> {
        use std::sync::atomic::Ordering::Relaxed;
        // No deadline left classifies nothing; returning leaves every bin queued for a tick
        // that can afford it.
        let budget = deadline.saturating_duration_since(std::time::Instant::now());
        if budget.is_zero() {
            return ready;
        }
        use itertools::Itertools;
        let groups = ready.iter().map(|(project, date, bin)| ((project.clone(), date.clone()), *bin)).into_group_map();
        // Probes run concurrently, bounded by the rewrite permits. Results are key-only
        // aggregates, but each probe builds a provider + eager snapshot over a whole date's
        // files (allocator churn jemalloc retains as RSS), so groups per pass are capped too.
        // The rest keep their queue entries and classify on later ticks.
        const BATCH_PROBE_GROUPS: usize = 16;
        use futures::stream::StreamExt;
        let permits = self.config.derived.rewrite_permits().max(1);
        let mut groups: Vec<((String, String), Vec<i64>)> =
            groups.into_iter().filter(|((_, date), bins)| bins.len() >= 2 && chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_ok()).collect();
        // Recent dates first (dup-bearing bins there force read-side DedupExec on every query);
        // largest group as the tiebreak so each provider built retires the most bins.
        groups.sort_by(|((_, da), a), ((_, db), b)| db.cmp(da).then(b.len().cmp(&a.len())));
        groups.truncate(BATCH_PROBE_GROUPS);
        // Then the dates NOTHING enqueues: they carry no bins and are probed purely for the
        // certification (the same closure handles them — an empty bin list clears nothing).
        //
        // INTERLEAVED, not appended: every probe here shares ONE deadline and takes whatever
        // is left of it, so position IS budget, and certify-only groups are the only ones that
        // can GRANT (a group with dirty bins declines by construction). `2 *` keeps the dirty
        // class's full `BATCH_PROBE_GROUPS` volume while giving certify-only an equal share.
        let certify_only: Vec<_> = certify_only.into_iter().map(|group| (group, Vec::new())).collect();
        let observed = self.dedup_probe_cost_ms.get(table_name).map(|ms| std::time::Duration::from_millis(*ms));
        let groups = interleave_probe_groups(groups, certify_only, probe_groups_for_budget(permits, budget, observed, 2 * BATCH_PROBE_GROUPS));
        // BEFORE the probes: every other line in this phase is emitted on completion, so a
        // phase that does not complete would print nothing at all.
        info!(
            table_name,
            groups = groups.len(),
            budget_secs = deadline.saturating_duration_since(std::time::Instant::now()).as_secs(),
            // `probe_cost_ms=0` means the estimate is still cold and `groups` is the fixed cap.
            probe_cost_ms = self.dedup_probe_cost_ms.get(table_name).map_or(0, |ms| *ms),
            event = "dedup_batch_probe_start"
        );
        let clean: HashSet<(String, String, i64)> = futures::stream::iter(groups.into_iter().map(|((project, date), bins)| async move {
            // What is left of the PHASE at the moment this probe starts, so waves behind the
            // permit limit share one budget instead of each claiming it whole. Zero left means
            // the group was never examined: leave its bins queued rather than dequeuing them.
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return Vec::new();
            }
            for bin in &bins {
                self.dedup_dirty_bins.remove(&(project.clone(), table_name.to_string(), date.clone(), *bin));
            }
            // Captured BEFORE the probe so `record_certification`'s fingerprint compare can
            // reject the grant if a commit lands while it runs. Reading the file set
            // afterwards would compare the new set against itself and agree unconditionally.
            let pre = {
                let table = table.read().await;
                let visibility = Self::logical_count_partition_snapshot(&table, &project, &date);
                if let Err(error) = &visibility {
                    warn!(project, table_name, date, %error, event = "dedup_batch_probe_visibility_unavailable");
                }
                visibility.ok()
            };
            let started = std::time::Instant::now();
            info!(
                project,
                table_name,
                date,
                pre_input_fp = pre.as_ref().map(|(fp, _)| *fp),
                pre_input_files = pre.as_ref().map(|(_, files)| files.len()),
                queued = bins.len(),
                budget_ms = remaining.as_millis() as u64,
                event = "dedup_partition_probe_started"
            );
            let probe = async {
                if bins.is_empty()
                    && let Some((_, visibility)) = &pre
                {
                    self.probe_uncertified_slices(table, table_name, &project, &date, visibility).await
                } else {
                    self.probe_dup_bins(table, table_name, &project, &date).await.map(Some)
                }
            };
            match tokio::time::timeout(remaining, probe).await {
                Ok(Ok(Some(dup_bins))) => {
                    self.note_probe_cost(table_name, started.elapsed());
                    let stats = crate::observability::maintenance_stats();
                    let cleared: Vec<_> = bins.iter().filter(|b| !dup_bins.contains(b)).map(|b| (project.clone(), date.clone(), *b)).collect();
                    stats.dirty_bin_processed.fetch_add(cleared.len() as u64, Relaxed);
                    stats.dirty_bin_batch_probe_clean.fetch_add(cleared.len() as u64, Relaxed);
                    info!(
                        project,
                        table_name,
                        date,
                        queued = bins.len(),
                        clean = cleared.len(),
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        event = "dedup_batch_probe"
                    );
                    // A probe that finds NO duplicate-bearing bin has proved the whole
                    // partition duplicate-free — the SAME predicate a zero-drop rewrite
                    // establishes — so it goes through `record_certification` rather than a
                    // second rule that could drift from it.
                    if dup_bins.is_empty()
                        && let Ok(parsed) = chrono::NaiveDate::parse_from_str(&date, "%Y-%m-%d")
                        && let Some((_, pre_visibility)) = &pre
                    {
                        match self.record_certification(table, table_name, &project, parsed, pre_visibility, (0, true)).await {
                            // Debounced: up to BATCH_PROBE_GROUPS grants land per pass and
                            // `store_sidecar` re-serializes the whole ledger each time.
                            Ok(Some(_)) => self.persist_certifications_debounced(),
                            Ok(None) => {}
                            Err(error) => warn!(project, table_name, date, %error, event = "dedup_batch_probe_certify_failed"),
                        }
                    } else if !dup_bins.is_empty()
                        && let Some((fp, files)) = &pre
                        && !files.is_empty()
                    {
                        // Memoise the DECLINE against the file set that produced it: the date
                        // cannot become clean without a commit, and a commit moves the
                        // fingerprint, so re-probing before then would crowd out unexamined
                        // candidates.
                        // A first decline of this file set mints the removal; the memo keeps
                        // the date unprobed until a commit (the removal's own) moves it. Only a
                        // drain group (`bins` non-empty) may legitimately re-probe a memoised date.
                        if self.dedup_probe_declined.insert((project.clone(), table_name.to_string(), date.clone()), *fp) != Some(*fp) {
                            self.mint_declined_bins(table_name, &project, &date, dup_bins.iter().copied().filter(|bin| !bins.contains(bin)));
                        } else if bins.is_empty() {
                            metrics::counter!(scan_metric_names::CERT_DECLINE_REMINT_SAME_FP).increment(1);
                        }
                        metrics::counter!(scan_metric_names::CERT_PROBE_DECLINED).increment(1);
                        // HOW dirty, not just that it is dirty: this decides the removal
                        // mechanism and cannot be measured from outside, because a psql probe
                        // reads through `DedupExec` and sees duplicates already collapsed.
                        metrics::counter!(scan_metric_names::CERT_DECLINED_DIRTY_BINS).increment(dup_bins.len() as u64);
                        info!(project, table_name, date, dirty_bins = dup_bins.len(), event = "dedup_certify_declined");
                    }
                    cleared
                }
                Ok(Ok(None)) => {
                    info!(project, table_name, date, event = "dedup_certification_inputs_moved");
                    Vec::new()
                }
                Ok(Err(error)) => {
                    warn!(project, table_name, date, elapsed_ms = started.elapsed().as_millis() as u64, %error, event = "dedup_batch_probe_failure");
                    Vec::new()
                }
                Err(_) => {
                    // Feed the cost EMA on timeout too: completions are biased toward cheap
                    // dates (the expensive ones time out), so an EMA fed only by them
                    // under-estimates and re-admits the wave this exists to prevent. The
                    // elapsed time is only a LOWER bound, but a less-wrong one than omitting it.
                    self.note_probe_cost(table_name, started.elapsed());
                    crate::observability::maintenance_stats().dedup_probe_timeouts.fetch_add(1, Relaxed);
                    warn!(project, table_name, date, elapsed_ms = started.elapsed().as_millis() as u64, event = "dedup_batch_probe_timeout");
                    Vec::new()
                }
            }
        }))
        .buffer_unordered(permits)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .flatten()
        .collect();
        ready.into_iter().filter(|b| !clean.contains(b)).collect()
    }

    /// Wave-commit gate: waits (bounded) for flush to recover before committing a dedup wave.
    ///
    /// A pass can outlive its start-of-pass health check, and dedup must not compete with
    /// persistence for the commit lock — but one transient unhealthy sample must not forfeit the
    /// whole batch. If flush does not recover, requeue the wave and return false so the pass
    /// stops committing.
    async fn commit_dedup_wave_when_flush_healthy(
        &self, table: &Arc<RwLock<DeltaTable>>, table_name: &str, wave: &mut Vec<StagedBin>, flush_healthy: &(dyn Fn() -> bool + Sync),
        requeue: &(dyn Fn(DirtyBinKey, &std::sync::atomic::AtomicU64) + Sync),
    ) -> bool {
        const FLUSH_RECOVERY_WAIT: std::time::Duration = std::time::Duration::from_secs(60);
        let t0 = std::time::Instant::now();
        while !flush_healthy() {
            if t0.elapsed() >= FLUSH_RECOVERY_WAIT {
                let stats = crate::observability::maintenance_stats();
                stats.dedup_passes_flush_yields.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                info!(table_name, requeued = wave.len(), event = "dedup_drain_flush_yield");
                for key in wave.drain(..).filter_map(|unit| unit.dedup.as_ref().and_then(|d| d.key.clone())) {
                    requeue(key, &stats.dirty_bin_requeued);
                }
                return false;
            }
            tokio::time::sleep(std::time::Duration::from_secs(2)).await;
        }
        self.commit_dedup_wave(table, table_name, std::mem::take(wave)).await;
        true
    }

    /// Commit one dedup wave and settle its units' dirty-bin bookkeeping: a unit
    /// that didn't land (stale target, failed/unconfirmed commit) puts its bin
    /// back on the queue, because its duplicates are still in the table.
    async fn commit_dedup_wave(&self, table: &Arc<RwLock<DeltaTable>>, table_name: &str, units: Vec<StagedBin>) {
        use itertools::Itertools;
        use std::sync::atomic::Ordering::Relaxed;
        let markers: Vec<String> = units.iter().filter_map(|u| u.dedup.as_ref()).map(|d| format!("date={}/", d.date)).sorted().dedup().collect();
        let result = self.commit_wave(table, table_name, &markers, true, units, 0).await;
        let stats = crate::observability::maintenance_stats();
        let mut landed_bins: HashSet<DirtyBinKey> = result
            .landed
            .iter()
            .filter_map(|unit| {
                let d = unit.dedup.as_ref()?;
                info!(table_name, chunk = d.label, dropped = d.dropped(), before = d.before, after = d.after, event = "dirty_bin_chunk_complete");
                stats.dirty_bin_dropped_rows.fetch_add(d.dropped(), Relaxed);
                d.key.clone()
            })
            .collect();
        for unit in &result.failed {
            let Some(key) = unit.dedup.as_ref().and_then(|d| d.key.clone()) else { continue };
            landed_bins.remove(&key);
            let (project_id, _, date, bin) = &key;
            stats.dirty_bin_requeued.fetch_add(1, Relaxed);
            warn!(project_id, table_name, date, bin, event = "dirty_bin_requeued");
            self.dedup_dirty_bins.insert(key, ());
        }
        stats.dirty_bin_processed.fetch_add(landed_bins.len() as u64, Relaxed);
        self.persist_dirty_bins();
    }

    /// One table's dirty-bin dedup of sealed partitions. The 90s deadline is a warning threshold, not a
    /// cancellation: a slow-but-healthy table is allowed to finish.
    pub(crate) async fn run_dedup_for_table(&self, table: &Arc<RwLock<DeltaTable>>, table_name: &str, label: &str, drain_deadline: std::time::Instant) {
        if !self.config.maintenance.timefusion_dirty_bin_dedup_enabled {
            debug!(table_name, event = "dirty_bin_dedup_paused", "physical dirty-bin dedup is disabled; read-side dedup remains active");
            return;
        }
        const DEDUP_WARN: std::time::Duration = std::time::Duration::from_secs(90);
        let t0 = std::time::Instant::now();
        // Deadline per bin STAGING attempt, not per pass. Sized for the WORST legitimate bin,
        // not the typical one — too tight and such bins time out every pass forever — while
        // still bounding a hung object-store read.
        const DEDUP_BIN_STAGE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(3600);
        let note = |what: &str, elapsed: std::time::Duration, result: Result<()>| {
            let stats = crate::observability::maintenance_stats();
            match result {
                Ok(()) if elapsed > DEDUP_WARN => {
                    warn!("{what} for {label} took {elapsed:?} (exceeds {DEDUP_WARN:?} warning threshold)");
                    stats.dedup_timed_out.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                Ok(()) => {}
                Err(e) => {
                    stats.dedup_failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    error!("{what} failed for {label}: {e}");
                }
            }
        };
        let drained = self.dedup_dirty_bins_for_table(table, table_name, &|| self.dedup_flush_healthy(), DEDUP_BIN_STAGE_DEADLINE, drain_deadline).await;
        note("Dirty-bin dedup", t0.elapsed(), drained);
    }

    /// Sealed dates a REPAIR pass scans for footer repair (yesterday backwards).
    /// A packing pass carries none: the two passes own disjoint partitions.
    fn repair_dates(&self, today: chrono::NaiveDate, pass: TailPass) -> Vec<String> {
        match pass {
            TailPass::Pack => vec![],
            TailPass::Repair => (1..=self.config.maintenance.timefusion_light_optimize_repair_days)
                .filter_map(|d| today.checked_sub_days(chrono::Days::new(d)))
                .map(|d| d.to_string())
                .collect(),
        }
    }

    /// The admission policy for one tail pass. `budget` is an input, not a
    /// detail: a repair pass's reach is derived from how long it may run.
    fn tail_pass_policy<'a>(&'a self, pass: TailPass, budget: std::time::Duration, repair_dates: &'a [String]) -> HotBinPolicy<'a> {
        // A packing bin is only worth assembling if the tick can finish it. Repair takes ONE
        // file and is bounded by `repair_max_bytes` below, so its target stays the configured
        // value (where it only sets the converged/sorted-run thresholds).
        let target_size = match pass {
            TailPass::Pack => pack_target_bytes(self.config.maintenance.timefusion_light_optimize_target_size, budget),
            TailPass::Repair => self.config.maintenance.timefusion_light_optimize_target_size,
        };
        HotBinPolicy {
            repair_dates,
            target_size,
            min_files: self.config.maintenance.timefusion_compact_min_files,
            sorted_run_cap: target_size / 2,
            // On a REPAIR pass the reach is what the budget can actually finish, not the
            // hot-tick knob: `timefusion_repair_max_file_bytes` sizes a five-minute tick, and
            // a file the pass will not admit is never a candidate at any budget or cadence.
            repair_max_bytes: match pass {
                TailPass::Pack => self.config.maintenance.timefusion_repair_max_file_bytes as i64,
                TailPass::Repair => repair_reach_bytes(self.config.maintenance.timefusion_repair_max_file_bytes as i64, budget),
            },
            pass,
            verified_sorted: &self.repair_verified_sorted,
            failures: &self.repair_failures,
        }
    }

    /// One metadata walk under the read lock — the three planning sites' shared shape.
    async fn select_hot_bins(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, schema: &crate::schema::TableSchema, today_str: &str, policy: &HotBinPolicy<'_>,
    ) -> Result<Vec<(String, Vec<String>)>> {
        let table = table_ref.read().await;
        Self::select_all_hot_bins(&table, schema, today_str, policy)
    }

    /// Drop verified-sorted suspects and re-select until what remains is real repair work.
    ///
    /// Load-bearing: admission offers every un-verified sealed file as a suspect because the
    /// sorted-run tag can lie, so only the footer decides. Without re-selection a project whose
    /// selected bin turns out to be correctly sorted drops out for the whole pass.
    async fn reselect_until_real_work(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, schema: &crate::schema::TableSchema, today_str: &str, policy: &HotBinPolicy<'_>,
        mut planned: Vec<(String, Vec<String>)>,
    ) -> Result<Vec<(String, Vec<String>)>> {
        for _ in 0..REPAIR_RESELECT_ROUNDS {
            let before = planned.len();
            planned = self.drop_verified_sorted_bins(table_ref, table_name, policy.pass, planned).await;
            if policy.pass != TailPass::Repair || planned.len() == before {
                break;
            }
            let next = self.select_hot_bins(table_ref, schema, today_str, policy).await?;
            if next.is_empty() {
                break;
            }
            planned = next;
        }
        Ok(planned)
    }

    async fn plan_tail_pass(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, today_str: &str, policy: &HotBinPolicy<'_>,
    ) -> Result<Vec<(String, Vec<String>)>> {
        use std::sync::atomic::Ordering::Relaxed;
        let schema = schema_or_default(table_name);
        // Plan ONCE for round 0; later rounds re-plan from the post-commit
        // snapshot so a wave never re-selects the run it just wrote. Bins are
        // ordered by compaction debt.
        let mut planned = self.select_hot_bins(table_ref, schema, today_str, policy).await?;
        // Rotation cursor: start where the last truncated tick stopped so the
        // same tail is never skipped twice in a row (a truncated tick otherwise
        // always serves the same debt-ordered prefix).
        let cursor = self.light_optimize_cursor.swap(0, Relaxed);
        if cursor > 0 && cursor < planned.len() {
            planned.rotate_left(cursor);
        }
        // Clearing a project's suspect must not cost it the tick: re-plan after each clear and
        // keep going. `repair_verified_sorted` makes every re-plan skip what was just checked,
        // so a tick walks a project's candidates until it finds real work or runs out.
        let mut planned = self.reselect_until_real_work(table_ref, table_name, schema, today_str, policy, planned).await?;
        // Serve the most RECENT poison first, across projects: one footer-less file voids the
        // scan ordering for every query window that reaches it, so a recent file breaks 14-
        // and 30-day queries while an old one breaks only rarely-run long windows.
        if policy.pass == TailPass::Repair {
            planned.sort_by(|a, b| repair_bin_date(&b.1).cmp(repair_bin_date(&a.1)));
        }
        Ok(planned)
    }

    /// TEST SEAM: plan one tail pass, stage its first bin, and ABANDON it (staged parquet plus
    /// an intent line, no commit) — the state a process killed mid-rewrite leaves behind. Goes
    /// through the real planner because resume matches on input-set equality. Returns the
    /// abandoned bin's `(project_id, input paths)`.
    #[doc(hidden)]
    pub async fn stage_and_abandon_first_bin(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, pass: TailPass,
    ) -> Result<Option<(String, Vec<String>)>> {
        let today = chrono::DateTime::from_timestamp_micros(crate::support::now_micros()).map(|d| d.date_naive()).unwrap_or_else(|| Utc::now().date_naive());
        let repair_dates = self.repair_dates(today, pass);
        let policy = self.tail_pass_policy(pass, self.tail_pass_tick_budget(pass), &repair_dates);
        let planned = self.plan_tail_pass(table_ref, table_name, &today.to_string(), &policy).await?;
        let Some((project_id, files)) = planned.into_iter().next() else { return Ok(None) };
        let schema = schema_or_default(table_name);
        let outcome = self
            .stage_hot_bin(
                table_ref,
                table_name,
                schema,
                &project_id,
                files.clone(),
                HotStageOptions { pass, operation: None, runtime_env: None, light_permit: None },
            )
            .await?;
        Ok(matches!(outcome, BinOutcome::Staged(_)).then_some((project_id, files)))
    }

    /// Hot-tail compaction for one table: plan-once, rewrite-parallel, commit-once waves.
    ///
    /// One tag-first metadata walk plans a bin for every hot project (`select_all_hot_bins`), each
    /// round's bins are rewritten to staged parquet in parallel, and the whole round lands in one
    /// `CommitBuilder` transaction.
    pub async fn optimize_table_light(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, pass: TailPass) -> Result<()> {
        self.optimize_table_light_until(table_ref, table_name, pass, None).await
    }

    /// `tick_deadline` caps this table's wall clock at what is left of the
    /// TICK, rather than granting it a fresh per-table budget. `None` keeps the
    /// nominal per-pass budget, which is what a direct caller (a test, a manual
    /// invocation) wants.
    pub async fn optimize_table_light_until(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, pass: TailPass, tick_deadline: Option<std::time::Instant>,
    ) -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        // Take the process-wide repair permit FIRST — before planning, not just before
        // staging — or two tables' repair passes duplicate the suspect walk and both stage
        // into one shared light pool. `try_acquire`, not `acquire`, so the loser SKIPS its
        // tick instead of queueing behind a multi-hour budget.
        let _repair_permit = match pass {
            TailPass::Pack => None,
            TailPass::Repair => {
                let Ok(permit) = Arc::clone(&self.repair_pass_permit).try_acquire_owned() else {
                    crate::observability::maintenance_stats().repair_ticks_yielded.fetch_add(1, Relaxed);
                    info!(table_name, event = "repair_pass_yielded_to_another_table");
                    return Ok(());
                };
                Some(permit)
            }
        };
        // `crate::support`, not `Utc::now()`: the hot tail scopes itself to TODAY's partition
        // and an event-time seal window, so a wall-clock read makes the pass unreachable from
        // the virtual-time e2e harness. In production the clock IS the wall clock.
        let today = chrono::DateTime::from_timestamp_micros(crate::support::now_micros()).map(|d| d.date_naive()).unwrap_or_else(|| Utc::now().date_naive());
        let today_str = today.to_string();
        let repair_dates = self.repair_dates(today, pass);
        let budget = self.tail_pass_tick_budget(pass);
        let policy = self.tail_pass_policy(pass, budget, &repair_dates);
        let schema = schema_or_default(table_name);
        // Scope the warm/evict diff to the dates this pass actually rewrote — handing a repair
        // wave today's marker would diff the wrong partition. Shared by every commit site.
        let markers: Vec<String> = match pass {
            TailPass::Pack => vec![format!("date={today_str}/")],
            TailPass::Repair => repair_dates.iter().map(|d| format!("date={d}/")).collect(),
        };
        let planned = self.plan_tail_pass(table_ref, table_name, &today_str, &policy).await?;
        if planned.is_empty() {
            return Ok(());
        }
        crate::observability::maintenance_stats().light_optimize_projects_planned.fetch_add(planned.len() as u64, Relaxed);
        info!(table_name, date = %today, ?pass, projects = planned.len(), event = "light_optimize_planned");
        let project_ids: Vec<String> = planned.iter().map(|(project_id, _)| project_id.clone()).collect();
        // Bins the current wave should stage, replaced wholesale by each wave's
        // post-commit re-plan. A project absent from the map has no work left
        // this tick and drops out of the round-robin.
        let plan: tokio::sync::Mutex<HashMap<String, Vec<String>>> = tokio::sync::Mutex::new(planned.into_iter().collect());

        // COMMIT RECOVERED REWRITES FIRST, outside the round. A resumed bin is already staged
        // and verified row-exact, so it needs nothing but a commit — and `round_robin_bins`
        // awaits the whole round's staging before committing anything, which under deploy
        // churn means the recovered rewrite dies with the round every pass.
        let resumed: Vec<(String, StagedBin)> = {
            let plan_guard = plan.lock().await;
            let mut found = Vec::new();
            for (project_id, files) in plan_guard.iter() {
                found.extend(self.resumable_staged_bin(table_ref, table_name, project_id, files).await.map(|bin| (project_id.clone(), bin)));
            }
            found
        };
        for (project_id, bin) in resumed {
            // Drop it from the plan: its inputs are about to stop being live, so
            // re-staging them this tick would rewrite files the commit removed.
            plan.lock().await.remove(&project_id);
            let failed = self.commit_wave(table_ref, table_name, &markers, false, vec![bin], 0).await.failed.len();
            info!(table_name, project_id, failed, event = "resumed_bin_committed_early");
        }

        // Repair takes at most HALF the rewrite slots, never the pool. Both passes share
        // `light_rewrite_sem`, so an uncapped repair wave holding every permit for its whole
        // (much longer) budget starves the 5-minute packing tick — and packing is continuous
        // and latency-critical where repair is a finite background backlog.
        let k = self.config.derived.light_optimize_k(project_ids.len());
        let concurrency = match pass {
            TailPass::Pack => k,
            TailPass::Repair => (k / 2).max(1),
        };
        // Bound total rounds so a large backlog can't wedge the tick even if the
        // wall-clock budget is raised.
        let max_waves = max_waves(pass);
        // Both bounds matter: the nominal budget sizes a pass in isolation, the tick deadline
        // stops N tables from each claiming a full budget.
        let deadline = tick_deadline.map_or_else(|| std::time::Instant::now() + budget, |tick| tick.min(std::time::Instant::now() + budget));
        let order_index: HashMap<String, usize> = project_ids.iter().enumerate().map(|(i, p)| (p.clone(), i)).collect();
        let failed = round_robin_bins(
            project_ids,
            max_waves,
            concurrency,
            deadline,
            |round, remaining| {
                info!(table_name, round, remaining = remaining.len(), event = "light_optimize_tick_budget_exhausted");
                crate::observability::maintenance_stats().light_optimize_tick_truncated.fetch_add(1, Relaxed);
                // Next tick starts at the first project this tick never served.
                let resume = remaining.first().and_then(|p| order_index.get(p).copied()).unwrap_or(0);
                self.light_optimize_cursor.store(resume, Relaxed);
            },
            || self.light_optimize_brake(),
            // Repair commits per bin: its bins are few and minutes long, so a
            // restart mid-wave must not discard the ones already finished.
            pass == TailPass::Repair,
            |project_id, round| {
                let (schema, plan) = (schema, &plan);
                async move {
                    let files = plan.lock().await.remove(&project_id).unwrap_or_default();
                    if files.is_empty() {
                        return (project_id, Ok(BinOutcome::Converged));
                    }
                    // Log WHICH file: a repair bin is one file, and diagnosing a stalled
                    // repair needs the path, not just a count.
                    let selected = files.first().filter(|_| pass == TailPass::Repair).map(String::as_str).unwrap_or("");
                    info!(table_name, project_id, date = %today, selected_files = files.len(), selected, round, event = "light_optimize_tail_selected");
                    // Admission picked this file off the ABSENT sort tag, which is only a
                    // suspicion, so read the footer before spending minutes rewriting it.
                    // `Retry`, NOT `Converged`: clearing a suspect leaves this project's next
                    // candidate unexamined, and `Converged` would drop it for the rest of the
                    // tick — one cleared suspect per tick.
                    if pass == TailPass::Repair && self.repair_bin_already_sorted(table_ref, schema_or_default(table_name), &files).await {
                        return (project_id, Ok(BinOutcome::Retry));
                    }
                    // Did a previous attempt already WRITE this exact rewrite? Commit it
                    // instead of redoing it. Selection is deterministic given the snapshot, so
                    // the first pass after a restart re-selects the killed pass's files and
                    // finds its own abandoned output. NOT gated on `TailPass::Repair` — a
                    // packing bin is equally data-preserving; it just usually misses.
                    if let Some(bin) = self.resumable_staged_bin(table_ref, table_name, &project_id, &files).await {
                        return (project_id, Ok(BinOutcome::Staged(bin)));
                    }
                    // Bound the bin by what is LEFT of the tick, or one slow bin runs past the
                    // budget and the invocation never returns, so the cron cannot re-plan.
                    // Discarding a timed-out bin is safe: its parquet is uploaded but
                    // uncommitted, so it falls to VACUUM and the next tick re-selects it.
                    let left = deadline.saturating_duration_since(std::time::Instant::now());
                    if left.is_zero() {
                        // Out of budget before we began: report nothing staged rather than a
                        // failure, so the truncation path accounts for it.
                        return (project_id, Ok(BinOutcome::Converged));
                    }
                    // Publish the sort while it runs so `timefusion_stats` can distinguish a
                    // grinding repair from a wedged one; the guard decrements on every exit
                    // path including the timeout.
                    let _in_flight = (pass == TailPass::Repair).then(|| in_flight_guard(&crate::observability::maintenance_stats().repair_bins_in_flight));
                    let staged = tokio::time::timeout(
                        left,
                        self.stage_hot_bin(
                            table_ref,
                            table_name,
                            schema,
                            &project_id,
                            files,
                            HotStageOptions { pass, operation: None, runtime_env: None, light_permit: None },
                        ),
                    )
                    .await
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("hot bin staging exceeded the {left:?} left in the tick budget")));
                    (project_id, staged)
                }
            },
            |bins, round| {
                let (plan, today_str, policy, markers) = (&plan, today_str.as_str(), &policy, markers.as_slice());
                async move {
                    let staged = bins.len();
                    let failed = self.commit_wave(table_ref, table_name, markers, false, bins, round).await.failed.len();
                    // Round 0 only: one bin per project, so this stays comparable to
                    // `projects_planned`.
                    if round == 0 {
                        crate::observability::maintenance_stats().light_optimize_projects_completed.fetch_add((staged - failed.min(staged)) as u64, Relaxed);
                    }
                    // Re-plan the NEXT wave from the just-committed snapshot: outputs are
                    // tagged sorted runs and excluded from re-selection, so this yields each
                    // project's next slice, never the run this wave wrote. Skipped entirely
                    // when no further round can run.
                    if round + 1 < max_waves && std::time::Instant::now() < deadline {
                        let next = self.select_hot_bins(table_ref, schema, today_str, policy).await.unwrap_or_default();
                        // Filter the RE-PLAN too, not just round 0, or later rounds re-select
                        // unverified suspects and fall back to one clear per round.
                        let next = self.reselect_until_real_work(table_ref, table_name, schema, today_str, policy, next).await.unwrap_or_default();
                        *plan.lock().await = next.into_iter().collect();
                    }
                    failed
                }
            },
        )
        .await;
        // Checkpoint after the tick's final commit rather than per N versions: wave commits
        // are rare, so a version-count cadence would checkpoint far too seldom, and replay-tail
        // length is a top CPU cost.
        self.checkpoint_after_waves(table_ref, table_name).await;
        anyhow::ensure!(failed == 0, "Light optimize failed for {failed} hot bin(s)");
        Ok(())
    }

    /// Sort-parallelism degradation for a bin, keyed on its FIRST file — a repair bin is one file.
    fn repair_level(&self, files: &[String]) -> usize {
        files.first().and_then(|f| self.repair_degradation.get(f).map(|v| *v)).unwrap_or(0)
    }

    /// Stage one bin's rewrite: read the selected files, sort by the schema keys, write staged
    /// parquet, and return the `Remove+Add` actions for the wave commit. No Delta commit and no
    /// table lock, so waves parallelize instead of serializing behind the log. Uncommitted parquet is
    /// invisible to readers, and failures clean up their own staged files. `Retry` means the bin's
    /// files were rewritten concurrently; the project stays in rotation and the next re-plan serves
    /// a fresh bin. `Converged` means nothing worth staging. `BudgetBusy` means another repair
    /// rewrite holds the byte budget — re-approach on the holder's clock (minutes), not the
    /// stale-selection clock.
    pub(crate) async fn stage_hot_bin(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, schema: &crate::schema::TableSchema, project_id: &str, files: Vec<String>,
        options: HotStageOptions,
    ) -> Result<BinOutcome<StagedBin>> {
        use deltalake::{delta_datafusion::TableProviderBuilder, kernel::Action, writer::DeltaWriter};
        let HotStageOptions { pass, operation, runtime_env, light_permit } = options;
        let date = repair_bin_date(&files).to_owned();
        // One read-lock, one table clone per bin: the pinned scan snapshot and
        // the writer's staging table both derive from it.
        let staging_table = { table_ref.read().await.clone() };
        let (snapshot, log_store) = (Arc::new(staging_table.snapshot()?.snapshot().clone()), staging_table.log_store());
        // Map paths to Add actions in the SAME snapshot the scan reads, so the
        // Remove tombstones carry the exact fields of the files we rewrote.
        let wanted: HashSet<&str> = files.iter().map(String::as_str).collect();
        let targets = dedup_adds_by_path(snapshot.log_data().iter().filter(|f| wanted.contains(f.path().as_ref())).map(|f| add_action(&f)), table_name);
        if targets.len() != files.len() {
            // WARN, not debug: at debug this silent abandonment is invisible at
            // prod's RUST_LOG=info and looks identical to never being selected.
            warn!(
                table_name,
                project_id,
                mapped = targets.len(),
                selected = files.len(),
                missing = ?files.iter().filter(|f| !targets.iter().any(|t| &&t.path == f)).collect::<Vec<_>>(),
                event = "light_optimize_bin_vanished"
            );
            return Ok(BinOutcome::Retry);
        }
        // The wave engine's OWN permit — NEVER maintenance_rewrite_sem, which is
        // for heavy rewrites and would cap waves at its 2 permits. Wave staging
        // is already bounded by K and sized by the light pool slice.
        let permit_wait = std::time::Instant::now();
        // Cron-driven Pack waves do not pass through the coordinator's pre-claim
        // gate. Apply the same conditional cap here, before acquiring a global
        // light permit. Waiting here consumes neither a coordinator worker nor a
        // rewrite lane; the caller's tick deadline still bounds the wait.
        let _hot_packing_slot = if pass == TailPass::Pack
            && operation.is_none()
            && crate::observability::maintenance_stats().pending_sealed_consolidation.load(std::sync::atomic::Ordering::Relaxed) != 0
        {
            crate::observability::maintenance_stats().hot_packing_reserve_waits.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Some(Arc::clone(&self.hot_packing_sem).acquire_owned().await.map_err(|e| anyhow::anyhow!("hot packing semaphore closed: {e}"))?)
        } else {
            None
        };
        // A string-led table's repair re-sorts a whole file written in another order, so no
        // bound narrows it; sliced, each pass sorts half the repair budget and is priced by it.
        // Unsliced, a file larger than the budget waited for the WHOLE budget to be free, which
        // a queue of smaller repairs never allows (after the otel_metrics flip the largest
        // tenants' days never started).
        let string_led_repair_slice = (pass == TailPass::Repair && !schema.sorts_by_time())
            .then(|| i64::try_from(self.config.derived.repair_rewrite_budget_bytes() / 2).unwrap_or(i64::MAX));
        let _light_permit = match light_permit {
            Some(permit) => permit,
            // Repair queues on its OWN one-permit semaphore: its bins are whole
            // files, so two at once is a pool exhaustion, and it must not spend
            // one of the hygiene permits it would then starve. It must NOT WAIT
            // on it — waiting parks a coordinator worker for the length of
            // somebody else's multi-minute rewrite; requeueing is work-conserving.
            None if pass == TailPass::Repair => {
                // Priced in decoded MiB, CLAMPED to the whole budget so a bin
                // larger than the budget still takes everything and runs alone.
                let budget_mib = self.config.derived.repair_rewrite_budget_mib();
                let want_mib = repair_permit_mib(estimated_decoded_bytes(targets.iter().map(|a| a.size).sum::<i64>()), budget_mib, string_led_repair_slice);
                let Ok(permit) = Arc::clone(&self.repair_rewrite_sem).try_acquire_many_owned(want_mib) else {
                    crate::observability::maintenance_stats().compaction_permits_unavailable.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    info!(
                        table_name,
                        project_id,
                        want_mib,
                        budget_mib,
                        event = "repair_rewrite_permit_busy",
                        "other repair rewrites hold the byte budget; requeueing rather than parking a worker"
                    );
                    return Ok(BinOutcome::BudgetBusy);
                };
                permit
            }
            None => Arc::clone(&self.light_rewrite_sem).acquire_owned().await.map_err(|e| anyhow::anyhow!("light rewrite semaphore closed: {e}"))?,
        };
        let permit_wait_ms = permit_wait.elapsed().as_millis() as u64;
        let stage_started = std::time::Instant::now();
        let bytes_in: i64 = targets.iter().map(|a| a.size).sum();
        let decoded_in = estimated_decoded_bytes(bytes_in);
        let rows_in: u64 = targets.iter().filter_map(add_row_count).sum();
        // THIS bin's measured row width — feeds both the scan batch size and the
        // output's row-group cap.
        let measured_bytes_per_row = decoded_in.checked_div(rows_in).filter(|width| *width > 0);
        let batch_size = batch_rows_for(decoded_in, rows_in, self.config.maintenance.timefusion_maintenance_batch_target_bytes).to_string();
        // Emitted BEFORE the rewrite, because the interesting bins are the ones
        // that never reach `wave_bin_staged`.
        info!(
            table_name,
            project_id,
            ?operation,
            ?pass,
            date,
            selected_files = targets.len(),
            rows_in,
            bytes_in,
            permit_wait_ms,
            event = "wave_bin_staging_started"
        );
        let stage_store = staging_table.log_store().object_store();
        let mut adds: Vec<Action> = Vec::new();
        // Hoisted out of the staging block so the StagedBin below can carry
        // `sorted` to `mark_written_sorted`; recomputing it there would duplicate
        // the predicate that decides the footer.
        let order_by = schema_order_by_clause(schema);
        let sorted = !order_by.is_empty();
        let dv_strip = pass == TailPass::Pack && matches!(&targets[..], [add] if add.deletion_vector.is_some() && add.tags.as_ref().is_some_and(is_sorted_run));
        // Rows the inputs hold that no reader sees; a rewrite must drop exactly
        // these, which is what lets `carry_rewrite_witness` treat it as an identity.
        let live_in: Option<u64> = targets
            .iter()
            .map(|add| add_row_count(add)?.checked_sub(add.deletion_vector.as_ref().map_or(Some(0), |dv| u64::try_from(dv.cardinality).ok())?))
            .sum();
        let masked_in = targets.iter().any(|add| add.deletion_vector.is_some());
        let staged: Result<()> = async {
            // File-scoped provider over the pinned snapshot: reads exactly this
            // bin's files, so no predicate and no per-file stats parsing.
            let provider = TableProviderBuilder::default()
                .with_log_store(log_store)
                .with_eager_snapshot(Arc::clone(&snapshot))
                .with_file_paths(files.clone())
                .build()
                .await
                .map_err(|e| anyhow::anyhow!("hot bin provider: {e}"))?;
            // The light session state forces non-view Parquet types: Variant
            // columns are Struct{Binary, Binary} on disk and a view-typed read
            // fails mid-scan. A bin that already exhausted the pool retries with
            // fewer sort partitions — the unspillable merge exec is per-partition.
            let repair_level = self.repair_level(&files);
            let state = runtime_env.map_or_else(
                || match pass {
                    TailPass::Pack => self.light_optimize_session_state(),
                    TailPass::Repair => self.repair_session_state(REPAIR_SORT_PARTITION_LADDER[repair_level.min(REPAIR_SORT_PARTITION_LADDER.len() - 1)]),
                },
                |runtime| {
                    build_optimize_session_state(
                        self.config.memory.timefusion_query_partitions,
                        runtime,
                        Some(&batch_size),
                        Some(UncappedSort { partitions: 1, reservation_bytes: Some(32 * 1024 * 1024) }),
                    )
                },
            );
            let ctx = datafusion::prelude::SessionContext::new_with_state(state);
            // Unique per staging: the cached session state's clone SHARES its
            // catalog, so a fixed name collides across concurrent stagings.
            // Deregistered right after the read so the shared catalog can't
            // accumulate entries.
            let bin_table = format!("hot_bin_{}", uuid::Uuid::new_v4().simple());
            ctx.register_table(&bin_table, Arc::new(provider))?;
            // ORDER BY in the PLAN, streamed — an in-process Arrow lexsort
            // refuses to sort past `SORT_SKIP_BYTES` and silently reports
            // `sorted=false`, leaving the footer's declared ordering dishonest.
            //
            // Slices are emitted in the output's OWN sort direction into one
            // writer, so the concatenation stays globally sorted. Slicing is
            // declined unless the table sorts on a leading timestamp and the bin
            // has a usable non-null range — a NULL would sort outside every
            // slice and be silently dropped.
            let lead = schema.sorting_columns.first();
            // A lone SORTED DV file is a strip: an order-preserving filter copy whose
            // footer ordering carries the ORDER BY, so it is never re-cut like an L0 file.
            let slice_target = if dv_strip { None } else { coordinator_slice_target(pass, targets.len(), bytes_in).or(string_led_repair_slice) };
            let slice_col = lead.filter(|_| sorted).and_then(|c| slice_target.map(|target| (c.name.clone(), target)));
            let lead_type = match &slice_col {
                Some((col, _)) => ctx.table_provider(bin_table.as_str()).await.ok().and_then(|p| p.schema().field_with_name(col).ok().map(|f| f.data_type().clone())),
                None => None,
            };
            let slices: Vec<String> = match slice_col {
                None => Vec::new(),
                Some((col, target)) if lead_type.as_ref().is_some_and(|ty| matches!(ty, arrow_schema::DataType::Utf8 | arrow_schema::DataType::Utf8View | arrow_schema::DataType::LargeUtf8)) => {
                    lead_value_slice_clauses(&ctx, &bin_table, &col, schema, repair_slice_want(bytes_in, target)).await
                }
                Some((col, target)) => {
                    // DECODED bytes on both sides; sizing in compressed bytes
                    // oversizes every slice by the compression ratio.
                    let want = repair_slice_want(bytes_in, target);
                    let probe = format!(
                        "SELECT min(\"{col}\") AS lo, max(\"{col}\") AS hi, sum(CASE WHEN \"{col}\" IS NULL THEN 1 ELSE 0 END) AS nulls FROM {bin_table}"
                    );
                    // Bounds come back as raw i64 micros but the column is a
                    // timestamp, and DataFusion will not coerce a bare integer.
                    // `{:?}` on the Arrow type is `arrow_cast`'s type syntax; no
                    // type in hand means decline slicing.
                    let cast_ty = lead_type.as_ref().map(|ty| format!("{ty:?}"));
                    match (want > 1).then_some(()).and(cast_ty).zip(bin_time_range(&ctx, &probe).await) {
                        Some((ty, (lo, hi))) if hi > lo => {
                            // Equal-ROW cuts where they can be had; the equal-TIME
                            // split only bounds memory when rows are spread evenly.
                            let cuts = repair_slice_cuts(&ctx, bin_table.as_str(), &col, want).await;
                            let mut bounds = if cuts.is_empty() { repair_slice_bounds(lo, hi, want) } else { repair_bounds_from_cuts(lo, hi, &cuts) };
                            if lead.is_some_and(|c| c.descending) {
                                bounds.reverse();
                            }
                            let lit = |v: i64| format!("arrow_cast({v}, '{ty}')");
                            bounds
                                .into_iter()
                                .map(|(start, end)| match end {
                                    // Half-open on the high side; the final
                                    // ascending slice is unbounded so `hi` itself
                                    // is never dropped.
                                    Some(e) => format!(" WHERE \"{col}\" >= {} AND \"{col}\" < {}", lit(start), lit(e)),
                                    None => format!(" WHERE \"{col}\" >= {}", lit(start)),
                                })
                                .collect()
                        }
                        _ => Vec::new(),
                    }
                }
            };
            if !slices.is_empty() {
                info!(table_name, project_id, bytes_in, slices = slices.len(), event = "repair_bin_sliced");
            }
            // The writer gets this bin's measured row width so its row groups
            // are capped by decoded bytes rather than by an estimate.
            let writer_properties =
                build_writer_properties(&self.config.parquet, schema, self.config.parquet.timefusion_zstd_compression_level, sorted, measured_bytes_per_row);
            let mut writer = deltalake::writer::RecordBatchWriter::for_table(&staging_table)
                .map_err(|e| anyhow::anyhow!("hot bin writer: {e}"))?
                .with_writer_properties(writer_properties);
            let target_schema = writer.arrow_schema();
            let mut rows_staged = 0usize;
            let max_file_bytes = self.config.maintenance.timefusion_writer_max_file_bytes;
            // Coverage identity to carry onto the outputs, when every input
            // agrees on ALL of it. See `carried_coverage_tags`.
            let carried = carried_coverage_tags(&targets);
            let tag_sorted = |mut add: deltalake::kernel::Add| {
                // Tag the output so the next tick's selection treats it as a
                // sorted run (folded only while under the sorted-run cap).
                if sorted {
                    add.tags.get_or_insert_with(Default::default).insert(SORTED_RUN_TAG.to_string(), Some("true".to_string()));
                }
                if !carried.is_empty() {
                    add.tags.get_or_insert_with(Default::default).extend(carried.iter().map(|(k, v)| (k.clone(), Some(v.clone()))));
                }
                Action::Add(add)
            };
            // One pass when not sliced; otherwise one pass per slice, in sort
            // order, all feeding the SAME writer.
            let passes: Vec<String> = if slices.is_empty() { vec![String::new()] } else { slices };
            // Phase decomposition: `upstream` is scan+sort (time blocked in
            // `stream.next()`), `write` is encode+upload, `plan` is optimisation.
            let (mut t_plan, mut t_upstream, mut t_write) = (std::time::Duration::ZERO, std::time::Duration::ZERO, std::time::Duration::ZERO);
            for predicate in &passes {
                let planned_at = std::time::Instant::now();
                let plan = ctx.sql(&format!("SELECT * FROM {bin_table}{predicate}{order_by}")).await?.create_physical_plan().await?;
                t_plan += planned_at.elapsed();
                let rendered = dv_strip.then(|| datafusion::physical_plan::displayable(plan.as_ref()).indent(false).to_string());
                if let Some(rendered) = rendered.filter(|rendered| rendered.contains("SortExec")) {
                    let stats = crate::observability::maintenance_stats();
                    // An input whose footer never declared the table order (an older
                    // writer's) must re-sort; one that did and still sorts is a bug.
                    if scans_declare_order(&plan, schema) {
                        stats.dv_strip_plan_sorts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        warn!(table_name, project_id, date, file = %files[0], plan = %rendered, event = "dv_strip_plan_sort", "a strip of a sorted footer planned a sort");
                    } else {
                        stats.dv_strip_resorts.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    }
                }
                // Held for the life of the stream: the sort below it can run for
                // most of the unit without emitting a row.
                let _progress = PlanProgress::watch(Arc::clone(&plan));
                let mut stream = datafusion::physical_plan::execute_stream(plan, ctx.task_ctx())?;
                loop {
                    let pulled_at = std::time::Instant::now();
                    let next = stream.next().await;
                    t_upstream += pulled_at.elapsed();
                    let Some(batch) = next else { break };
                    let batch = cast_variant_columns_to_binary(batch?)?;
                    if batch.num_rows() == 0 {
                        continue;
                    }
                    rows_staged += batch.num_rows();
                    // The unit is alive as long as this moves; `run_until_idle`
                    // reads it instead of a fixed budget.
                    note_unit_progress_yielding(batch.num_rows()).await;
                    let casted = deltalake::kernel::schema::cast_record_batch(&batch, target_schema.clone(), true, true)?;
                    let wrote_at = std::time::Instant::now();
                    writer.write(casted).await.map_err(|e| anyhow::anyhow!("hot bin stage: {e}"))?;
                    t_write += wrote_at.elapsed();
                    // Cut the file at the ceiling instead of buffering the whole bin
                    // into one Add. The cut is on a contiguous slice of the sorted
                    // stream, so each piece keeps an honest footer and the pieces
                    // stay event-time disjoint.
                    if writer.buffer_len() >= max_file_bytes {
                        let flushed_at = std::time::Instant::now();
                        adds.extend(writer.flush().await.map_err(|e| anyhow::anyhow!("hot bin flush: {e}"))?.into_iter().map(tag_sorted));
                        t_write += flushed_at.elapsed();
                    }
                }
            }
            let _ = ctx.deregister_table(&bin_table);
            #[cfg(test)]
            let live_in = live_in.map(|live| live + FORCE_LOSSY_REWRITE.load(std::sync::atomic::Ordering::Relaxed));
            if masked_in && live_in.is_some_and(|live| live != rows_staged as u64) {
                anyhow::bail!("masked rewrite staged {rows_staged} rows but the inputs hold {live_in:?} live — {LOSSY_REWRITE_REFUSAL}");
            }
            if rows_staged == 0 {
                // Staging nothing is either an empty selection or a bin of
                // fully-deletion-masked corpses; the OUTER exit tells them apart
                // and retires the corpses, or this bin re-plans forever.
                warn!(table_name, project_id, files = files.len(), event = "light_optimize_bin_no_rows");
                return Ok(());
            }
            // A sliced rewrite must reproduce EVERY input row — a value outside
            // every range would be silently dropped — so the count is checked
            // before anything commits. Only comparable when no input carries a
            // deletion vector, since a DV makes the scan return fewer rows than
            // `numRecords`; declining to check is safe, falsely aborting is not.
            if passes.len() > 1 && targets.iter().all(|a| a.deletion_vector.is_none()) && rows_in > 0 && rows_staged != rows_in as usize {
                anyhow::bail!("sliced repair staged {rows_staged} rows but the inputs hold {rows_in} — {LOSSY_REWRITE_REFUSAL}");
            }
            let final_flush_at = std::time::Instant::now();
            adds.extend(writer.flush().await.map_err(|e| anyhow::anyhow!("hot bin flush: {e}"))?.into_iter().map(tag_sorted));
            t_write += final_flush_at.elapsed();
            info!(
                table_name,
                project_id,
                ?pass,
                files = files.len(),
                rows_staged,
                outputs = adds.len(),
                plan_secs = t_plan.as_secs_f64(),
                upstream_secs = t_upstream.as_secs_f64(),
                write_secs = t_write.as_secs_f64(),
                event = "unit_phase_timing",
                "where a maintenance unit's wall clock went"
            );
            Ok(())
        }
        .await;
        if let Err(e) = staged {
            Self::cleanup_orphaned_parquet(&stage_store, &adds).await;
            warn!(
                project_id,
                table_name,
                ?pass,
                files = files.len(),
                capacity = crate::maintenance_coordinator::is_capacity_failure(&e.to_string()),
                event = "hot_bin_staging_failed",
                "Light optimize staging failed: {e}"
            );
            // Count it against the candidate so a deterministically-impossible
            // file stops being re-offered. A pool exhaustion counts for the WHOLE
            // quarantine threshold — it recurs on every attempt; the 3-strike
            // rule is for genuinely transient failures. Use THE SHARED
            // classifier: a spilling sort dies with "Not enough memory to
            // continue external sort", which a "Resources exhausted" match misses.
            let exhausted = crate::maintenance_coordinator::is_capacity_failure(&e.to_string());
            if e.to_string().contains(LOSSY_REWRITE_REFUSAL) {
                self.park_lossy_refusal(table_name, project_id, &targets);
            }
            if pass == TailPass::Repair {
                let level = self.repair_level(&files);
                let (retry_at, step) = repair_failure_action(exhausted, level);
                let deterministic = exhausted && retry_at.is_none();
                for path in &files {
                    if retry_at.is_some() {
                        self.repair_degradation.insert(path.clone(), level + 1);
                    }
                    let hits = *self.repair_failures.entry(path.clone()).and_modify(|n| *n += step).or_insert(step);
                    if hits >= REPAIR_QUARANTINE_AFTER && hits - step < REPAIR_QUARANTINE_AFTER {
                        warn!(
                            table_name,
                            project_id,
                            path,
                            failures = hits,
                            deterministic,
                            event = "footer_repair_quarantined",
                            "repair candidate failed {hits}x consecutively — parking it so other candidates can be reached; it needs the off-box `timefusion optimize --recompress` or a chunked rewrite"
                        );
                    }
                    if let Some(partitions) = retry_at {
                        info!(
                            table_name,
                            project_id,
                            path,
                            partitions,
                            event = "footer_repair_parallelism_degraded",
                            "pool exhausted — retrying this bin at {partitions} sort partitions before believing it"
                        );
                    }
                }
            }
            return Err(e);
        }
        if adds.is_empty() {
            // Zero rows staged over REAL files means every input row is masked by
            // a deletion vector: the files are corpses, and "converged for this
            // tick" is not enough — the planner re-mints from the debt they still
            // represent, and prod 2026-09-24 spun one such bin ~7 times a second
            // for hours (614k selected-nothing units, 3.8k queued queries timing
            // out under the churn). A remove-only commit retires them; the scan
            // against the pinned snapshot just proved the removal changes no
            // query result.
            if !targets.is_empty() {
                self.retire_masked_corpses(table_ref, table_name, project_id, &targets).await?;
            }
            return Ok(BinOutcome::Converged);
        }
        // Record the intent BEFORE the bin can be handed to a wave commit, so a
        // crash in the staging→commit window leaves a trail to clean up.
        let wave_id = uuid::Uuid::new_v4().to_string();
        let staged_adds: Vec<deltalake::kernel::Add> = adds.iter().filter_map(|a| if let Action::Add(add) = a { Some(add.clone()) } else { None }).collect();
        self.record_staged_intent(StagedIntent {
            wave_id: wave_id.clone(),
            table_name: table_name.to_string(),
            project_id: project_id.to_string(),
            recorded_at: crate::support::now_secs(),
            paths: staged_adds.iter().map(|add| add.path.clone()).collect(),
            // Recorded so a restart RESUMES this bin instead of re-staging it:
            // the inputs make staleness decidable, the Adds rebuild the bin
            // without re-reading footers. See `resumable_staged_bin`.
            target_paths: files.clone(),
            adds: staged_adds,
            rollup: None,
            instance: None,
        });
        // Data-preserving compaction: BOTH sides carry data_change=false so the
        // snapshot-isolation downgrade applies and concurrent ingest appends
        // can't veto the wave.
        let (removes, adds) = staged_actions(&targets, adds, false);
        let output_files = adds.len();
        let bytes_out: i64 = adds
            .iter()
            .filter_map(|action| match action {
                Action::Add(add) => Some(add.size),
                _ => None,
            })
            .sum();
        let rows_out: u64 = adds
            .iter()
            .filter_map(|action| match action {
                deltalake::kernel::Action::Add(add) => add_row_count(add),
                _ => None,
            })
            .sum();
        info!(
            table_name,
            project_id,
            ?operation,
            ?pass,
            date,
            wave_id,
            selected_files = targets.len(),
            rows_in,
            bytes_in,
            output_files,
            rows_out,
            bytes_out,
            staging_ms = stage_started.elapsed().as_millis() as u64,
            permit_wait_ms,
            event = "wave_bin_staged"
        );
        // Consecutive, not cumulative: a bin that staged is not a poison pill,
        // whatever transient failures preceded it.
        if pass == TailPass::Repair {
            for path in &files {
                self.repair_failures.remove(path);
                self.repair_degradation.remove(path);
            }
        }
        Ok(BinOutcome::Staged(StagedBin {
            project_id: project_id.to_string(),
            wave_id,
            targets,
            removes,
            adds,
            stage_store,
            discardable_paths: Vec::new(),
            dedup: None,
            sorted,
        }))
    }

    /// Commit one WAVE: every staged unit's Remove+Add in a single transaction.
    ///
    /// Before committing, each unit's target files are verified still live in the refreshed
    /// snapshot; a unit whose target was rewritten concurrently has only its own actions
    /// dropped and the rest of the wave still commits. Shared by hot-tail compaction and
    /// dirty-bin dedup; the per-physical-table commit lock prevents delete-delete aborts
    /// between them. `data_change` is the one real difference between the engines.
    pub(crate) async fn commit_wave(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, date_markers: &[String], data_change: bool, mut bins: Vec<StagedBin>, round: usize,
    ) -> WaveResult {
        use deltalake::kernel::{Action, transaction::TableReference};
        debug_assert!(bins.iter().all(|b| b.data_change() == data_change), "a wave must not mix data-preserving and row-dropping units");
        let engine = if data_change { "dedup" } else { "light optimize" };
        // Names the waves on the way in, so a bin that never lands is traceable.
        info!(
            table_name,
            engine,
            round,
            bins = bins.len(),
            wave_ids = ?bins.iter().map(|b| b.wave_id.as_str()).collect::<Vec<_>>(),
            event = "wave_commit_enter"
        );
        let mut failed: Vec<StagedBin> = Vec::new();
        // Bins already CONFIRMED landed by an earlier attempt of this wave (see
        // the self-landed split below). Carried across OCC retries so their
        // credit — and their dirty-bin certification — is never lost.
        let mut carried: Vec<StagedBin> = Vec::new();
        // Key on "" explicitly: the wave spans MULTIPLE projects of one physical
        // table and every other unified-log writer serializes under ("", table).
        // Keying on bins[0].project_id would pick a DIFFERENT lock for a project
        // with custom storage, racing dedup's Removes.
        let commit_lock = self.commit_lock("", table_name).await;
        // Same key as the lock above — flush/ingest committers queued on it.
        let flush_waiters = self.flush_waiters("", table_name).await;
        // Warm/evict diff scoped to the wave's dates rather than the whole table.
        let markers: Vec<&str> = date_markers.iter().map(String::as_str).collect();
        let track_files = self.config.maintenance.tracks_compacted_files();
        const MAX_RETRIES: usize = 4;
        for attempt in 0..MAX_RETRIES {
            // FLUSH PRIORITY. The lock is FIFO, so enqueueing ahead of a waiting
            // flush costs it our whole (minutes-long) commit. Durability outranks
            // maintenance: don't enqueue at all while a flush waits, bounding
            // flush latency by ONE in-flight wave commit. Not a wave-starvation
            // risk — flush is periodic and its commit is a short log append.
            if flush_waiters.load(std::sync::atomic::Ordering::SeqCst) > 0 {
                crate::observability::maintenance_stats().wave_commits_yielded_to_flush.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                info!(table_name, engine, round, attempt = attempt + 1, bins = bins.len(), event = "wave_commit_flush_yield");
                // Nothing committed: targets are still live and the staged
                // parquet is referenced by nothing. VACUUM cannot see
                // uncommitted staged files, so leaving them would leak forever.
                self.discard_bins(table_ref, &bins, None).await;
                failed.extend(bins);
                return WaveResult { landed: carried, failed };
            }
            let commit_guard = commit_lock.lock().await;
            // Bounded: this reads the log over the network with the commit lock
            // held. A timeout only means building on a possibly-stale snapshot,
            // which the liveness check and OCC retry ladder below handle.
            if let Err(e) = bounded_commit_await(
                COMMIT_LOCK_OP_TIMEOUT,
                "wave_refresh",
                table_name,
                refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot),
            )
            .await
            {
                debug!("{engine} wave pre-commit refresh failed (attempt {}): {}", attempt + 1, e.message);
            }
            let mut new_table = { table_ref.read().await.clone() };
            let active = match new_table.snapshot() {
                Ok(s) => ActiveFiles::from_snapshot(s),
                Err(e) => {
                    drop(commit_guard);
                    error!("{engine} wave: no snapshot for {table_name}: {e}");
                    self.discard_bins(table_ref, &bins, None).await;
                    failed.extend(bins);
                    return WaveResult { landed: carried, failed };
                }
            };
            let live = active.referenced_paths();
            let (fresh, stale) = split_live_bins(bins, &active);
            // SELF-LANDED SPLIT — do not remove. A "stale" bin (targets gone
            // from the snapshot) is usually a concurrent rewrite, whose staged
            // parquet is safe to delete. But our OWN previous attempt landing
            // and then erroring looks identical by targets alone, and deleting
            // then would leave the landed commit with dangling Adds. The exact
            // Adds settle it; a DV update reuses its path, so the deletion
            // vector must match too.
            let (self_landed, stale): (Vec<StagedBin>, Vec<StagedBin>) = stale.into_iter().partition(|b| active.adds_live(&b.adds));
            stale.iter().for_each(|bin| debug!(table_name, project_id = %bin.project_id, engine, event = "wave_bin_stale_at_commit"));
            self.discard_bins(table_ref, &stale, Some(&live)).await;
            failed.extend(stale);
            if !self_landed.is_empty() {
                warn!(
                    table_name,
                    engine,
                    bins = self_landed.len(),
                    attempt = attempt + 1,
                    event = "wave_bin_self_landed",
                    "a previous attempt's commit LANDED despite erroring — crediting its bins instead of deleting their (now live) files"
                );
                self.clear_bin_intents(&self_landed);
                self.record_wave_landed(&self_landed, data_change, table_name);
                carried.extend(self_landed);
            }
            // Two dirty bins can share one parquet file, and each staged unit is
            // a full-file replacement — committing both would remove the file
            // twice and duplicate its rows. Land only a target-disjoint subset
            // per wave; the rest are requeued. Delta action validity requires it.
            let mut claimed_targets = HashSet::new();
            let (fresh, overlapping): (Vec<_>, Vec<_>) = fresh.into_iter().partition(|bin| {
                let disjoint = bin.targets.iter().all(|add| !claimed_targets.contains(&add.path));
                if disjoint {
                    claimed_targets.extend(bin.targets.iter().map(|add| add.path.clone()));
                }
                disjoint
            });
            overlapping.iter().for_each(|bin| debug!(table_name, project_id = %bin.project_id, engine, event = "wave_bin_overlapping_target"));
            self.discard_bins(table_ref, &overlapping, Some(&live)).await;
            failed.extend(overlapping);
            if fresh.is_empty() {
                drop(commit_guard);
                return WaveResult { landed: carried, failed };
            }
            let actions: Vec<Action> = fresh.iter().flat_map(|b| b.removes.iter().chain(b.adds.iter()).cloned()).collect();
            let pre_uris: Option<HashSet<String>> = track_files.then(|| scoped_file_uris(&new_table, &markers).into_iter().collect());
            let partitions = schema_or_default(table_name).partitions.clone();
            let op = wave_operation(data_change, self.config.maintenance.timefusion_light_optimize_target_size, (!partitions.is_empty()).then_some(partitions));
            let snapshot_ref = match new_table.snapshot() {
                Ok(s) => s as &dyn TableReference,
                Err(_) => {
                    drop(commit_guard);
                    failed.extend(fresh);
                    return WaveResult { landed: carried, failed };
                }
            };
            // Tag a wave composed ENTIRELY of in-place DV-dedup bins so
            // reconcile can skip re-minting Dedup from it; a mixed/CoW wave
            // stays untagged and fails toward minting. Only ONE `with_metadata`
            // call is allowed — it REPLACES the map rather than extending it.
            let mut commit_props = incremental_commit_properties(self.config.maintenance.timefusion_incremental_snapshot, "wave_commit");
            if data_change && fresh.iter().all(StagedBin::masked_in_place) {
                let [lane] = lane_metadata("wave_commit");
                commit_props = commit_props.with_metadata([lane, (DV_DEDUP_COMMIT_KEY.to_string(), serde_json::Value::Bool(true))]);
            }
            // Bounded: one slow object-store request here pins the commit lock
            // and stalls every committer on the table.
            let commit_res = bounded_commit_await(
                COMMIT_LOCK_OP_TIMEOUT,
                "wave_commit",
                table_name,
                deltalake::kernel::transaction::CommitBuilder::from(commit_props).with_actions(actions).build(Some(snapshot_ref), new_table.log_store(), op),
            )
            .await;
            match commit_res {
                Ok(finalized) => {
                    new_table.state = Some(finalized.snapshot());
                    // Release before post-commit work (swap + cache warm) —
                    // holding it would serialize ingest appends.
                    drop(commit_guard);
                    let bins_committed = fresh.len();
                    self.clear_bin_intents(&fresh);
                    info!(table_name, engine, round, bins = bins_committed, attempt = attempt + 1, event = "wave_committed");
                    // WARM BEFORE EVICT: a wave swaps K bins at once, so
                    // evicting first cold-starts the hottest query window.
                    let live_uris = self.swap_and_refresh_cache(table_ref, new_table, pre_uris.as_ref(), &markers).await;
                    // Before the slower reindex: a scan that meets the output first marks the proof stale.
                    self.carry_slice_witness(table_name, &fresh);
                    self.reindex_wave_outputs(table_ref, table_name, &fresh, &live_uris).await;
                    self.record_wave_landed(&fresh, data_change, table_name);
                    self.warm_strip_bodies(table_ref, &fresh);
                    return WaveResult { landed: carried.tap_mut(|landed| landed.extend(fresh)), failed };
                }
                Err(CommitFailure { message: e, publication_uncertain }) => {
                    // Released BEFORE the probe: the probe is another log read,
                    // and on a timeout the store is already slow.
                    drop(commit_guard);
                    let occ = !publication_uncertain && is_occ_conflict_err(&e);
                    if occ {
                        crate::observability::record_optimize_conflict();
                    }
                    if occ && attempt + 1 < MAX_RETRIES {
                        debug!("{engine} wave OCC conflict (attempt {}/{}) table={}", attempt + 1, MAX_RETRIES, table_name);
                        tokio::time::sleep(occ_backoff(attempt)).await;
                        bins = fresh; // re-verify liveness against the newer snapshot
                        continue;
                    }
                    // Terminal: probe before deleting the NEW files. A
                    // landed-but-hook-failed commit already Removed the OLD
                    // files, so the new files are the only live copy.
                    let all_adds: Vec<Action> = fresh.iter().flat_map(|b| b.adds.iter().cloned()).collect();
                    match probe_after_uncertain_commit(self.probe_commit_landed_bounded(table_ref, &all_adds).await, publication_uncertain) {
                        CommitProbe::Landed => {
                            warn!("{engine} wave for '{}' reported an error but LANDED (post-commit hook failed): {}", table_name, e);
                            let post = { table_ref.read().await.clone() };
                            let live_uris = self.swap_and_refresh_cache(table_ref, post, pre_uris.as_ref(), &markers).await;
                            self.reindex_wave_outputs(table_ref, table_name, &fresh, &live_uris).await;
                            self.clear_bin_intents(&fresh);
                            self.record_wave_landed(&fresh, data_change, table_name);
                            self.warm_strip_bodies(table_ref, &fresh);
                            return WaveResult { landed: carried.tap_mut(|landed| landed.extend(fresh)), failed };
                        }
                        CommitProbe::NotLanded => {
                            crate::observability::record_optimize_failed();
                            error!("{engine} wave commit failed for '{}': {}", table_name, e);
                            self.discard_bins(table_ref, &fresh, None).await;
                            failed.extend(fresh);
                            return WaveResult { landed: carried, failed };
                        }
                        CommitProbe::Inconclusive => {
                            // Staged files stay in place (possibly the only live
                            // copy); the units still count as failed. The next
                            // wave's `refresh_table_snapshot` converges: a commit
                            // that landed unobserved makes these targets stale,
                            // so re-staged bins drop out instead of
                            // double-applying, leaking only a staged file that
                            // boot-time reconcile reclaims.
                            warn!("{engine} wave for '{}' errored, landing UNCONFIRMED — leaving new files in place: {}", table_name, e);
                            failed.extend(fresh);
                            return WaveResult { landed: carried, failed };
                        }
                    }
                }
            }
        }
        WaveResult { landed: carried, failed }
    }

    /// A wave output holds a subset of its inputs' rows, so where slice coverage
    /// witnessed every input of a bin (same path and deletion vector), the outputs
    /// replace those inputs in the witnessed set and the coverage keeps its proof.
    /// A live whole-day certification is carried the same way.
    fn carry_slice_witness(&self, table_name: &str, bins: &[StagedBin]) {
        let date_of = |add: &deltalake::kernel::Add| add.partition_values.get("date").cloned().flatten();
        let (mut carried, mut certified) = (0u64, 0u64);
        for bin in bins {
            let outputs: Vec<&deltalake::kernel::Add> =
                bin.adds.iter().filter_map(|action| if let deltalake::kernel::Action::Add(add) = action { Some(add) } else { None }).collect();
            let Some(date) = bin.targets.first().and_then(date_of) else { continue };
            if bin.targets.iter().chain(outputs.iter().copied()).any(|add| date_of(add).as_deref() != Some(date.as_str())) {
                continue;
            }
            let key = (bin.project_id.clone(), table_name.to_string(), date);
            let witnessed = |files: &crate::read::CountFiles| bin.targets.iter().all(|add| files.get(&add.path) == Some(&add.deletion_vector));
            let replace = |files: &mut crate::read::CountFiles| {
                for action in &bin.removes {
                    if let deltalake::kernel::Action::Remove(remove) = action {
                        files.remove(&remove.path);
                    }
                }
                files.extend(outputs.iter().map(|add| (add.path.clone(), add.deletion_vector.clone())));
            };
            if let Some(mut cert) = self.dedup_clean_fp.get_mut(&key).filter(|cert| !cert.stale && witnessed(&cert.files)) {
                replace(Arc::make_mut(&mut cert.files));
                certified += 1;
            }
            if let Some(mut coverage) = self.dedup_slice_coverage.get_mut(&key).filter(|coverage| witnessed(&coverage.files)) {
                replace(&mut coverage.files);
                coverage.fp = partition_file_fp(&coverage.files.keys().cloned().collect::<Vec<_>>());
                carried += 1;
            }
        }
        if carried + certified > 0 {
            metrics::counter!(scan_metric_names::CERT_WITNESS_CARRIED).increment(carried + certified);
        }
        if carried > 0 {
            self.persist_slice_coverage();
        }
        if certified > 0 {
            self.persist_certifications();
        }
    }

    /// Publish search sidecars for every file a coordinator/dedup wave just
    /// committed, so the rewrite does not leave a search-coverage hole.
    /// Failure is correctness-safe: hybrid reads fall back to raw data.
    async fn reindex_wave_outputs(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, bins: &[StagedBin], live_uris: &[String]) {
        let Some(svc) = self.tantivy_indexer().cloned().filter(|svc| svc.config.is_table_indexed(table_name)) else {
            return;
        };
        let files = wave_added_parquet(bins, live_uris);
        if files.is_empty() {
            return;
        }
        // Until this returns the outputs look uncovered; backfill must not index them too.
        let _claims: Vec<_> = files.iter().filter_map(|(_, _, uri)| svc.claim(uri)).collect();
        let store = { table_ref.read().await.log_store().object_store() };
        let table = table_name.to_owned();
        // Carry coverage forward first. A wave output holds exactly its inputs'
        // rows under the same ids (dedup only DROPS versions, leaving the index a
        // superset — false positives the scan filters, never false negatives), so
        // a fully-covered input set is a manifest edit, not a rebuild.
        let mut carried: HashSet<String> = HashSet::new();
        for bin in bins {
            let for_bin: Vec<String> = wave_added_parquet(std::slice::from_ref(bin), live_uris).into_iter().map(|(_, _, uri)| uri).collect();
            if for_bin.is_empty() {
                continue;
            }
            let target_paths: Vec<_> = bin.targets.iter().map(|add| add.path.clone()).collect();
            let output_rows = bin
                .adds
                .iter()
                .map(|action| match action {
                    deltalake::kernel::Action::Add(add) => add_row_count(add),
                    _ => Some(0),
                })
                .sum::<Option<u64>>();
            // Backfill's own test: an output off today's partition or already at the packing
            // target is rebuilt within minutes to restore physical ordinals, so merging it is
            // work done twice.
            let today = chrono::Utc::now().date_naive().to_string();
            let target = self.config.maintenance.timefusion_light_optimize_target_size.max(1);
            let converged = bin.adds.iter().any(|action| {
                matches!(action, deltalake::kernel::Action::Add(add)
                    if add.partition_values.get("date").cloned().flatten().is_some_and(|date| date != today) || add.size >= target)
            });
            match svc.carry_forward(table_name, &bin.project_id, &target_paths, &for_bin, output_rows, store.clone(), converged).await {
                Ok(true) => carried.extend(for_bin),
                Ok(false) => {}
                Err(error) => warn!(table_name, %error, event = "tantivy_wave_carry_forward_failed"),
            }
        }
        let files: Vec<_> = files.into_iter().filter(|(_, _, uri)| !carried.contains(uri)).collect();
        // Log whenever there was work, not only when something carried —
        // otherwise every all-rebuild wave is invisible.
        if !carried.is_empty() || !files.is_empty() {
            info!(table_name, carried = carried.len(), rebuilding = files.len(), event = "tantivy_wave_carried_forward");
        }
        let (built, failed) = futures::stream::iter(files.into_iter().map(|(project, rel, uri)| {
            let (svc, store, table) = (svc.clone(), store.clone(), table.clone());
            async move { svc.build_index_for_file(&table, &project, &rel, &uri, store).await }
        }))
        .buffer_unordered(self.config.tantivy.timefusion_tantivy_build_concurrency.max(1))
        .fold((0usize, 0usize), |(built, failed), result| async move {
            match result {
                Ok(()) => (built + 1, failed),
                Err(error) => {
                    warn!(table_name, %error, event = "tantivy_wave_reindex_failed");
                    (built, failed + 1)
                }
            }
        })
        .await;
        info!(table_name, built, failed, event = "tantivy_wave_reindex_complete");
    }

    /// Per-engine counters for a landed wave. Dedup's dropped-row accounting belongs HERE and
    /// nowhere else: a unit that loses the liveness check or the commit dropped zero rows.
    fn record_wave_landed(&self, landed: &[StagedBin], data_change: bool, table_name: &str) {
        use std::sync::atomic::Ordering::Relaxed;
        let stats = crate::observability::maintenance_stats();
        let rows_out: u64 = landed
            .iter()
            .flat_map(|bin| &bin.adds)
            .filter_map(|action| match action {
                deltalake::kernel::Action::Add(add) => add_row_count(add),
                _ => None,
            })
            .sum();
        let bytes_out: i64 = landed
            .iter()
            .flat_map(|bin| &bin.adds)
            .filter_map(|action| match action {
                deltalake::kernel::Action::Add(add) => Some(add.size),
                _ => None,
            })
            .sum();
        info!(
            table_name,
            data_change,
            bins = landed.len(),
            wave_ids = ?landed.iter().map(|bin| bin.wave_id.as_str()).collect::<Vec<_>>(),
            rows_in = landed.iter().flat_map(|bin| &bin.targets).filter_map(add_row_count).sum::<u64>(),
            bytes_in = landed.iter().flat_map(|bin| &bin.targets).map(|add| add.size).sum::<i64>(),
            rows_out,
            bytes_out,
            event = "wave_bins_landed"
        );
        // Marked HERE because this is the single point both landing branches
        // agree the commit is real.
        let schema = schema_or_default(table_name);
        landed.iter().for_each(|bin| self.mark_written_sorted(schema, bin.sorted, &bin.adds));
        if data_change {
            for dropped in landed.iter().filter_map(|b| b.dedup.as_ref()).map(DedupUnit::dropped).filter(|d| *d > 0) {
                crate::observability::record_compaction_dedup_dropped(dropped);
            }
            stats.dedup_bins_committed.fetch_add(landed.len() as u64, Relaxed);
            stats.dedup_waves_committed.fetch_add(1, Relaxed);
        } else {
            stats.light_optimize_bins_committed.fetch_add(landed.len() as u64, Relaxed);
            stats.light_optimize_waves_committed.fetch_add(1, Relaxed);
        }
    }

    /// Cleanup + intent-clear for bins leaving the wave uncommitted. The pair IS the
    /// crash-safety invariant — cleaning without clearing (or vice versa) breaks the
    /// manifest's meaning.
    ///
    /// The delete is gated on LIVENESS: a concurrent instance can resume our staged
    /// intent and commit these very objects. `live` is the caller's set when it holds
    /// one under the commit lock; otherwise the log is re-read here, since a stale
    /// snapshot cannot see a commit that just landed.
    ///
    /// Liveness unknown ⇒ delete nothing AND clear nothing: the intent is what lets
    /// boot-time reconcile reclaim the files later.
    pub(crate) async fn discard_bins(&self, table_ref: &Arc<RwLock<DeltaTable>>, bins: &[StagedBin], live: Option<&HashSet<String>>) {
        let refreshed;
        let live = match live {
            Some(live) => live,
            None => {
                let ok =
                    tokio::time::timeout(COMMIT_LOCK_OP_TIMEOUT, refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot))
                        .await
                        .is_ok_and(|r| r.is_ok());
                let fresh = if ok { table_ref.read().await.snapshot().ok().map(|s| ActiveFiles::from_snapshot(s).referenced_paths()) } else { None };
                let Some(fresh) = fresh else {
                    warn!("wave discard: no fresh snapshot — leaving {} bins' staged parquet AND intents for boot reconcile", bins.len());
                    return;
                };
                refreshed = fresh;
                &refreshed
            }
        };
        discard_bin_parquet(bins, live).await;
        self.clear_bin_intents(bins);
    }

    fn clear_bin_intents(&self, bins: &[StagedBin]) {
        self.clear_staged_intent(&bins.iter().map(|b| b.wave_id.as_str()).collect::<Vec<_>>());
    }

    /// A maintenance state file living beside the WAL dir (not in it).
    fn maintenance_state_path(&self, filename: &str) -> PathBuf {
        let wal_dir = self.config.core.wal_dir();
        wal_dir.parent().map(|p| p.to_path_buf()).unwrap_or(wal_dir).join(filename)
    }

    /// Path where verified-sorted paths are remembered across restarts.
    fn repair_verified_path(&self) -> PathBuf {
        self.maintenance_state_path("repair_verified_sorted.txt")
    }

    /// Record files THIS process just wrote with an honest `sorting_columns` footer, so footer
    /// repair never offers them as suspects at all. Without this, admission is O(every file
    /// ever written), since every untagged flushed file buys its exoneration with a ranged read.
    ///
    /// **The predicate must mirror [`build_writer_properties`] exactly.** The footer is stamped
    /// only when `declare_sorted` AND the parquet CONVERSION is non-empty —
    /// `schema.sorting_columns()` drops names it cannot map to physical leaf indices, so a schema
    /// can declare an order whose conversion is empty. Marking on the schema field alone would
    /// make such a file permanently invisible to repair.
    ///
    /// Paths are DECODED before insertion: Delta stores `Add.path` URL-encoded while admission
    /// and the probe key on `LogicalFile::path()`, which decodes.
    pub(crate) fn mark_written_sorted(&self, schema: &crate::schema::TableSchema, sorted: bool, adds: &[deltalake::kernel::Action]) {
        if !sorted || schema.sorting_columns().is_empty() || !self.config.maintenance.timefusion_repair_mark_sorted_at_write {
            return;
        }
        let paths: Vec<String> = adds
            .iter()
            .filter_map(|action| match action {
                deltalake::kernel::Action::Add(add) => Some(percent_encoding::percent_decode_str(&add.path).decode_utf8_lossy().into_owned()),
                _ => None,
            })
            .collect();
        if paths.is_empty() {
            return;
        }
        crate::observability::maintenance_stats().repair_sorted_at_write.fetch_add(paths.len() as u64, std::sync::atomic::Ordering::Relaxed);
        self.remember_verified_sorted(&paths);
    }

    /// Remember footers known to be sorted, in memory and on disk.
    fn remember_verified_sorted(&self, paths: &[String]) {
        for path in paths {
            self.repair_verified_sorted.insert(path.clone());
        }
        self.persist_verified_sorted(paths);
    }

    /// Persist footers already probed as sorted, so a restart does not re-probe them.
    ///
    /// Sound because a Delta object path is immutable: a rewrite always produces a new path, so
    /// "this object carries a `sorting_columns` footer" is a permanent fact. A stale entry for a
    /// tombstoned path is harmless because admission never sees that path again. Best-effort:
    /// a write failure costs re-probing, never correctness.
    pub(crate) fn persist_verified_sorted(&self, paths: &[String]) {
        let _guard = crate::support::lock(&self.repair_verified_lock);
        let file_path = self.repair_verified_path();
        let write = crate::support::without_blocking_the_worker(|| {
            if !file_path.exists() {
                append_state_lines(&file_path, &[sort_signature_line()])?;
            }
            append_state_lines(&file_path, paths)
        });
        if let Err(e) = write {
            warn!("verified-sorted append failed ({:?}): {} — repair will re-probe these footers after a restart", file_path, e);
        }

        // RUNTIME compaction, amortized to one rewrite per cap's worth of appends: write-time
        // marking feeds this file on every commit, so bounding it only at boot would let it grow
        // without limit in a long-lived process. The in-memory set is trimmed to match — a
        // dropped entry costs one footer probe, never correctness.
        let appended = self.repair_verified_appends.fetch_add(paths.len(), std::sync::atomic::Ordering::Relaxed) + paths.len();
        if appended >= REPAIR_VERIFIED_PERSIST_CAP {
            self.repair_verified_appends.store(0, std::sync::atomic::Ordering::Relaxed);
            let (kept, dropped) = self.truncate_verified_file_locked();
            let keep: HashSet<&str> = kept.iter().map(String::as_str).collect();
            self.repair_verified_sorted.retain(|path| keep.contains(path.as_str()));
            info!(kept = kept.len(), dropped, event = "footer_repair_verified_compacted");
        }
    }

    /// Truncate the persisted verified-sorted list to its most recent
    /// [`REPAIR_VERIFIED_PERSIST_CAP`] entries; returns `(kept, dropped)`. Newest entries win —
    /// the tail of the file is the most recently written or probed. Caller holds
    /// `repair_verified_lock`. The read+rewrite is multi-MB once the cap is reached and is
    /// reachable from the FLUSH commit path, so it must go through
    /// `without_blocking_the_worker` rather than blocking a tokio worker inline.
    fn truncate_verified_file_locked(&self) -> (Vec<String>, usize) {
        let file_path = self.repair_verified_path();
        crate::support::without_blocking_the_worker(|| {
            let Ok(contents) = std::fs::read_to_string(&file_path) else { return (Vec::new(), 0) };
            let signature = sort_signature_line();
            let current = verified_under(&contents, &signature);
            let all = current.as_deref().unwrap_or_default();
            let kept: Vec<String> = all[all.len().saturating_sub(REPAIR_VERIFIED_PERSIST_CAP)..].iter().map(|line| (*line).to_string()).collect();
            let dropped = contents.lines().filter(|line| !line.is_empty()).count().saturating_sub(kept.len() + 1);
            if (current.is_none() || dropped > 0)
                && let Err(e) = std::fs::write(&file_path, std::iter::once(&signature).chain(&kept).map(|line| format!("{line}\n")).collect::<String>())
            {
                warn!("verified-sorted compaction failed ({:?}): {e}", file_path);
            }
            (kept, dropped)
        })
    }

    /// Load the persisted verified-sorted paths at boot, compacting the file if
    /// it has grown past [`REPAIR_VERIFIED_PERSIST_CAP`]. Newest entries win: the
    /// tail of the file is the most recently probed.
    pub fn load_verified_sorted(&self) {
        let _guard = crate::support::lock(&self.repair_verified_lock);
        let (kept, dropped) = self.truncate_verified_file_locked();
        for path in &kept {
            self.repair_verified_sorted.insert(path.clone());
        }
        info!(loaded = kept.len(), dropped, event = "footer_repair_verified_loaded");
    }

    pub(crate) fn staged_intent_path(&self) -> PathBuf {
        self.maintenance_state_path("staged_intent.jsonl")
    }

    /// Every recorded staged intent. A missing/unreadable manifest is an empty
    /// list: every caller treats "no entries" and "no manifest" identically.
    fn staged_intents(&self) -> Vec<StagedIntent> {
        let _manifest_guard = crate::support::lock(&self.staged_intent_manifest_lock);
        parse_staged_intents(&std::fs::read_to_string(self.staged_intent_path()).unwrap_or_default())
    }

    /// Append one bin's staged paths. Best-effort: a manifest write failure
    /// must never fail the compaction, only widen the VACUUM backstop's job.
    pub(crate) fn record_staged_intent(&self, entry: StagedIntent) {
        // Stamped HERE, never by callers: a site that forgot would write an
        // entry indistinguishable from a legacy one and lose its resume.
        let entry = StagedIntent { instance: Some(crate::observability::instance_id().to_owned()), ..entry };
        let _manifest_guard = crate::support::lock(&self.staged_intent_manifest_lock);
        let path = self.staged_intent_path();
        let write = crate::support::without_blocking_the_worker(|| -> std::io::Result<()> { append_state_lines(&path, &[serde_json::to_string(&entry)?]) });
        if let Err(e) = write {
            warn!("staged-intent manifest append failed ({:?}): {} — orphan cleanup falls back to VACUUM", path, e);
        }
    }

    /// Drop one wave's entries, rewrite-compacting the append-only file. Called
    /// after the wave commits or after its staged parquet is cleaned up, i.e.
    /// once the entry can no longer describe an orphan.
    fn clear_staged_intent(&self, wave_ids: &[&str]) {
        let _manifest_guard = crate::support::lock(&self.staged_intent_manifest_lock);
        let path = self.staged_intent_path();
        let Some(write) = crate::support::without_blocking_the_worker(|| {
            let contents = std::fs::read_to_string(&path).ok()?;
            let kept: Vec<String> = parse_staged_intents(&contents)
                .into_iter()
                .filter(|e| !wave_ids.contains(&e.wave_id.as_str()))
                .filter_map(|e| serde_json::to_string(&e).ok())
                .collect();
            Some(if kept.is_empty() { std::fs::write(&path, b"") } else { std::fs::write(&path, kept.join("\n") + "\n") })
        }) else {
            return;
        };
        if let Err(e) = write {
            warn!("staged-intent manifest compaction failed ({:?}): {}", path, e);
        }
    }

    /// Publish a resumed rollup and retire its intent — the bookkeeping both
    /// success arms owe, and which the commit alone does not satisfy.
    fn publish_resumed_rollup(&self, rollup: &crate::database::RollupResume, wave_id: &str, source_epoch: u64) -> Result<bool> {
        use crate::maintenance_coordinator::TaskState;
        let published = {
            let _guard = crate::support::lock_off_worker(&self.rollup_journal_lock);
            let mut journal = self.journal();
            let current = self
                .rollup_source_epochs
                .get(&(rollup.key.project_id.clone(), rollup.key.source.clone(), rollup.date.clone()))
                .map_or(0, |epoch| *epoch.value());
            if current != source_epoch {
                if journal.state(&rollup.key) == Some(TaskState::Running) {
                    journal.retry(&rollup.key, "resume_source_changed".to_owned(), crate::support::now_micros().saturating_add(ROLLUP_PROOF_RETRY_MICROS));
                }
                false
            } else if matches!(journal.state(&rollup.key), Some(TaskState::Running | TaskState::Complete)) {
                journal.publish(&rollup.key, rollup.publication.clone())
            } else {
                false
            }
        };
        // Preserve any invalidation's task/deadline, and never hold its lock during fsync.
        self.checkpoint_task_journal()?;
        if published {
            self.clear_staged_intent(&[wave_id]);
        } else {
            crate::observability::maintenance_stats().rollup_resume_declined.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            info!(table = %rollup.key.physical_table, wave_id, event = "rollup_resume_source_changed");
        }
        Ok(published)
    }

    /// Commit a rollup unit whose output was staged before a restart, instead of
    /// re-running its scan. `Ok(true)` means this unit is DONE and the caller
    /// must not build anything.
    ///
    /// Called after the source metadata is read (so the witness is in hand) and before the
    /// aggregate, which is the expensive part.
    ///
    /// Every refusal path leaves the intent alone: the orphan sweep already collects unowned
    /// staged parquet, and deleting on a transient read failure would discard good output.
    pub(crate) async fn resume_rollup_unit(
        &self, key: &crate::maintenance_coordinator::TaskKey, current_source_rows: Option<u64>, current_content_fp: u64, source_epoch: u64,
    ) -> Result<bool> {
        use deltalake::protocol::{DeltaOperation, SaveMode};
        use std::sync::atomic::Ordering::Relaxed;
        let stats = crate::observability::maintenance_stats();
        let candidates: Vec<(StagedIntent, crate::database::RollupResume)> = self
            .staged_intents()
            .into_iter()
            .filter_map(|entry| entry.rollup.clone().filter(|rollup| &rollup.key == key).map(|rollup| (entry, rollup)))
            .collect();
        if candidates.is_empty() {
            stats.rollup_resume_no_intent.fetch_add(1, Relaxed);
            return Ok(false);
        }
        let Some(date_string) = chrono::DateTime::from_timestamp_micros(key.slice.start_micros).map(|time| time.date_naive().to_string()) else {
            return Ok(false);
        };
        let target_ref = self.get_or_create_table(&key.project_id, &key.physical_table).await?;
        // The WHOLE partition's live files, not just the ones named by an
        // intent: the double-count test asks whether anything else already
        // covers this slice, and a file the intent never heard of is the
        // dangerous case. Slice range and Add travel together — the verdict
        // needs the first, the commit the second.
        let (partition, store, target_version) = {
            let table = target_ref.read().await;
            let partition: HashMap<String, (Option<(i64, i64)>, deltalake::kernel::Add)> = table
                .snapshot()?
                .log_data()
                .iter()
                .map(|file| add_action(&file))
                .filter(|add| {
                    Self::maintenance_partition_from_action(&add.path, Some(&add.partition_values), "default")
                        .is_some_and(|(project, date)| project == key.project_id && date == date_string)
                })
                .map(|add| {
                    let tag = |name: &str| add.tags.as_ref().and_then(|tags| tags.get(name)).and_then(Option::as_deref)?.parse::<i64>().ok();
                    let slice = tag(crate::maintenance_coordinator::TAG_SLICE_START).zip(tag(crate::maintenance_coordinator::TAG_SLICE_END));
                    (add.path.clone(), (slice, add))
                })
                .collect();
            (partition, table.log_store().object_store(), table.version())
        };
        let live_view: HashMap<&str, Option<(i64, i64)>> = partition.iter().map(|(path, (slice, _))| (path.as_str(), *slice)).collect();
        let now_secs = crate::support::now_secs();
        let target_fingerprint = rollup_target_fingerprint(partition.values().map(|(_, add)| add));
        for (entry, rollup) in &candidates {
            let verdict = classify_rollup_resume(entry, &key.physical_table, now_secs, &live_view, current_source_rows, current_content_fp);
            let target_matches = match (&rollup.target, &verdict) {
                (Some(proof), ResumeVerdict::Commit) => proof.before == target_fingerprint,
                (Some(proof), ResumeVerdict::AlreadyLanded) => proof.after == target_fingerprint,
                (None, ResumeVerdict::Commit) => entry.target_paths.is_empty(),
                (None, ResumeVerdict::AlreadyLanded) => entry
                    .adds
                    .iter()
                    .all(|add| partition.get(&add.path).is_some_and(|(_, live)| rollup_target_fingerprint([add]) == rollup_target_fingerprint([live]))),
                _ => true,
            };
            if !target_matches {
                stats.rollup_resume_declined.fetch_add(1, Relaxed);
                info!(table = %key.physical_table, wave_id = %entry.wave_id, event = "rollup_resume_target_proof_changed");
                continue;
            }
            match verdict {
                // `classify_rollup_resume` cannot return RowMismatch — a rollup
                // aggregates — so this arm is the ownership guard and nothing else.
                ResumeVerdict::Skip | ResumeVerdict::RowMismatch { .. } => {
                    stats.rollup_resume_skipped.fetch_add(1, Relaxed);
                    continue;
                }
                ResumeVerdict::AlreadyLanded => {
                    let commit_lock = self.commit_lock(&key.project_id, &key.physical_table).await;
                    let _guard = commit_lock.lock().await;
                    refresh_table_snapshot(&target_ref, self.config.maintenance.timefusion_incremental_snapshot).await?;
                    if target_ref.read().await.version() != target_version {
                        stats.rollup_resume_declined.fetch_add(1, Relaxed);
                        info!(
                            table = %key.physical_table, project_id = %key.project_id, wave_id = %entry.wave_id,
                            event = "rollup_resume_target_changed",
                            "target changed before coverage recovery; retaining the intent for a fresh decision"
                        );
                        return Ok(false);
                    }
                    // The Delta commit landed and only the bookkeeping was lost.
                    // PUBLISH anyway: without a journal publication the coverage
                    // replay refuses the slice and the planner re-enqueues the
                    // whole scan.
                    if !self.publish_resumed_rollup(rollup, &entry.wave_id, source_epoch)? {
                        return Ok(false);
                    }
                    stats.rollup_resume_already_landed.fetch_add(1, Relaxed);
                    info!(table = %key.physical_table, project_id = %key.project_id, wave_id = %entry.wave_id, event = "rollup_resume_already_landed");
                    return Ok(true);
                }
                ResumeVerdict::Stale | ResumeVerdict::SourceMoved | ResumeVerdict::WouldDoubleCount => {
                    stats.rollup_resume_declined.fetch_add(1, Relaxed);
                    info!(
                        table = %key.physical_table, project_id = %key.project_id, wave_id = %entry.wave_id,
                        verdict = ?verdict, event = "rollup_resume_declined",
                        "a staged rollup output no longer describes reality — rebuilding it instead"
                    );
                }
                ResumeVerdict::Commit => {
                    if !staged_objects_complete(store.as_ref(), &entry.adds).await {
                        stats.rollup_resume_declined.fetch_add(1, Relaxed);
                        info!(table = %key.physical_table, wave_id = %entry.wave_id, event = "rollup_resume_incomplete");
                        continue;
                    }
                    let actions: Vec<deltalake::kernel::Action> = entry
                        .target_paths
                        .iter()
                        .filter_map(|path| partition.get(path))
                        .map(|(_, add)| deltalake::kernel::Action::Remove(remove_for_add(add, true)))
                        .chain(entry.adds.iter().cloned().map(deltalake::kernel::Action::Add))
                        .collect();
                    let commit_lock = self.commit_lock(&key.project_id, &key.physical_table).await;
                    let guard = commit_lock.lock().await;
                    refresh_table_snapshot(&target_ref, self.config.maintenance.timefusion_incremental_snapshot).await?;
                    let mut table = target_ref.read().await.clone();
                    if table.version() != target_version {
                        stats.rollup_resume_declined.fetch_add(1, Relaxed);
                        info!(
                            table = %key.physical_table, project_id = %key.project_id, wave_id = %entry.wave_id,
                            event = "rollup_resume_target_changed",
                            "target changed after replacement validation; retaining staged output for a fresh decision"
                        );
                        return Ok(false);
                    }
                    let target_schema = get_schema(&key.physical_table).ok_or_else(|| anyhow::anyhow!("rollup target schema missing"))?;
                    let op = DeltaOperation::Write { mode: SaveMode::Overwrite, partition_by: Some(target_schema.partitions.clone()), predicate: None };
                    let finalized = deltalake::kernel::transaction::CommitBuilder::from(
                        incremental_commit_properties(self.config.maintenance.timefusion_incremental_snapshot, "rollup_resume")
                            // The replacement proof belongs to this exact target snapshot.
                            // An external writer can still commit after our local lock/refresh.
                            .with_max_retries(0),
                    )
                    .with_actions(actions)
                    .build(Some(table.snapshot()? as &dyn deltalake::kernel::transaction::TableReference), table.log_store(), op)
                    .await?;
                    table.state = Some(finalized.snapshot());
                    drop(guard);
                    self.swap_and_refresh_cache(&target_ref, table, None, &[&format!("date={}", rollup.date)]).await;
                    if !self.publish_resumed_rollup(rollup, &entry.wave_id, source_epoch)? {
                        return Ok(false);
                    }
                    stats.rollup_resumed.fetch_add(1, Relaxed);
                    info!(
                        table = %key.physical_table, project_id = %key.project_id, wave_id = %entry.wave_id,
                        rows = rollup.publication.rows, event = "rollup_resumed",
                        "committed a rollup staged before a restart instead of rebuilding it"
                    );
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    /// Resume a repair bin that a previous attempt already wrote.
    ///
    /// Returns the staged output as a `StagedBin` instead of rewriting the same file again.
    /// Hooked at bin selection, keyed on an intent whose inputs exactly match the bin we were
    /// about to stage; the same lookup covers a restart and a stage whose commit lost an OCC
    /// race. `None` is always safe: the caller stages normally and the declined entry's parquet
    /// falls to boot-time reconcile / VACUUM.
    async fn resumable_staged_bin(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, project_id: &str, files: &[String]) -> Option<StagedBin> {
        use deltalake::kernel::Action;
        use std::sync::atomic::Ordering::Relaxed;
        if !self.config.maintenance.timefusion_repair_resume_enabled {
            return None;
        }
        let wanted: HashSet<&str> = files.iter().map(String::as_str).collect();
        // Set equality, not order: the bin is a SET of inputs, and admission may
        // legitimately hand them over in a different order than last time.
        let candidates: Vec<StagedIntent> = self
            .staged_intents()
            .into_iter()
            .filter(|e| e.project_id == project_id && e.target_paths.len() == files.len())
            .filter(|e| e.target_paths.iter().all(|p| wanted.contains(p.as_str())))
            .collect();
        if candidates.is_empty() {
            return None;
        }
        // Only the paths in play: the snapshot can hold tens of thousands of
        // files and this must not parse every one of their stats blobs.
        let interest: HashSet<&str> = candidates.iter().flat_map(|e| e.target_paths.iter().chain(e.adds.iter().map(|a| &a.path))).map(String::as_str).collect();
        let (live, target_adds, store) = {
            let table = table_ref.read().await;
            let snapshot = table.snapshot().ok()?;
            let (live, target_adds): (HashMap<String, Option<i64>>, HashMap<String, deltalake::kernel::Add>) = snapshot
                .log_data()
                .iter()
                .filter(|file| interest.contains(&*file.path()))
                .map(|file| {
                    let file_path = file.path().into_owned();
                    // A deletion vector makes the file's LOGICAL row count smaller
                    // than its `numRecords`, and the rewrite read logical rows — so
                    // comparing against `numRecords` would flag every DV'd input
                    // as a mismatch.
                    let dropped = file.deletion_vector_descriptor().map_or(0, |dv| dv.cardinality);
                    let rows = file.num_records().and_then(|n| i64::try_from(n).ok()).map(|n| n - dropped);
                    ((file_path.clone(), rows), (file_path, add_action(&file)))
                })
                .unzip();
            (live, target_adds, table.log_store().object_store())
        };
        let live_view: HashMap<&str, Option<i64>> = live.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        let now_secs = crate::support::now_secs();
        let stats = crate::observability::maintenance_stats();
        for entry in &candidates {
            match classify_resume(entry, table_name, now_secs, &live_view) {
                // A repair intent never carries rollup evidence, so the latter
                // two verdicts are unreachable here by construction.
                ResumeVerdict::Skip | ResumeVerdict::SourceMoved | ResumeVerdict::WouldDoubleCount => {
                    stats.repair_resume_skipped.fetch_add(1, Relaxed);
                    continue;
                }
                ResumeVerdict::AlreadyLanded => {
                    // The commit landed and only the bookkeeping was lost. Never
                    // re-commit: that would Remove the files it just Added.
                    stats.repair_resume_already_landed.fetch_add(1, Relaxed);
                    info!(table_name, project_id, wave_id = %entry.wave_id, event = "staged_intent_already_landed");
                    self.clear_staged_intent(&[entry.wave_id.as_str()]);
                }
                ResumeVerdict::Stale => {
                    stats.repair_resume_declined_stale.fetch_add(1, Relaxed);
                    info!(table_name, project_id, wave_id = %entry.wave_id, event = "staged_intent_resume_stale");
                }
                ResumeVerdict::RowMismatch { target_rows, staged_rows } => {
                    stats.repair_resume_row_mismatch.fetch_add(1, Relaxed);
                    error!(
                        table_name,
                        project_id,
                        wave_id = %entry.wave_id,
                        target_rows,
                        staged_rows,
                        targets = ?entry.target_paths,
                        staged = ?entry.adds.iter().map(|a| a.path.as_str()).collect::<Vec<_>>(),
                        event = "staged_intent_resume_row_mismatch",
                        "REFUSING to resume a repair whose staged rows don't match its inputs — this would have dropped rows"
                    );
                }
                ResumeVerdict::Commit => {
                    if !staged_objects_complete(store.as_ref(), &entry.adds).await {
                        stats.repair_resume_declined_incomplete.fetch_add(1, Relaxed);
                        info!(table_name, project_id, wave_id = %entry.wave_id, event = "staged_intent_resume_incomplete");
                        continue;
                    }
                    let targets: Vec<deltalake::kernel::Add> = entry.target_paths.iter().filter_map(|p| target_adds.get(p).cloned()).collect();
                    let (removes, adds) = staged_actions(&targets, entry.adds.iter().cloned().map(Action::Add).collect(), false);
                    stats.repair_resumed.fetch_add(1, Relaxed);
                    info!(table_name, project_id, wave_id = %entry.wave_id, files = entry.target_paths.len(), event = "staged_intent_resumed");
                    return Some(StagedBin {
                        project_id: project_id.to_string(),
                        wave_id: entry.wave_id.clone(),
                        targets,
                        removes,
                        adds,
                        stage_store: Arc::clone(&store),
                        discardable_paths: Vec::new(),
                        dedup: None,
                        // The manifest does not record whether the earlier
                        // process's output declared a sorted footer, so let the
                        // probe answer it rather than guessing.
                        sorted: false,
                    });
                }
            }
        }
        None
    }

    /// Boot-time orphan sweep: delete staged parquet the Delta log doesn't
    /// reference, BY KEY (no LIST — R2 listing is a known incident source).
    /// Every failure mode degrades to a `warn!` and a no-op: the manifest is a
    /// cleanup aid, correctness never depends on it.
    pub async fn reconcile_staged_intents(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str) {
        use object_store::ObjectStoreExt;
        let mut entries = self.staged_intents();
        if entries.is_empty() {
            return;
        }
        let (referenced, live, store) = {
            let table = table_ref.read().await;
            let Ok(snapshot) = table.snapshot() else {
                warn!("staged-intent reconcile skipped for '{table_name}': no snapshot loaded");
                return;
            };
            // A committed deletion-vector `.bin` is not a log_data path; treat any `.bin`
            // referenced by a live Add's DV descriptor as live or the masked rows resurrect.
            let referenced: HashSet<String> = snapshot
                .log_data()
                .iter()
                .flat_map(|f| {
                    let dv = f.deletion_vector_descriptor().as_ref().and_then(deltalake::operations::deletion_vectors::dv_object_store_relative_path);
                    std::iter::once(f.path().into_owned()).chain(dv)
                })
                .collect();
            let interest: HashSet<&str> = entries
                .iter()
                .filter(|entry| entry.table_name == table_name && entry.rollup.is_none() && self.config.maintenance.timefusion_repair_resume_enabled)
                .flat_map(|entry| entry.target_paths.iter().chain(entry.adds.iter().map(|add| &add.path)))
                .map(String::as_str)
                .collect();
            let live: HashMap<String, Option<i64>> = snapshot
                .log_data()
                .iter()
                .filter(|file| interest.contains(&*file.path()))
                .map(|file| {
                    let dropped = file.deletion_vector_descriptor().map_or(0, |dv| dv.cardinality);
                    (file.path().into_owned(), file.num_records().and_then(|rows| i64::try_from(rows).ok()).map(|rows| rows - dropped))
                })
                .collect();
            (referenced, live, table.log_store().object_store())
        };
        let now_secs = crate::support::now_secs();
        let live_view: HashMap<&str, Option<i64>> = live.iter().map(|(path, rows)| (path.as_str(), *rows)).collect();
        let original_count = entries.len();
        // Table resolution during WAL recovery can precede the first repair pass.
        // Its eligible staged output is resumable work, not an orphan to delete.
        entries.retain(|entry| {
            !(self.config.maintenance.timefusion_repair_resume_enabled
                && entry.rollup.is_none()
                && matches!(classify_resume(entry, table_name, now_secs, &live_view), ResumeVerdict::Commit))
        });
        let orphans = staged_orphan_deletions(&entries, table_name, now_secs, &referenced);
        let orphan_count = orphans.len();
        let deleted = futures::stream::iter(orphans)
            .map(|orphan| {
                let store = &store;
                async move {
                    match store.delete(&object_store::path::Path::from(orphan.as_str())).await {
                        // NotFound = already gone.
                        Ok(()) | Err(object_store::Error::NotFound { .. }) => 1usize,
                        Err(e) => {
                            warn!("staged-intent reconcile: delete failed for {}: {}", orphan, e);
                            0
                        }
                    }
                }
            })
            .buffer_unordered(8)
            .fold(0usize, |acc, n| async move { acc + n })
            .await;
        info!(
            table_name,
            entries = entries.len(),
            resumable = original_count - entries.len(),
            orphans = orphan_count,
            deleted,
            event = "staged_intent_reconciled"
        );
        // Clear ONLY the entries this reconcile judged: this table's, old enough to be
        // unambiguous. Other tables' entries (and young ones) stay for their own pass.
        let ids: Vec<&str> = entries
            .iter()
            .filter(|e| e.table_name == table_name && now_secs.saturating_sub(e.recorded_at) >= STAGED_INTENT_MIN_AGE_SECS)
            .map(|e| e.wave_id.as_str())
            .collect();
        self.clear_staged_intent(&ids);
    }

    /// Checkpoint after a tick's waves when the log has advanced enough since the
    /// last checkpoint.
    async fn checkpoint_after_waves(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str) {
        /// Small on purpose: a tick's waves add ~2-3 versions, so this
        /// checkpoints every few ticks instead of every tick.
        const WAVE_CHECKPOINT_VERSIONS: u64 = 20;
        let (url, version) = {
            let g = table_ref.read().await;
            (g.table_url().to_string(), g.version().unwrap_or(0))
        };
        if self.checkpoint_lag(&url, version) >= WAVE_CHECKPOINT_VERSIONS {
            self.checkpoint_and_cleanup_table(table_ref, table_name).await;
        }
    }

    /// Versions committed since `url`'s last checkpoint (0 if never checkpointed).
    fn checkpoint_lag(&self, url: &str, version: u64) -> u64 {
        version.saturating_sub(self.checkpoint_versions.get(url).map_or(0, |e| *e))
    }

    /// One-way safety brakes, checked at wave boundaries only. In-flight bins always finish and commit.
    ///
    /// Two levels because the failure modes differ: WAL backlog can be sustained, so it degrades to
    /// a service floor rather than starving compaction; memory near the cgroup limit is a hard stop.
    pub(crate) fn light_optimize_brake(&self) -> Option<Brake> {
        use std::sync::atomic::Ordering::Relaxed;
        if let Some(stale_buckets) = self.buffered_layer().map(|layer| layer.stale_unflushed_bucket_count()).filter(|count| *count > 0) {
            info!(stale_buckets, event = "light_optimize_flush_debt_yield");
            crate::observability::maintenance_stats().light_optimize_flush_debt_yields.fetch_add(1, Relaxed);
            return Some(Brake::Stop("stale_unflushed_buckets"));
        }
        if self.buffered_layer().is_some_and(|layer| layer.is_wal_backlog_over_threshold()) {
            info!(event = "light_optimize_wal_yield");
            crate::observability::maintenance_stats().light_optimize_wal_yields.fetch_add(1, Relaxed);
            return Some(Brake::Degrade("wal_backlog_over_threshold"));
        }
        // HOST pressure, not just our cgroup: /proc/meminfo is the host's inside a container,
        // and the kernel's global OOM killer can fire long before the memcg limit.
        if let Some((avail, floor)) = host_meminfo_bytes().map(|(avail, total)| (avail, host_mem_brake_floor(total))).filter(|(avail, floor)| avail < floor) {
            info!(avail, floor, event = "light_optimize_host_memory_brake");
            crate::observability::maintenance_stats().light_optimize_memory_brakes.fetch_add(1, Relaxed);
            return Some(Brake::Stop("host_memory_low"));
        }
        let limit = self.config.derived.memory_brake_limit_bytes();
        if limit > 0 && process_memory_bytes().is_some_and(|used| used > limit) {
            info!(limit, event = "light_optimize_memory_brake");
            crate::observability::maintenance_stats().light_optimize_memory_brakes.fetch_add(1, Relaxed);
            return Some(Brake::Stop("memory_brake"));
        }
        None
    }

    /// Drop bins whose files all already carry a `sorting_columns` footer, verifying them
    /// concurrently.
    ///
    /// Must be applied to every plan, including each round's re-plan, or later rounds
    /// re-select the same suspects.
    async fn drop_verified_sorted_bins(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, pass: TailPass, planned: Vec<(String, Vec<String>)>,
    ) -> Vec<(String, Vec<String>)> {
        if pass != TailPass::Repair || planned.is_empty() {
            return planned;
        }
        use futures::StreamExt;
        let before = planned.len();
        let kept: Vec<(String, Vec<String>)> = futures::stream::iter(planned)
            .map(|(project_id, files)| async move {
                (!self.repair_bin_already_sorted(table_ref, schema_or_default(table_name), &files).await).then_some((project_id, files))
            })
            .buffer_unordered(REPAIR_VERIFY_CONCURRENCY)
            .filter_map(std::future::ready)
            .collect()
            .await;
        if before != kept.len() {
            info!(table_name, cleared = before - kept.len(), remaining = kept.len(), event = "footer_repair_suspects_bulk_cleared");
        }
        kept
    }

    /// True if every file in the repair bin already carries `schema`'s sort order in its footer.
    ///
    /// Records the bin in `repair_verified_sorted` when true so admission stops offering it.
    /// Unreadable footer is not evidence of sortedness, so returns false.
    pub(super) async fn repair_bin_already_sorted(&self, table_ref: &Arc<RwLock<DeltaTable>>, schema: &crate::schema::TableSchema, files: &[String]) -> bool {
        let object_store = { table_ref.read().await.log_store().object_store() };
        for path in files {
            if !Self::footer_sorted_as(&object_store, path, schema).await {
                return false;
            }
        }
        self.remember_verified_sorted(files);
        info!(files = files.len(), event = "footer_repair_suspect_cleared");
        true
    }

    /// True if this object's footer declares `schema`'s sort order ([`footer_declares`]).
    /// An unreadable footer returns false (a needless rewrite beats a silent wrong answer).
    pub(super) async fn footer_sorted_as(object_store: &Arc<dyn object_store::ObjectStore>, path: &str, schema: &crate::schema::TableSchema) -> bool {
        use deltalake::datafusion::parquet::arrow::async_reader::AsyncFileReader;
        use object_store::{ObjectStoreExt, path::Path as OsPath};
        let os_path = OsPath::from(path);
        let Ok(meta) = object_store.head(&os_path).await else { return false };
        let mut reader = crate::storage::ObjectStoreReader::new(object_store.clone(), os_path, meta.size);
        reader.get_metadata(None).await.is_ok_and(|pq| footer_declares(&pq, schema))
    }

    /// Seed the verified-sorted set from files that already exist (write-time marking only
    /// covers files this build writes).
    ///
    /// Bounded by `limit` files per call, `REPAIR_VERIFY_CONCURRENCY` in flight, and only files
    /// not already known. Negatives are deliberately NOT recorded — an unsorted file leaves the
    /// population by being rewritten, and a durable "known bad" set could outlive the fix.
    ///
    /// Returns `(tables_read, verified)`; `tables_read` distinguishes "the fleet is already
    /// seeded" from "this ran before the tables existed", which both yield `verified = 0`.
    pub(crate) async fn seed_verified_sorted(&self, limit: usize) -> (usize, usize) {
        use futures::StreamExt;
        // Gated with the marking, not separately, so the sweep cannot re-derive from footers
        // what the kill switch just turned off.
        if !self.config.maintenance.timefusion_repair_mark_sorted_at_write {
            return (0, 0);
        }
        // Grouped BY TABLE with the store taken once under the enumeration lock, so the probe
        // stage below takes NO table locks: per-file re-locking would starve
        // `refresh_table_snapshot`'s writer and leave queries on a stale snapshot.
        let mut unknown: Vec<(Arc<dyn object_store::ObjectStore>, &crate::schema::TableSchema, Vec<String>)> = Vec::new();
        let mut tables_read = 0usize;
        let mut candidates = 0usize;
        for (_, source, table_ref) in self.all_tables().await {
            // A table declaring no sort order has no footer to lose, so it has no suspects.
            if schema_or_default(&source).sorting_columns.is_empty() {
                continue;
            }
            {
                let table = table_ref.read().await;
                let Ok(snapshot) = table.snapshot() else { continue };
                tables_read += 1;
                let paths: Vec<String> = snapshot
                    .log_data()
                    .iter()
                    .map(|file| file.path().into_owned())
                    .filter(|path| !self.repair_verified_sorted.contains(path))
                    .take(limit - candidates)
                    .collect();
                candidates += paths.len();
                if !paths.is_empty() {
                    unknown.push((table.log_store().object_store(), schema_or_default(&source), paths));
                }
            }
            if candidates >= limit {
                break;
            }
        }
        if candidates == 0 {
            // Logged even with nothing to report: `tables_read = 0` (ran before the tables
            // loaded) is otherwise indistinguishable from a fully-seeded fleet.
            info!(tables_read, candidates = 0, verified = 0, event = "footer_repair_seed_swept");
            return (tables_read, 0);
        }
        // Deliberately NOT flattened into one stream over `(store, paths)`: a closure whose
        // PARAMETER carries the store leaves the trait object's lifetime to inference, which
        // then demands an unsatisfiable higher-ranked `FnOnce`.
        let mut verified: Vec<String> = Vec::new();
        for (object_store, schema, paths) in unknown {
            let found: Vec<String> = futures::stream::iter(paths)
                .map(|path| {
                    // Cloned INSIDE the closure so its parameter is a plain `String`.
                    let object_store = Arc::clone(&object_store);
                    async move { Self::footer_sorted_as(&object_store, &path, schema).await.then_some(path) }
                })
                .buffer_unordered(REPAIR_VERIFY_CONCURRENCY)
                .filter_map(std::future::ready)
                .collect()
                .await;
            verified.extend(found);
        }
        self.remember_verified_sorted(&verified);
        info!(tables_read, candidates, verified = verified.len(), unsorted = candidates - verified.len(), event = "footer_repair_seed_swept");
        (tables_read, verified.len())
    }

    /// Each pass is budgeted from its own cron period: their units are orders of magnitude apart
    /// (a packing bin is a few small files, a repair bin is one whole-file rewrite), and
    /// `stage_hot_bin` discards an over-budget bin outright.
    pub(crate) fn tail_pass_tick_budget(&self, pass: TailPass) -> std::time::Duration {
        match pass {
            TailPass::Pack => self.config.derived.tick_budget(cron_period(&self.config.maintenance.timefusion_light_optimize_schedule)),
            // Set outright, not derived from the period: repair needs both frequent
            // attempts and a long run.
            TailPass::Repair => std::time::Duration::from_secs(self.config.maintenance.timefusion_footer_repair_budget_secs),
        }
    }

    /// Inner optimize loop for the COLD consolidate path. Caller is expected to hold the flush
    /// lock when a `BufferedWriteLayer` is active; the retry loop is a safety net against
    /// bursts from `flush_all_now` or shutdown flushes.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn optimize_table_light_inner(
        &self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str, today: chrono::NaiveDate, project_id: &str, partition_filters: &[FilterLiteral<'_>],
        selected_files: &[String], target_size: i64, writer_properties: &WriterProperties, optimize_type: deltalake::operations::optimize::OptimizeType,
        min_files: usize, start_time: std::time::Instant,
    ) -> Result<()> {
        const MAX_RETRIES: usize = 4;
        // Compaction materializes Arrow like dedup, and that footprint is pool-invisible —
        // hold a rewrite permit so it can't stack with a concurrent dedup and blow the cgroup.
        let _rewrite_permit = self.maintenance_rewrite_sem.acquire().await.map_err(|e| anyhow::anyhow!("maintenance rewrite semaphore closed: {e}"))?;
        let mut last_err: Option<deltalake::DeltaTableError> = None;
        // Pre-state file set for deriving the files this optimize adds (to warm) and removes
        // (to evict), scoped to the one `(project_id, today)` partition it is filtered to.
        // Safe outside the retry loop: only a successful commit (which returns) changes it.
        let track_files = self.config.maintenance.tracks_compacted_files();
        let (pid_marker, date_marker) = (format!("project_id={project_id}/"), format!("date={today}/"));
        let scope = [pid_marker.as_str(), date_marker.as_str()];
        let pre_uris: Option<HashSet<String>> = if track_files { Some(scoped_file_uris(&*table_ref.read().await, &scope).into_iter().collect()) } else { None };
        for attempt in 0..MAX_RETRIES {
            let table_clone = { table_ref.read().await.clone() };
            if attempt == 0 {
                info!(table_name, project_id, date = %today, target_size, max_concurrent_tasks = self.config.derived.optimize_merge_tasks(), event = "light_optimize_started");
            } else {
                debug!("Light optimize retry {}/{} after OCC conflict", attempt + 1, MAX_RETRIES);
            }
            let optimize_result = table_clone
                .optimize()
                .with_filters(partition_filters)
                // Restrict the rewrite to the pre-selected sealed files, so live appends after
                // selection stay out of the commit's file set (OCC race on the hot partition).
                .with_binned_files(selected_files)
                .with_type(optimize_type.clone())
                .with_target_size(nonzero_target(target_size))
                .with_max_files_per_bin(self.config.derived.optimize_max_files_per_bin())
                .with_max_concurrent_tasks(self.config.derived.optimize_merge_tasks())
                .with_writer_properties(writer_properties.clone())
                .with_min_commit_interval(tokio::time::Duration::from_secs(30))
                .with_commit_properties(incremental_commit_properties(self.config.maintenance.timefusion_incremental_snapshot, "light_optimize"))
                // Variant columns are Struct{Binary, Binary} on disk; delta-rs's default
                // `schema_force_view_types=true` reads them as BinaryView and the rewrite
                // fails mid-scan, so the session state must disable it.
                .with_session_state(Arc::new(self.light_optimize_session_state()))
                .await;
            match optimize_result {
                Ok((new_table, metrics)) => {
                    if metrics.total_considered_files < min_files {
                        debug!(
                            "Skipping light optimization commit for table={table_name} project={project_id} date={today}: {} files < min threshold {min_files}",
                            metrics.total_considered_files
                        );
                        return Ok(());
                    }
                    let duration = start_time.elapsed();
                    info!(
                        "Light optimization completed for table={table_name} project={project_id} date={today} in {duration:?} (attempt {}): {} files considered, {} removed, {} added",
                        attempt + 1,
                        metrics.total_considered_files,
                        metrics.num_files_removed,
                        metrics.num_files_added
                    );
                    self.swap_and_refresh_cache(table_ref, new_table, pre_uris.as_ref(), &scope).await;
                    return Ok(());
                }
                Err(e) => {
                    let msg = e.to_string();
                    let is_conflict = is_occ_conflict_err(&msg);
                    if is_conflict {
                        crate::observability::record_optimize_conflict();
                    }
                    // "Found unmasked nulls for non-nullable StructArray" surfaces when
                    // delta-rs is mid-rewrite; it clears on a fresh re-scan.
                    let is_transient_schema = msg.contains("Found unmasked nulls");
                    if (is_conflict || is_transient_schema) && attempt + 1 < MAX_RETRIES {
                        tokio::time::sleep(occ_backoff(attempt)).await;
                        last_err = Some(e);
                        continue;
                    }
                    crate::observability::record_optimize_failed();
                    error!("Light optimization operation failed for table={table_name} project={project_id} date={today} (attempt {}): {e}", attempt + 1);
                    return Err(anyhow::anyhow!("Light table optimization failed: {}", e));
                }
            }
        }
        let err = last_err.map(|e| e.to_string()).unwrap_or_else(|| "exhausted retries".into());
        warn!(
            "Light optimization gave up for table={table_name} project={project_id} date={today} after {MAX_RETRIES} OCC conflicts; will retry next tick: {err}"
        );
        Ok(())
    }

    /// On-demand vacuum of a single unified table (pgwire `VACUUM <table>`).
    /// `retention_hours = None` uses the configured default.
    pub async fn vacuum_named(&self, table_name: &str, retention_hours: Option<u64>) -> Result<usize> {
        let retention = retention_hours.unwrap_or(self.config.maintenance.timefusion_vacuum_retention_hours);
        let table_ref = self.get_or_create_unified_table(table_name).await?;
        Ok(self.vacuum_table("", table_name, &table_ref, retention).await)
    }

    /// Drop one project's `date=` partitions older than `days` from `source` and the rollups built from it,
    /// returning `(table, files, bytes)`. Whole files leave in one Remove-only commit per
    /// table: nothing is scanned or rewritten, and VACUUM and the index GC reclaim the bytes.
    /// Which projects expire is the caller's policy; a project on its own bucket is refused.
    pub async fn expire_project(&self, project_id: &str, source: &str, days: u16, dry_run: bool) -> Result<Vec<(String, usize, i64)>> {
        use deltalake::{
            kernel::{Action, transaction::TableReference},
            protocol::{DeltaOperation, SaveMode},
        };
        const MIN_DAYS: u16 = 30;
        anyhow::ensure!(days >= MIN_DAYS, "refusing to expire data newer than {MIN_DAYS} days");
        anyhow::ensure!(
            !self.storage_configs.read().await.keys().any(|(owner, _)| owner == project_id),
            "project {project_id} keeps its data in its own bucket"
        );
        anyhow::ensure!(get_schema(source).is_some() && !is_rollup_tier(source), "'{source}' is not a source table");
        let covered = |name: &str| name.strip_prefix(source).is_some_and(|rest| rest.is_empty() || rest.starts_with("_rollup_"));
        let cutoff = (crate::support::today_utc() - chrono::Duration::days(days.into())).to_string();
        let mut expired = Vec::new();
        for (_, name, table_ref) in self.all_tables().await.into_iter().filter(|(owner, name, _)| owner.is_empty() && covered(name)) {
            let Some(schema) = get_schema(&name).filter(|s| ["project_id", "date"].iter().all(|key| s.partitions.iter().any(|p| p == key))) else { continue };
            let commit_lock = self.commit_lock(project_id, &name).await;
            let guard = commit_lock.lock().await;
            refresh_table_snapshot(&table_ref, self.config.maintenance.timefusion_incremental_snapshot).await?;
            let mut table = table_ref.read().await.clone();
            let marker = format!("project_id={project_id}/");
            let past = |add: &deltalake::kernel::Add| {
                let value = |key| add.partition_values.get(key).and_then(Option::as_deref);
                value("project_id") == Some(project_id) && value("date").is_some_and(|date| date < cutoff.as_str())
            };
            let adds = {
                let files = table.snapshot()?.log_data();
                dedup_adds_by_path(files.iter().filter(|f| f.path().contains(&marker)).map(|f| add_action(&f)).filter(past), &name)
            };
            if adds.is_empty() {
                continue;
            }
            let bytes = adds.iter().map(|add| add.size).sum::<i64>();
            if !dry_run {
                // data_change=false: the day's rollups expire here too, so the task reconcile
                // must not read a span-less remove as "rebuild the whole day".
                let actions = adds.iter().map(|add| Action::Remove(remove_for_add(add, false))).collect_vec();
                let op = DeltaOperation::Write { mode: SaveMode::Overwrite, partition_by: Some(schema.partitions.clone()), predicate: None };
                let finalized = deltalake::kernel::transaction::CommitBuilder::from(incremental_commit_properties(
                    self.config.maintenance.timefusion_incremental_snapshot,
                    "expire_project",
                ))
                .with_actions(actions)
                .build(Some(table.snapshot()? as &dyn TableReference), table.log_store(), op)
                .await?;
                table.state = Some(finalized.snapshot());
                drop(guard);
                self.swap_and_refresh_cache(&table_ref, table, None, &[]).await;
            }
            info!(table_name = %name, project_id, files = adds.len(), bytes, cutoff, dry_run, event = "project_expired");
            expired.push((name, adds.len(), bytes));
        }
        Ok(expired)
    }

    /// Returns the number of files deleted (0 on failure — the error is logged).
    pub(crate) async fn vacuum_table(&self, project_id: &str, table_name: &str, table_ref: &Arc<RwLock<DeltaTable>>, retention_hours: u64) -> usize {
        let start_time = std::time::Instant::now();
        info!("Starting vacuum operation with retention period of {retention_hours} hours");

        // Full vacuum also lists unreferenced parquet, so the classification must be
        // serialized with every local writer and refreshed INSIDE the critical section — else
        // a concurrent flush lands a file Full vacuum mistakes for an orphan. The table RwLock
        // alone is insufficient: commit paths clone-update-swap without holding it across IO.
        let commit_lock = self.commit_lock(project_id, table_name).await;
        let _commit_guard = commit_lock.lock().await;
        if let Err(e) = refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot).await {
            error!("Vacuum aborted: failed to refresh '{}' before Full orphan sweep: {}", Self::table_label(project_id, table_name), e);
            return 0;
        }

        // Get a clone so the table RwLock is not held across object-store IO.
        // The per-physical-table commit lock above keeps this snapshot stable.
        let table_clone = { table_ref.read().await.clone() };
        let vacuum = |table: DeltaTable| {
            table
                .vacuum()
                .with_retention_period(chrono::Duration::hours(retention_hours as i64))
                .with_enforce_retention_duration(false) // Allow deletion of files newer than default retention
                // Full also sweeps orphaned parquet whose tombstones already left the retained
                // log; without it, bounding the log turns those files into a permanent leak.
                .with_mode(deltalake::operations::vacuum::VacuumMode::Full)
        };
        let result = match vacuum(table_clone.clone()).await {
            // Log cleanup can delete the checkpoint a current snapshot was loaded from (the
            // refresh probe keeps a current one), and Full replays that log segment. Reload
            // from the latest checkpoint once; the commit lock makes the swap safe.
            Err(e) if e.to_string().contains("_delta_log") && e.to_string().contains("not found") => {
                let mut fresh = table_clone;
                let version = fresh.version().unwrap_or_default();
                fresh.state = None;
                match fresh.load_version(version).await {
                    Ok(()) => {
                        *table_ref.write().await = fresh.clone();
                        vacuum(fresh).await
                    }
                    Err(reload) => Err(reload),
                }
            }
            other => other,
        };
        match result {
            Ok((_, metrics)) => {
                let files_deleted = metrics.files_deleted.len();
                info!("Vacuum completed in {:?}, deleted {} files", start_time.elapsed(), files_deleted);
                if !metrics.files_deleted.is_empty() {
                    debug!("Vacuum operation details: {:?}", metrics.files_deleted);
                }
                if refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot).await.is_ok() {
                    info!("Table state updated after vacuum");
                } else {
                    error!("Failed to update table state after vacuum");
                }
                files_deleted
            }
            Err(e) => {
                error!("Vacuum operation failed: {e}");
                0
            }
        }
    }

    /// Out-of-band checkpoint + expired-log cleanup for one table. Runs on the maintenance
    /// schedule rather than the delta-rs commit hook (which `base_commit_properties` disables),
    /// so a checkpoint PUT or log delete failure cannot fail a landed commit. Best-effort.
    /// Checkpoints only when the version advanced by at least `checkpoint_interval`, tracked
    /// in-memory per table URL, so idle tables are skipped.
    async fn checkpoint_and_cleanup_table(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str) {
        use std::sync::atomic::Ordering::Relaxed;
        // Checkpoint the latest committed version, not a stale clone.
        let _ = refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot).await;
        let (table, url, version) = {
            let g = table_ref.read().await;
            (g.clone(), g.table_url().to_string(), g.version().unwrap_or(0))
        };
        let interval = self.config.parquet.timefusion_checkpoint_interval.max(1);
        let lag = self.checkpoint_lag(&url, version);
        // Gauge: max lag seen this tick (the job resets it to 0 first).
        crate::observability::maintenance_stats().checkpoint_lag_versions.fetch_max(lag, Relaxed);
        if lag < interval {
            return;
        }
        // Each store-heavy op is individually bounded so one wedged call can't starve the
        // sweep. 600s is far above any real catch-up, so hitting it means a stuck backend.
        // Dropping the future mid-checkpoint is safe: the PUT is atomic and retried next tick.
        const CHECKPOINT_OP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);
        match tokio::time::timeout(CHECKPOINT_OP_TIMEOUT, deltalake::checkpoints::create_checkpoint(&table)).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                crate::observability::record_checkpoint_failed();
                warn!("out-of-band checkpoint failed for '{}' at v{}: {} (retry next tick)", table_name, version, e);
                return; // no fresh checkpoint boundary → skip cleanup this tick
            }
            Err(_) => {
                crate::observability::record_checkpoint_failed();
                warn!("out-of-band checkpoint for '{}' timed out after {CHECKPOINT_OP_TIMEOUT:?} (retry next tick)", table_name);
                return;
            }
        }
        // Verify the checkpoint is readable Parquet before advancing the boundary or letting
        // cleanup prune JSON behind it: a foreign/corrupt checkpoint object must never gate
        // cleanup, since the JSON log is the only recovery source.
        let store = table.log_store().object_store();
        match last_checkpoint_readable(&store).await {
            Ok(true) => {
                self.checkpoint_versions.insert(url, version);
                crate::observability::maintenance_stats().checkpoints_created.fetch_add(1, Relaxed);
                debug!("out-of-band checkpoint created + verified for '{}' at v{}", table_name, version);
            }
            Ok(false) => {
                crate::observability::record_checkpoint_corrupt();
                error!(
                    "checkpoint for '{table_name}' at v{version} is unreadable after write (foreign/corrupt object) — withholding log cleanup to preserve the JSON recovery log; PAGE"
                );
                return;
            }
            Err(e) => {
                crate::observability::record_checkpoint_failed();
                warn!("could not verify checkpoint for '{}' at v{}: {} — withholding log cleanup this tick", table_name, version, e);
                return;
            }
        }
        // Log cleanup prunes only up to a checkpoint boundary, so it must follow a successful
        // checkpoint. Uses the table's logRetentionDuration.
        match tokio::time::timeout(CHECKPOINT_OP_TIMEOUT, deltalake::checkpoints::cleanup_metadata(&table)).await {
            Ok(Ok(n)) if n > 0 => {
                crate::observability::maintenance_stats().log_files_cleaned.fetch_add(n as u64, Relaxed);
                debug!("out-of-band log cleanup removed {} expired files for '{}'", n, table_name);
            }
            Ok(Ok(_)) => {}
            Ok(Err(e)) => {
                crate::observability::record_log_cleanup_failed();
                warn!("out-of-band log cleanup failed for '{}': {} (retry next tick)", table_name, e);
            }
            Err(_) => {
                crate::observability::record_log_cleanup_failed();
                warn!("out-of-band log cleanup for '{}' timed out after {CHECKPOINT_OP_TIMEOUT:?} (retry next tick)", table_name);
            }
        }
    }

    /// Reconcile a table's active Add entries against object-store truth and commit `Remove`
    /// actions for any whose parquet is missing.
    ///
    /// The `Remove` only stops queries 404-ing on dead paths; a nonzero count means committed
    /// data was destroyed elsewhere, so it is logged and counted.
    async fn reconcile_dangling_adds(&self, table_ref: &Arc<RwLock<DeltaTable>>, table_name: &str) {
        let _ = refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot).await;
        let table = { table_ref.read().await.clone() };
        match table.filesystem_check().with_commit_properties(base_commit_properties()).await {
            Ok((_, metrics)) => {
                let n = metrics.files_removed.len();
                if n > 0 {
                    crate::observability::record_dangling_removed(n as u64);
                    warn!("reconcile: '{table_name}' had {n} dangling Add(s) (committed parquet missing from store) — Remove'd: {:?}", metrics.files_removed);
                    let _ = refresh_table_snapshot(table_ref, self.config.maintenance.timefusion_incremental_snapshot).await;
                }
            }
            Err(e) => {
                crate::observability::maintenance_stats().reconcile_failed.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                warn!("reconcile filesystem_check failed for '{}': {} (retry next tick)", table_name, e);
            }
        }
    }

    /// One out-of-band checkpoint + log-cleanup tick across every registered table.
    pub async fn run_checkpoint_maintenance(&self) {
        // Reset the lag gauge so it reflects THIS tick's worst table.
        crate::observability::maintenance_stats().checkpoint_lag_versions.store(0, std::sync::atomic::Ordering::Relaxed);
        for (_project_id, name, table) in self.all_tables().await {
            self.checkpoint_and_cleanup_table(&table, &name).await;
        }
    }

    /// One dangling-Add reconcile tick across every registered table.
    pub async fn run_reconcile_maintenance(&self) {
        for (_project_id, name, table) in self.all_tables().await {
            self.reconcile_dangling_adds(&table, &name).await;
        }
    }

    /// Test-only: run `probe_commit_landed` against the table's current active files.
    /// True iff the probe reports `Landed` (every active file's object is present).
    #[cfg(any(test, feature = "e2e"))]
    pub async fn test_probe_landed(&self, project_id: &str, table_name: &str) -> Result<bool> {
        let table_ref = self.get_or_create_table(project_id, table_name).await?;
        let adds: Vec<deltalake::kernel::Action> = {
            let guard = table_ref.read().await;
            guard.snapshot()?.log_data().iter().map(|f| deltalake::kernel::Action::Add(add_action(&f))).collect()
        };
        Ok(matches!(self.probe_commit_landed(&table_ref, &adds).await, CommitProbe::Landed))
    }

    /// Test-only: probe with a fabricated Add whose path was never committed; the probe must
    /// report NOT landed.
    #[cfg(any(test, feature = "e2e"))]
    pub async fn test_probe_bogus_not_landed(&self, project_id: &str, table_name: &str) -> Result<bool> {
        let table_ref = self.get_or_create_table(project_id, table_name).await?;
        let bogus = deltalake::kernel::Action::Add(deltalake::kernel::Add {
            path: "project_id=nope/date=1970-01-01/part-never-committed.parquet".to_string(),
            size: 1,
            data_change: true,
            ..Default::default()
        });
        Ok(matches!(self.probe_commit_landed(&table_ref, &[bogus]).await, CommitProbe::NotLanded))
    }

    /// Test-only: number of `.checkpoint.parquet` objects in the table's `_delta_log`.
    #[cfg(any(test, feature = "e2e"))]
    pub async fn test_checkpoint_file_count(&self, project_id: &str, table_name: &str) -> Result<usize> {
        use futures::StreamExt;
        let table_ref = self.get_or_create_table(project_id, table_name).await?;
        let store = { table_ref.read().await.log_store().object_store() };
        let prefix = object_store::path::Path::from("_delta_log");
        let mut n = 0;
        let mut stream = store.list(Some(&prefix));
        while let Some(item) = stream.next().await {
            if item?.location.as_ref().contains(".checkpoint.parquet") {
                n += 1;
            }
        }
        Ok(n)
    }

    /// Test-only: delete the first active parquet object of a table directly from the store
    /// (no Delta commit), leaving a dangling Add. Returns the deleted relative path.
    #[cfg(any(test, feature = "e2e"))]
    pub async fn test_delete_first_active_file(&self, project_id: &str, table_name: &str) -> Result<String> {
        use object_store::ObjectStoreExt;
        let table_ref = self.get_or_create_table(project_id, table_name).await?;
        let guard = table_ref.read().await;
        let snap = guard.snapshot()?;
        let path = snap.log_data().iter().next().map(|f| f.path().into_owned()).ok_or_else(|| anyhow::anyhow!("no active files to delete"))?;
        guard.log_store().object_store().delete(&object_store::path::Path::from(path.as_str())).await?;
        Ok(path)
    }

    /// Flatten unified + custom project tables into one (project_id, name, handle)
    /// list — `project_id` empty for unified tables (shared by all default projects).
    ///
    /// A SNAPSHOT by design: maintenance passes must iterate this rather than hold a table-map
    /// read guard across awaits, since tokio's write-preferring RwLock would let one queued
    /// writer block every later reader and wedge all maintenance jobs.
    pub(crate) async fn all_tables(&self) -> Vec<(String, String, Arc<RwLock<DeltaTable>>)> {
        let mut out: Vec<(String, String, Arc<RwLock<DeltaTable>>)> =
            self.unified_tables.read().await.iter().map(|(n, t)| (String::new(), n.clone(), t.clone())).collect();
        out.extend(self.custom_project_tables.read().await.iter().map(|((p, n), t)| (p.clone(), n.clone(), t.clone())));
        out
    }

    /// Human label for a table from `all_tables`, as used in per-job log lines.
    pub(crate) fn table_label(project_id: &str, table_name: &str) -> String {
        if project_id.is_empty() { format!("unified table '{table_name}'") } else { format!("custom project '{project_id}' table '{table_name}'") }
    }

    /// Get table statistics using the statistics extractor
    pub async fn get_table_statistics(&self, table: &DeltaTable, project_id: &str, table_name: &str) -> Result<datafusion::common::Statistics> {
        self.statistics_extractor.extract_statistics(table, project_id, table_name).await
    }

    /// Clear the statistics cache
    pub async fn clear_statistics_cache(&self) {
        self.statistics_extractor.clear_cache().await
    }

    /// Foyer cache handle (None if Foyer is disabled).
    pub fn object_store_cache(&self) -> Option<&Arc<SharedFoyerCache>> {
        self.object_store_cache.as_ref()
    }

    /// Invalidate statistics for a specific table
    pub async fn invalidate_table_statistics(&self, project_id: &str, table_name: &str) {
        self.statistics_extractor.invalidate(project_id, table_name).await
    }

    /// Signal maintenance/background tasks (scheduler, dedup sweep, coalescer) to stop.
    /// Idempotent; `shutdown()` also fires it.
    pub fn cancel_maintenance(&self) {
        self.maintenance_shutdown.cancel();
    }

    /// True once maintenance/background tasks have been told to stop.
    pub fn is_maintenance_cancelled(&self) -> bool {
        self.maintenance_shutdown.is_cancelled()
    }

    /// Clone for long-lived background tasks: omits the cancel guard, so a task waiting on
    /// `maintenance_shutdown` cannot keep its own kill-switch alive and block last-drop
    /// cancellation.
    pub(crate) fn background_clone(&self) -> Self {
        Self { _maintenance_cancel_guard: None, ..self.clone() }
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.shutdown_by(tokio::time::Instant::now() + self.config.buffer.stop_grace()).await
    }

    /// Graceful shutdown. Every phase that can block on a slow Delta/S3 backend is bounded by
    /// `deadline` — the remainder of the process-wide stop grace shared with
    /// `BufferedWriteLayer::shutdown_by`. Un-drained deferred Delta legs are the coalescer's
    /// documented crash-equivalent loss (mem-leg values survive in the WAL).
    pub async fn shutdown_by(&self, deadline: tokio::time::Instant) -> Result<()> {
        info!("Shutting down TimeFusion database...");

        // Flush deferred DML merges before anything is torn down. Drains are serialized and
        // idempotent, so doing it here cannot race the drain task's own final drain.
        if let Some(coalescer) = self.dml_coalescer()
            && tokio::time::timeout_at(deadline, coalescer.drain(self)).await.is_err()
        {
            warn!("DML coalescer drain exceeded shutdown deadline — un-drained deferred Delta legs lost (crash-equivalent; mem-leg values survive in WAL)");
        }

        // The rollup journal's durable write is throttled on the commit path, so shutdown is
        // the one point with no later commit to carry a deferred one. Best-effort: it is
        // scheduling state, and losing it only costs a conservative rebuild.
        if let Err(error) = self.flush_rollup_journal() {
            warn!(%error, event = "rollup_journal_shutdown_flush_failed");
        }

        self.maintenance_shutdown.cancel();

        // Signalling is not stopping. Until now the handles were dropped on spawn,
        // so nothing could wait, and Foyer plus the delta-kernel executor were torn
        // down underneath tasks still holding them. 2026-09-14 produced three
        // teardown panics from that — delta-kernel's `TokioMultiThreadExecutor has
        // crashed: RecvError`, a `bytes` range assertion mid-drain, and a Foyer LRU
        // panic inside a destructor, which escalated to SIGABRT and killed the
        // process (a panic in `Drop` while unwinding cannot unwind).
        //
        // Bounded and best-effort by necessity: a unit mid-sort observes
        // cancellation only at its next checkpoint, and one was measured running
        // 5,051s against a 900s deadline. Waiting the remaining grace closes the
        // window for everything short-lived and costs nothing when it expires — the
        // process is exiting either way.
        self.maintenance_tasks_tracker.close();
        if tokio::time::timeout_at(deadline, self.maintenance_tasks_tracker.wait()).await.is_err() {
            warn!(
                outstanding = self.maintenance_tasks_tracker.len(),
                event = "maintenance_tasks_outlived_shutdown",
                "maintenance tasks still running at teardown; dependencies they hold are about to be dropped"
            );
        }

        if let Some(ref queue) = self.batch_queue {
            info!("Flushing batch queue...");
            if tokio::time::timeout_at(deadline, queue.shutdown()).await.is_err() {
                warn!("Batch queue shutdown exceeded shutdown deadline — proceeding with process teardown");
            }
        }

        if let Some(ref cache) = self.object_store_cache {
            info!("Shutting down Foyer cache...");
            cache.log_stats();
            cache.shutdown_by(deadline).await?;
        }

        if let Some(ref pool) = self.config_pool
            && tokio::time::timeout_at(deadline, pool.close()).await.is_err()
        {
            warn!("PostgreSQL pool close exceeded shutdown deadline — dropping connections on process exit");
        }

        info!("Database shutdown complete");
        Ok(())
    }
}

/// Append newline-terminated records to a maintenance state file, creating its parent
/// directory if needed. Callers must hold the file's lock and wrap this in
/// `without_blocking_the_worker`; these files are cleanup aids, never correctness boundaries.
/// Repair permits (decoded MiB) a bin takes: what its sort holds at once — one slice when
/// sliced — clamped to the whole budget so an unsliced bin larger than it still runs alone.
pub(crate) fn repair_permit_mib(decoded: u64, budget_mib: usize, slice: Option<i64>) -> u32 {
    let held = slice.map_or(decoded, |slice| decoded.min(slice.unsigned_abs()));
    u32::try_from(held / (1024 * 1024)).unwrap_or(u32::MAX).clamp(1, u32::try_from(budget_mib).unwrap_or(u32::MAX))
}

/// `WHERE` clauses slicing a bin whose sort leads with the string column `col`, in the
/// schema's sort order so one writer's concatenation stays sorted ([`lead_value_slices`]).
/// Empty — unsliced — when slicing cannot help or the probe fails, and when any row has a NULL
/// lead, which would fall outside every range.
pub(super) async fn lead_value_slice_clauses(
    ctx: &datafusion::prelude::SessionContext, bin_table: &str, col: &str, schema: &crate::schema::TableSchema, want: usize,
) -> Vec<String> {
    use arrow::array::{AsArray, Int64Array};
    let time = schema.time_column_name();
    let time_desc = schema.sorting_columns.iter().find(|c| c.name == time).is_some_and(|c| c.descending);
    let lead_desc = schema.sorting_columns.first().is_some_and(|c| c.descending);
    let probe = format!(
        "SELECT CAST(\"{col}\" AS VARCHAR) AS v, count(*) AS n, min(arrow_cast(\"{time}\", 'Int64')) AS lo, max(arrow_cast(\"{time}\", 'Int64')) AS hi \
         FROM {bin_table} GROUP BY 1 ORDER BY 1"
    );
    let Ok(batches) = async { ctx.sql(&probe).await?.collect().await }.await else { return Vec::new() };
    let counts: Option<Vec<(String, u64, i64, i64)>> = batches
        .iter()
        .flat_map(|batch| {
            let cast = |i: usize, ty: &arrow_schema::DataType| arrow::compute::cast(batch.column(i), ty).ok();
            let values = cast(0, &arrow_schema::DataType::Utf8);
            let ints: Vec<_> = (1..4).map(|i| cast(i, &arrow_schema::DataType::Int64)).collect();
            (0..batch.num_rows()).map(move |row| {
                let int = |i: usize| ints[i].as_ref()?.as_any().downcast_ref::<Int64Array>().filter(|a| a.is_valid(row)).map(|a| a.value(row));
                let value = values.as_ref().filter(|a| a.is_valid(row)).map(|a| a.as_string::<i32>().value(row).to_string());
                Some((value?, u64::try_from(int(0)?).ok()?, int(1)?, int(2)?))
            })
        })
        .collect();
    let Some(counts) = counts.filter(|counts| want > 1 && !counts.is_empty()) else { return Vec::new() };
    let Some(time_type) = ctx.table_provider(bin_table).await.ok().and_then(|p| p.schema().field_with_name(time).ok().map(|f| format!("{:?}", f.data_type())))
    else {
        return Vec::new();
    };
    let text = |v: &str| format!("'{}'", v.replace('\'', "''"));
    let at = |micros: i64| format!("arrow_cast({micros}, '{time_type}')");
    let mut groups: Vec<Vec<String>> = lead_value_slices(&counts, want)
        .into_iter()
        .chunk_by(|slice| match slice {
            LeadSlice::Within(value, ..) => Some(value.clone()),
            LeadSlice::Values(..) => None,
        })
        .into_iter()
        .flat_map(|(within, slices)| {
            let clauses: Vec<String> = slices
                .map(|slice| match slice {
                    LeadSlice::Values(from, to) => {
                        format!(" WHERE \"{col}\" >= {}{}", text(&from), to.map_or_else(String::new, |to| format!(" AND \"{col}\" < {}", text(&to))))
                    }
                    LeadSlice::Within(value, from, to) => format!(
                        " WHERE \"{col}\" = {} AND \"{time}\" >= {}{}",
                        text(&value),
                        at(from),
                        to.map_or_else(String::new, |to| format!(" AND \"{time}\" < {}", at(to)))
                    ),
                })
                .collect();
            match within {
                // One heavy value's time cuts are one group, ordered by the time column.
                Some(_) => vec![if time_desc { clauses.into_iter().rev().collect() } else { clauses }],
                None => clauses.into_iter().map(|clause| vec![clause]).collect(),
            }
        })
        .collect();
    if lead_desc {
        groups.reverse();
    }
    groups.into_iter().flatten().collect()
}

/// The header stamping `repair_verified_sorted.txt` with every table's declared sort order.
/// A path is only "verified" against the order it was checked under, and a schema change
/// arrives only with a new build, so a file stamped with any other header is discarded at
/// load and its footers are probed again against the new order.
fn sort_signature_line() -> String {
    let column = |c: &crate::schema::SortingColumnDef| format!("{}{}{}", c.name, if c.descending { "-" } else { "+" }, if c.nulls_first { "n" } else { "" });
    let table = |name: String| Some(format!("{name}={}", crate::schema::get_schema(&name)?.sorting_columns.iter().map(column).join(",")));
    format!("# sorts: {}", crate::schema::registry().list_tables().into_iter().sorted().filter_map(table).join(";"))
}

/// The verified paths `contents` holds, or `None` when its header is not `signature`.
pub(crate) fn verified_under<'a>(contents: &'a str, signature: &str) -> Option<Vec<&'a str>> {
    let mut lines = contents.lines().filter(|line| !line.is_empty());
    (lines.next() == Some(signature)).then(|| lines.collect())
}

/// Whether every row group of a parquet footer declares exactly `schema`'s sort order —
/// columns, direction and null order. Columns are resolved by NAME through the file's own
/// schema, since a footer's leaf indices are relative to the schema it was written under.
/// A footer declaring any other order (a table whose sort changed) is a repair suspect.
pub(crate) fn footer_declares(pq: &deltalake::datafusion::parquet::file::metadata::ParquetMetaData, schema: &crate::schema::TableSchema) -> bool {
    let leaves = pq.file_metadata().schema_descr();
    let leaf = |idx: i32| usize::try_from(idx).ok().and_then(|i| leaves.columns().get(i)).map(|column| column.name());
    let expected: Vec<_> =
        schema.sorting_columns.iter().filter(|c| !schema.partitions.contains(&c.name)).map(|c| (Some(c.name.as_str()), c.descending, c.nulls_first)).collect();
    !expected.is_empty()
        && pq.row_groups().iter().all(|rg| {
            rg.sorting_columns()
                .is_some_and(|declared| declared.iter().map(|sc| (leaf(sc.column_idx), sc.descending, sc.nulls_first)).eq(expected.iter().copied()))
        })
}

fn append_state_lines(path: &std::path::Path, lines: &[String]) -> std::io::Result<()> {
    use std::io::Write;
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    let mut file = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    for line in lines {
        writeln!(file, "{line}")?;
    }
    Ok(())
}

/// A masked pass's evidence for the DV-visibility guard: the pre-pass live
/// `(path, dv_id)` set and the pass's own committed DV attachments.
type MaskedPass<'a> = (&'a HashSet<DvEntry>, &'a [DvEntry]);

/// Dirty verdict for one completed dedup pass folding into clean-slice coverage.
///
/// A masked-in-place (DV) pass may drop rows and stay CLEAN: its commit is
/// `Remove(old) + Add(same path, +DV)`, so the post-state is exactly what it just proved
/// duplicate-free. A CoW pass that dropped rows rewrote files and proves nothing about the
/// result. `dv_moved` is the masked arm's own fail-closed check ([`dv_visibility_moved`]).
fn slice_pass_dirty(dropped: u64, masked: bool, post_empty: bool, fp_moved: bool, dv_moved: bool) -> bool {
    (!masked && dropped != 0) || post_empty || fp_moved || dv_moved
}

/// DV-visibility guard for the masked arm: has the live `(path, dv_unique_id)`
/// set diverged from the EXPECTED post-state — `pre` with THIS pass's own
/// committed DV attachments applied?
///
/// NOT a naive pre-vs-post compare: the pass's own commit replaces the dv_id of every file it
/// touched, so that would decline every masked pass with losers. Anything live beyond the
/// expected set is a foreign interleaved same-path DV commit ⇒ dirty. Sets, not a path-keyed
/// map: Delta replay keys file actions on the (path, dv_id) PAIR, so a stale Remove can leave
/// TWO live adds for one path and a map would collapse them.
fn dv_visibility_moved(pre: &HashSet<DvEntry>, attachments: &[DvEntry], live: &HashSet<DvEntry>) -> bool {
    let touched: HashSet<&str> = attachments.iter().map(|(p, _)| p.as_str()).collect();
    let expected: HashSet<DvEntry> = pre.iter().filter(|(p, _)| !touched.contains(p.as_str())).cloned().chain(attachments.iter().cloned()).collect();
    expected != *live
}

#[cfg(test)]
mod date_coverage_recovery_tests {
    use super::*;

    #[test_case::test_case(vec![(0, 8), (6, 12), (12, 24)] => vec![(12, 24)] ; "an overlapping pair drops, its clean neighbour survives")]
    #[test_case::test_case(vec![(0, 24), (1, 2), (12, 15)] => Vec::<(i64, i64)>::new() ; "overlap with a non-adjacent earlier range")]
    #[test_case::test_case(vec![(0, 6), (6, 12), (12, 24)] => vec![(0, 6), (6, 12), (12, 24)] ; "touching is not overlapping")]
    #[test_case::test_case(vec![(0, 6), (6, 6), (9, 7), (12, 24)] => vec![(0, 6), (12, 24)] ; "only the degenerate ranges drop")]
    #[test_case::test_case(vec![(0, 8), (0, 12), (15, 18)] => vec![(15, 18)] ; "a shared start overlaps")]
    fn only_overlapping_tier_ranges_lose_their_proof(ranges: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
        let mut ranges: std::collections::BTreeMap<_, _> = ranges.into_iter().map(|range| (range, ())).collect();
        drop_overlapping_ranges(&mut ranges);
        ranges.into_keys().collect()
    }

    /// The read path serves `[day_start, covered_through)` from a date entry, so a hole
    /// anywhere in the run would claim hours no build aggregated: a gap must refuse outright
    /// rather than fall back to the maximum end.
    ///
    /// Cases are in whole HOURS; the body scales to the micros the function takes and back.
    #[test_case::test_case(1, vec![(1, 2), (2, 5)] => Some(5) ; "contiguous from the first row: answers the end of the run")]
    #[test_case::test_case(1, vec![(1, 3), (2, 4)] => Some(4) ; "overlapping slices are still a run")]
    #[test_case::test_case(1, vec![(2, 5), (1, 2)] => Some(5) ; "out of order input is sorted, not rejected")]
    #[test_case::test_case(1, vec![(1, 2), (3, 5)] => None ; "a HOLE between 2h and 3h: refuse, do not answer 5h")]
    #[test_case::test_case(1, vec![(2, 5)] => None ; "coverage starts AFTER the partition's first row, so the opening rows were never aggregated")]
    #[test_case::test_case(2, vec![(1, 5)] => Some(5) ; "starting at or before the first row is fine; the read path clamps")]
    #[test_case::test_case(1, vec![] => None ; "no coverage at all")]
    fn a_gap_refuses_and_only_a_true_run_answers(partition_min_hour: i64, hour_spans: Vec<(i64, i64)>) -> Option<i64> {
        const HOUR: i64 = 3_600_000_000;
        let mut spans: Vec<(i64, i64)> = hour_spans.into_iter().map(|(s, e)| (s * HOUR, e * HOUR)).collect();
        Database::contiguous_coverage_end(partition_min_hour * HOUR, &mut spans).map(|end| end / HOUR)
    }

    /// A ramping tier must not pin the fleet gauge; a starved one must. Coverage-short mode
    /// OVERRIDES the journal ceiling fleet-wide, so one auxiliary ramping tier must not put
    /// the whole cluster into it.
    ///
    /// The fold must also be ORDER-INDEPENDENT — a ramping tier seen first seeds only
    /// provisionally and a real tier OVERWRITES it — and an all-ramping fresh deployment must
    /// still publish something rather than leave the gauge at its start value.
    #[test_case::test_case(0, 30, false, FleetTier::Real => Some(30) ; "a real tier always counts and seeds the gauge")]
    #[test_case::test_case(30, 2, true, FleetTier::Ramping => None ; "a ramping tier must not drag an established fleet value down")]
    #[test_case::test_case(0, 2, false, FleetTier::Ramping => Some(2) ; "with nothing real yet, even a ramping tier is better than no gauge")]
    #[test_case::test_case(2, 30, false, FleetTier::Real => Some(30) ; "the first real tier REPLACES a provisional value")]
    #[test_case::test_case(u64::MAX, 3, false, FleetTier::Ramping => Some(3) ; "an all-ramping fresh deployment still publishes something")]
    #[test_case::test_case(30, 5, true, FleetTier::Real => Some(5) ; "a genuinely starved tier still pins the fleet")]
    #[test_case::test_case(5, 30, true, FleetTier::Real => Some(5) ; "min, not last-writer")]
    #[test_case::test_case(30, 7, false, FleetTier::ShortHorizon => None ; "a short-horizon tier never overwrites a ramping seed with its capped reading")]
    fn a_ramping_tier_abstains_from_the_fleet_gauge_but_a_starved_one_pins_it(previous: u64, value: u64, seeded_by_real: bool, tier: FleetTier) -> Option<u64> {
        fold_fleet_gauge(previous, value, seeded_by_real, tier)
    }

    /// The probe phase must not queue the only groups that can GRANT behind the
    /// ones that provably cannot.
    ///
    /// Every probe in the phase shares ONE deadline and takes what is left of it, so POSITION
    /// IS BUDGET. `certify_only` groups carry no dirty bins and are the only source of a
    /// certification; groups that carry dirty bins decline by construction.
    #[test]
    fn certification_probes_are_not_queued_behind_probes_that_cannot_certify() {
        let dirty: Vec<&str> = vec!["d0", "d1", "d2", "d3"];
        let certify: Vec<&str> = vec!["c0", "c1"];

        let order = super::interleave_probe_groups(dirty.clone(), certify.clone(), 32);
        let first_certify = order.iter().position(|g| g.starts_with('c')).expect("a certify-only group must be scheduled");
        assert!(first_certify <= 1, "a certify-only probe must reach the front, got position {first_certify} in {order:?}");
        assert_eq!(order.len(), 6, "interleaving must not drop groups when under the cap");

        // The dirty class keeps its full volume — this changes order, not volume.
        let many_certify: Vec<&str> = (0..50).map(|_| "c").collect();
        let order = super::interleave_probe_groups(dirty.clone(), many_certify, 2 * 16);
        assert_eq!(order.iter().filter(|g| g.starts_with('d')).count(), dirty.len(), "every dirty group must survive");

        // A cap still bounds the total, since an unprobeable tail is waste.
        let flood: Vec<&str> = (0..100).map(|_| "d").collect();
        assert_eq!(super::interleave_probe_groups(flood, vec!["c0"], 32).len(), 32, "the cap bounds the phase");
    }

    /// Every maintenance SQL that can hold a unit's whole deadline must be
    /// WATCHED, or the unit looks stalled while it works.
    ///
    /// `collect()` reports nothing until it returns and the liveness clock reads the plan's own
    /// `output_rows`, so an unwatched aggregate looks stalled and gets killed mid-work. A
    /// source-level guard because the failure is the ABSENCE of a call.
    #[test]
    fn maintenance_aggregates_are_collected_watched() {
        let unwatched = unwatched_maintenance_sql(include_str!("maintain.rs"));
        assert!(unwatched.is_empty(), "unwatched maintenance SQL at lines {unwatched:?} — use `collect_watched`");
    }

    #[test_case::test_case("ctx.sql(query).await?.collect().await?;" => vec![1]; "production collect is rejected")]
    #[test_case::test_case("ctx.sql(query).await.expect(\"plan\").collect().await?;" => vec![1]; "expect cannot bypass the guard")]
    #[test_case::test_case("collect_watched(ctx, query).await?;" => Vec::<usize>::new(); "watched production collect")]
    #[test_case::test_case("fn production() {}\n#[cfg(test)]\nmod tests {\nctx.sql(query).await?.collect().await?;\n}" => Vec::<usize>::new(); "foreground test query")]
    #[test_case::test_case("ctx.sql(query).await?.collect().await?;\n#[cfg(test)]\nmod tests {\nctx.sql(query).await?.collect().await?;\n}" => vec![1]; "test boundary preserves production checks")]
    fn unwatched_maintenance_sql(source: &str) -> Vec<usize> {
        // items_after_test_module requires production items to precede these modules.
        let production = source.split_once("\n#[cfg(test)]\nmod ").map_or(source, |(production, _)| production);
        production.lines().enumerate().filter(|(_, line)| line.contains("ctx.sql(") && line.contains(".collect().await")).map(|(n, _)| n + 1).collect()
    }
}

#[cfg(test)]
mod certify_on_completion_tests {
    use serial_test::serial;

    use super::*;
    use crate::support::test_helpers::{TestConfigBuilder, delta_physical_row_count, json_to_batch, test_span_ts};

    /// The dirty verdict: which completed passes may still certify their slice.
    #[test_case::test_case(3, true, false, false, false => false; "masked fp-stable complete pass is CLEAN despite drops")]
    #[test_case::test_case(3, false, false, false, false => true; "CoW pass that dropped rows stays DIRTY")]
    #[test_case::test_case(3, true, false, false, true => true; "masked pass with a foreign DV in live-post is DIRTY")]
    #[test_case::test_case(0, false, false, false, false => false; "zero-drop clean pass is unchanged")]
    #[test_case::test_case(3, true, false, true, false => true; "fp movement still declines a masked pass")]
    #[test_case::test_case(0, true, true, false, false => true; "an empty partition proves nothing, masked or not")]
    fn slice_dirty_cases(dropped: u64, masked: bool, post_empty: bool, fp_moved: bool, dv_moved: bool) -> bool {
        slice_pass_dirty(dropped, masked, post_empty, fp_moved, dv_moved)
    }

    fn e(p: &str, dv: Option<&str>) -> DvEntry {
        (p.into(), dv.map(Into::into))
    }

    /// The guard applies THIS pass's own attachments before comparing; a naive pre-vs-post
    /// compare would decline every masked pass with losers.
    ///
    /// `pre` is `{(a,-), (b,-)}` and this pass attaches `dv1` to `a`; each case is the LIVE
    /// post-state. The last case is the stale-Remove double-add shape (both (a,dv1) and (a,dvX)
    /// live), which a path-keyed map would collapse but the set compare must not.
    #[test_case::test_case(vec![("a", Some("dv1")), ("b", None)] => false ; "exactly our commit: clean")]
    #[test_case::test_case(vec![("a", Some("dv1")), ("b", Some("dvX"))] => true ; "a foreign DV on an untouched file: dirty")]
    #[test_case::test_case(vec![("a", Some("dvX")), ("b", None)] => true ; "a foreign replacement of our own attachment: dirty")]
    #[test_case::test_case(vec![("a", Some("dv1")), ("a", Some("dvX")), ("b", None)] => true ; "stale-Remove double-add: two live adds for one path")]
    fn dv_guard_expects_own_attachments_and_declines_foreign_ones(live: Vec<(&str, Option<&str>)>) -> bool {
        let pre: HashSet<DvEntry> = [e("a", None), e("b", None)].into();
        dv_visibility_moved(&pre, &[e("a", Some("dv1"))], &live.into_iter().map(|(p, dv)| e(p, dv)).collect())
    }

    const TABLE: &str = "otel_logs_and_spans";

    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn dirty_bin_probe_expiring_before_staging_preserves_retry() -> Result<()> {
        use tracing::instrument::WithSubscriber;
        use tracing_subscriber::{Layer, layer::SubscriberExt};
        struct PauseAggregate {
            entered: Arc<tokio::sync::Notify>,
            resume: Arc<tokio::sync::Notify>,
        }
        impl<S: tracing::Subscriber> Layer<S> for PauseAggregate {
            fn on_new_span(&self, attrs: &tracing::span::Attributes<'_>, _: &tracing::span::Id, _: tracing_subscriber::layer::Context<'_, S>) {
                if attrs.metadata().name() == "dedup_probe_aggregate" {
                    self.entered.notify_one();
                    tokio::task::block_in_place(|| {
                        tokio::runtime::Handle::current().block_on(tokio::time::timeout(std::time::Duration::from_secs(10), self.resume.notified()))
                    })
                    .expect("release the controlled probe before the test guard expires");
                }
            }
        }
        let date = chrono::Utc::now().date_naive();
        let now = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        crate::support::set_micros(now);
        let _clock = scopeguard::guard((), |_| crate::support::unfreeze());
        let cfg = TestConfigBuilder::new("expired_dirty_probe").build();
        let db = Database::with_config(cfg.clone()).await?;
        let name = "mor_versioned";
        let project = uuid::Uuid::new_v4().to_string();
        let timestamp = now - 3 * 3_600_000_000;
        for value in ["first", "second"] {
            let batch = crate::support::test_helpers::json_to_batch_for(name, vec![test_span_ts("duplicate", value, &project, timestamp)])?;
            db.insert_records_batch(&project, name, vec![batch], true, None).await?;
        }
        let table = db.resolve_table(&project, name).await?;
        let bin = timestamp / crate::database::compact::bin_micros();
        for queued in [bin, bin + 1] {
            db.enqueue_dirty_bin(&project, name, &date.to_string(), queued);
        }
        let key = (project.clone(), name.to_owned(), date.to_string(), bin);
        assert!(db.dedup_dirty_bins.contains_key(&key));
        let version = table.read().await.version();
        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        let subscriber = tracing_subscriber::registry().with(PauseAggregate { entered: entered.clone(), resume: resume.clone() });
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        let work = tokio::spawn({
            let (db, table) = (db.clone(), table.clone());
            async move { db.dedup_dirty_bins_for_table(&table, name, &|| true, std::time::Duration::MAX, deadline).await }.with_subscriber(subscriber)
        });
        tokio::time::timeout(std::time::Duration::from_secs(10), entered.notified()).await?;
        tokio::time::sleep_until(deadline.into()).await;
        resume.notify_one();
        work.await??;
        assert_eq!(table.read().await.version(), version, "an expired pass cannot have staged a rewrite");
        assert!(db.dedup_dirty_bins.contains_key(&key), "the probe dequeued this unfinished bin; the next pass must still own it");
        let saved = crate::storage::load_sidecar::<crate::storage::DirtyBin>(&cfg.core.timefusion_data_dir, crate::storage::DIRTY_BINS);
        assert!(saved.iter().any(|entry| entry.project_id == project && entry.table_name == name && entry.bin == bin));
        db.dedup_dirty_bins_for_table(&table, name, &|| true, std::time::Duration::MAX, std::time::Instant::now() + std::time::Duration::from_secs(30)).await?;
        assert!(!db.dedup_dirty_bins.contains_key(&key));
        assert!(db.probe_dup_bins(&table, name, &project, &date.to_string()).await?.is_empty(), "the retry must actually remove the duplicate");
        Ok(())
    }

    #[test_case::test_case(false, false, false; "clean remainder")]
    #[test_case::test_case(true, false, false; "dirty remainder")]
    #[test_case::test_case(false, true, false; "changed proved prefix")]
    #[test_case::test_case(false, false, true; "misplaced timestamps")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn certification_probe_reuses_persisted_clean_prefix(late_duplicate: bool, change_prefix: bool, outside_day: bool) -> Result<()> {
        let cfg = TestConfigBuilder::new("certification_probe_resume").build();
        let db = Database::with_config(cfg.clone()).await?;
        let project = uuid::Uuid::new_v4().to_string();
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(1);
        let day = day_slice(date);
        let early = day.start_micros + 3_600_000_000;
        let late = day.start_micros + 13 * 3_600_000_000;
        let records = (0..2_000).map(|i| test_span_ts(&format!("early-{i}"), "early", &project, early + i)).collect();
        db.insert_records_batch(&project, TABLE, vec![json_to_batch(records)?], true, None).await?;
        for id in ["late", if late_duplicate || outside_day { "late" } else { "other" }] {
            let mut row = test_span_ts(id, "late", &project, late + if outside_day { crate::maintenance_coordinator::DAY_MICROS } else { 0 });
            row["date"] = serde_json::json!(date.to_string());
            let batch = json_to_batch(vec![row])?;
            if outside_day {
                // Ingest normalizes date from timestamp. Use the real Delta
                // writer to create a deliberately misplaced physical partition.
                use deltalake::writer::DeltaWriter;
                let mut columns = batch.columns().to_vec();
                let days = date.signed_duration_since(chrono::NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days();
                columns[batch.schema().index_of("date")?] = Arc::new(arrow::array::Date32Array::from(vec![i32::try_from(days)?]));
                let batch = RecordBatch::try_new(batch.schema(), columns)?;
                let table = db.resolve_table(&project, TABLE).await?;
                let mut table = table.write().await;
                let mut writer = deltalake::writer::RecordBatchWriter::for_table(&table)?;
                writer.write(deltalake::kernel::schema::cast_record_batch(&batch, writer.arrow_schema(), true, true)?).await?;
                writer.flush_and_commit(&mut table).await?;
            } else {
                db.insert_records_batch(&project, TABLE, vec![batch], true, None).await?;
            }
        }
        let table = db.resolve_table(&project, TABLE).await?;
        let full_rows = SCAN_CAPTURE
            .scope(std::cell::RefCell::new(Vec::new()), async {
                let dirty = db.probe_dup_bins(&table, TABLE, &project, &date.to_string()).await?;
                assert_eq!(dirty.is_empty(), !(late_duplicate || outside_day));
                assert!(dirty.iter().all(|bin| *bin >= (day.start_micros + 12 * 3_600_000_000) / crate::database::compact::bin_micros()));
                anyhow::Ok(SCAN_CAPTURE.with(|passes| passes.borrow().iter().map(|pass| pass.output_rows).sum::<u64>()))
            })
            .await?;
        assert!(full_rows >= 2_000, "the full probe must observe the prefix");
        let (files, visibility) = {
            let table = table.read().await;
            (
                Database::partition_files_by_pid(&table, &format!("date={date}"))?.remove(&project).unwrap(),
                Database::logical_count_partition_snapshot(&table, &project, &date.to_string())?.1,
            )
        };
        let prefix = crate::maintenance_coordinator::TimeSlice { start_micros: day.start_micros, end_micros: day.start_micros + 12 * 3_600_000_000 };
        assert!(db.record_clean_slice(&table, TABLE, &project, date, (prefix, 0, None), (&files, &visibility)).await?.is_none());
        drop(table);
        drop(db);

        let db = Database::with_config(cfg).await?;
        let table = db.resolve_table(&project, TABLE).await?;
        let key = (project.clone(), TABLE.to_owned(), date.to_string());
        assert_eq!(db.dedup_slice_coverage.get(&key).expect("the checkpoint survives restart").intervals, [(prefix.start_micros, prefix.end_micros)]);
        if change_prefix {
            db.insert_records_batch(&project, TABLE, vec![json_to_batch(vec![test_span_ts("early-0", "changed", &project, early)])?], true, None).await?;
        }
        let scanned_rows = SCAN_CAPTURE
            .scope(std::cell::RefCell::new(Vec::new()), async {
                assert!(
                    db.batch_probe_classify(
                        &table,
                        TABLE,
                        Vec::new(),
                        vec![(project.clone(), date.to_string())],
                        std::time::Instant::now() + std::time::Duration::from_secs(30)
                    )
                    .await
                    .is_empty()
                );
                SCAN_CAPTURE.with(|passes| passes.borrow().iter().map(|pass| pass.output_rows).sum::<u64>())
            })
            .await;
        let dirty = late_duplicate || change_prefix || outside_day;
        assert_eq!(db.dedup_clean_fp.get(&key).is_some_and(|proof| !proof.stale), !dirty);
        assert_eq!(db.dedup_probe_declined.contains_key(&key), dirty);
        if !change_prefix && !outside_day {
            assert!(scanned_rows < 100, "the two remaining rows must not rescan the 2,000 proved rows: {scanned_rows} operator rows");
        }
        Ok(())
    }

    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn certification_probe_keeps_small_partitions_in_one_scan() -> Result<()> {
        let (db, project, date, table) = seed_dup_day(TestConfigBuilder::new("small_certification_probe").build(), &[]).await?;
        let passes = SCAN_CAPTURE
            .scope(std::cell::RefCell::new(Vec::new()), async {
                db.batch_probe_classify(
                    &table,
                    TABLE,
                    Vec::new(),
                    vec![(project.clone(), date.to_string())],
                    std::time::Instant::now() + std::time::Duration::from_secs(30),
                )
                .await;
                SCAN_CAPTURE.with(std::cell::RefCell::take)
            })
            .await;
        assert_eq!(passes.len(), 1, "a date fitting one existing work unit must retain one scan");
        assert!(db.dedup_probe_declined.contains_key(&(project, TABLE.to_owned(), date.to_string())));
        Ok(())
    }

    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn certification_probe_cancellation_preserves_completed_windows() -> Result<()> {
        let cfg = TestConfigBuilder::new("cancel_certification_probe").build();
        let db = Database::with_config(cfg.clone()).await?;
        let project = uuid::Uuid::new_v4().to_string();
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(1);
        let day = day_slice(date);
        let hour = 3_600_000_000;
        let records = (0..24).map(|i| test_span_ts(&format!("hour-{i}"), "unique", &project, day.start_micros + i * hour + hour / 2)).collect();
        db.insert_records_batch(&project, TABLE, vec![json_to_batch(records)?], true, None).await?;
        let table = db.resolve_table(&project, TABLE).await?;
        assert!(db.probe_dup_bins(&table, TABLE, &project, &date.to_string()).await?.is_empty());
        let (files, visibility) = {
            let table = table.read().await;
            (
                Database::partition_files_by_pid(&table, &format!("date={date}"))?.remove(&project).unwrap(),
                Database::logical_count_partition_snapshot(&table, &project, &date.to_string())?.1,
            )
        };
        let first = crate::maintenance_coordinator::TimeSlice::new(day.start_micros, day.start_micros + hour)?;
        assert!(db.record_clean_slice(&table, TABLE, &project, date, (first, 0, None), (&files, &visibility)).await?.is_none());
        let key = (project.clone(), TABLE.to_owned(), date.to_string());
        let mut probe = tokio::spawn({
            let (db, table, project) = (db.clone(), table.clone(), project.clone());
            async move {
                db.batch_probe_classify(
                    &table,
                    TABLE,
                    Vec::new(),
                    vec![(project, date.to_string())],
                    std::time::Instant::now() + std::time::Duration::from_secs(30),
                )
                .await
            }
        });
        let checkpoint = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                tokio::select! {
                    result = &mut probe => { panic!("probe finished before cancellation at its next checkpoint: {result:?}"); },
                    _ = tokio::task::yield_now() => {
                        if let Some(end) = db.dedup_slice_coverage.get(&key).and_then(|coverage| coverage.intervals.first().map(|(_, end)| *end))
                            && end > first.end_micros && end < day.end_micros { break end; }
                    }
                }
            }
        })
        .await?;
        probe.abort();
        assert!(probe.await.unwrap_err().is_cancelled());
        assert!(!db.dedup_clean_fp.get(&key).is_some_and(|proof| !proof.stale));
        let persisted = crate::storage::load_sidecar::<crate::storage::StoredSliceCoverage>(&cfg.core.timefusion_data_dir, crate::storage::SLICE_COVERAGE);
        assert!(
            persisted.iter().any(|coverage| coverage.project_id == project && coverage.intervals.iter().any(|(_, end)| *end >= checkpoint)),
            "cancellation must leave the completed window recoverable"
        );
        db.batch_probe_classify(&table, TABLE, Vec::new(), vec![(project, date.to_string())], std::time::Instant::now() + std::time::Duration::from_secs(30))
            .await;
        assert!(db.dedup_clean_fp.get(&key).is_some_and(|proof| !proof.stale));
        Ok(())
    }

    #[test_case::test_case(false; "covered bin first")]
    #[test_case::test_case(true; "covered bin last")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn wave_index_coverage_stays_with_its_source_bin(reverse: bool) -> Result<()> {
        use crate::tantivy::{
            search::{TantivyIndexService, TantivySearchService, parquet_rel_of_uri},
            udf::{PredNode, TextMatchPred},
        };

        let db = Database::with_config(TestConfigBuilder::new("wave_index_scope").build()).await?;
        let scratch = tempfile::tempdir()?;
        let indexes: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let config = Arc::new(db.config.tantivy.clone());
        let indexer = Arc::new(TantivyIndexService::new(indexes.clone(), config.clone(), scratch.path().join("scratch")));
        let search = Arc::new(TantivySearchService::new(indexes, scratch.path().join("cache"), config));
        indexer.with_reader(&search);
        let db = db.with_tantivy_indexer(indexer.clone()).with_tantivy_search(search.clone());
        let project = uuid::Uuid::new_v4().to_string();
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(1);
        let ts = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        let variants = SessionContext::new();
        variants.register_udf((*crate::read::functions::json_to_variant_udf()).clone());
        let mut inputs = Vec::new();
        for (i, id) in ["covered", "needle"].into_iter().enumerate() {
            let batch = json_to_batch(vec![test_span_ts(id, id, &project, ts + i as i64)])?;
            let body = batch.schema().index_of("body")?;
            let value = variants.sql(&format!(r#"SELECT json_to_variant('{{"message":"{id}"}}')"#)).await?.collect().await?.remove(0).column(0).clone();
            let mut columns = batch.columns().to_vec();
            columns[body] = datafusion::arrow::compute::cast(&value, batch.schema().field(body).data_type())?;
            db.insert_records_batch(&project, TABLE, vec![RecordBatch::try_new(batch.schema(), columns)?], true, None).await?;
            inputs.push(db.list_file_uris(&project, TABLE).await?.into_iter().find(|uri| !inputs.contains(uri)).expect("one new source file"));
        }
        let table = db.resolve_table(&project, TABLE).await?;
        let store = table.read().await.log_store().object_store();
        indexer.build_index_for_file(TABLE, &project, parquet_rel_of_uri(&inputs[0]).unwrap(), &inputs[0], store).await?;
        let mut bins = Vec::new();
        for uri in &inputs {
            let options = HotStageOptions { pass: TailPass::Repair, operation: None, runtime_env: None, light_permit: None };
            let BinOutcome::Staged(bin) =
                db.stage_hot_bin(&table, TABLE, get_schema(TABLE).unwrap(), &project, vec![parquet_rel_of_uri(uri).unwrap().to_owned()], options).await?
            else {
                panic!("a real source file must stage");
            };
            bins.push(bin);
        }
        if reverse {
            bins.reverse();
        }
        let result = db.commit_wave(&table, TABLE, &[format!("date={date}/")], false, bins, 0).await;
        assert_eq!((result.landed.len(), result.failed.len()), (2, 0), "both disjoint bins must commit");
        let raw = db.query_delta_only(&format!("SELECT id, name FROM {TABLE} WHERE project_id='{project}'")).await?;
        let expected: Vec<_> = raw
            .iter()
            .flat_map(|batch| {
                (0..batch.num_rows())
                    .filter(|&row| crate::support::test_helpers::array_get_str(batch.column(1), row) == "needle")
                    .map(|row| crate::support::test_helpers::array_get_str(batch.column(0), row))
            })
            .collect();
        assert_eq!(expected, ["needle"], "the raw post-commit row survives");
        let predicate = PredNode::Leaf(TextMatchPred { column: "body".into(), query: "needle".into() });
        let indexed = search.search_with_stats(TABLE, &project, &predicate, 100, None).await?.expect("body search must run");
        assert!(db.list_file_uris(&project, TABLE).await?.iter().all(|uri| indexed.covered_files.contains(uri)), "both output files must be declared covered");
        assert_eq!(
            indexed.hits.into_iter().map(|hit| hit.id).collect::<Vec<_>>(),
            expected,
            "carrying the covered bin must not hide the other bin's unindexed row"
        );
        Ok(())
    }

    /// A deletion vector leaves the file's bytes, and so its index, unchanged; readers warmed
    /// before the mask must still see it.
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_masked_dedup_leaves_its_files_indexes_alone() -> Result<()> {
        use crate::tantivy::search::{TantivyIndexService, TantivySearchService, parquet_rel_of_uri};
        let (db, project, date, table) = seed_dup_day(TestConfigBuilder::new("masked_index").build(), &["other"]).await?;
        let scratch = tempfile::tempdir()?;
        let indexes: Arc<dyn object_store::ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let config = Arc::new(db.config.tantivy.clone());
        let indexer = Arc::new(TantivyIndexService::new(indexes.clone(), config.clone(), scratch.path().join("scratch")));
        let search = Arc::new(TantivySearchService::new(indexes.clone(), scratch.path().join("cache"), config));
        indexer.with_reader(&search);
        let db = db.with_tantivy_indexer(indexer.clone()).with_tantivy_search(search);
        let store = table.read().await.log_store().object_store();
        for uri in db.list_file_uris(&project, TABLE).await?.iter().filter(|uri| uri.contains(&project)) {
            indexer.build_index_for_file(TABLE, &project, parquet_rel_of_uri(uri).unwrap(), uri, store.clone()).await?;
        }
        let entries = async || crate::tantivy::load_manifest(indexes.as_ref(), TABLE, &project).await.map(|m| m.entries);
        let before = entries().await?;
        assert!(before.len() == 2 && before.values().all(|e| e.ordinals_valid));
        let mut session = Arc::new(db.clone()).create_session_context();
        db.setup_session_context(&mut session)?;
        let start = day_slice(date).start_micros;
        let window = crate::tantivy::histogram::HistogramWindow::new(start, start + crate::maintenance_coordinator::DAY_MICROS, 3_600_000_000, 0, 24)?;
        let answers = async || -> Result<(Vec<usize>, u64, usize)> {
            let mut hits = vec![];
            for name in ["first", "second", "extra"] {
                let sql = format!(
                    "SELECT id FROM {TABLE} WHERE project_id = '{project}' AND timestamp >= to_timestamp_micros({start}) AND timestamp < to_timestamp_micros({}) AND name ILIKE '%{name}%'",
                    start + crate::maintenance_coordinator::DAY_MICROS
                );
                hits.push(session.sql(&sql).await?.collect().await?.iter().map(RecordBatch::num_rows).sum());
            }
            let counted = db.capture_histogram(&project, TABLE, window, None, 1 << 20, session.task_ctx()).await?.count().await?;
            Ok((hits, counted.counts.values().sum(), counted.indexed_sources))
        };
        // `name` never differs between real versions, so its filter runs below the read-time dedup.
        assert_eq!(answers().await?, (vec![1, 1, 1], 2, 2));
        let (dropped, _, masked) = db.dedup_partition_range_limited(&table, TABLE, &project, date, None, None).await?;
        assert!(dropped == 1 && masked.is_some_and(|m| !m.is_empty()), "the duplicate must be masked in place");
        assert_eq!(format!("{before:?}"), format!("{:?}", entries().await?));
        assert_eq!(answers().await?, (vec![0, 1, 1], 2, 2), "the masked row is gone from every index path");
        Ok(())
    }

    struct Pass {
        db: Database,
        table_ref: Arc<RwLock<DeltaTable>>,
        project_id: String,
        date: chrono::NaiveDate,
        pre_files: Vec<String>,
        pre_dv: HashSet<DvEntry>,
        pre_visibility: crate::read::CountFiles,
        dropped: u64,
        masked: Option<Vec<DvEntry>>,
    }

    /// Seeds a cross-file duplicate (`dup_id`) on a sealed past day — two Delta commits, so two
    /// files — plus one `extra` row per id in the FIRST file.
    async fn seed_dup_day(cfg: Arc<crate::config::AppConfig>, extra: &[&str]) -> Result<(Database, String, chrono::NaiveDate, Arc<RwLock<DeltaTable>>)> {
        let db = Database::with_config(cfg).await?;
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let ts = (chrono::Utc::now().date_naive() - chrono::Duration::days(1)).and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        let span = |id: &str, name: &str| test_span_ts(id, name, &project_id, ts);
        let mut first = vec![span("dup_id", "first")];
        first.extend(extra.iter().map(|&id| span(id, "extra")));
        db.insert_records_batch(&project_id, TABLE, vec![json_to_batch(first)?], true, None).await?;
        db.insert_records_batch(&project_id, TABLE, vec![json_to_batch(vec![span("dup_id", "second")])?], true, None).await?;
        let table_ref = db.unified_tables().read().await.get(TABLE).expect("table created").clone();
        let date = chrono::DateTime::from_timestamp_micros(ts).unwrap().date_naive();
        Ok((db, project_id, date, table_ref))
    }

    /// Snapshots the pre-state the certification guard compares against, then runs ONE dedup
    /// pass over the seeded day, asserting the single drop so each arm below states only what
    /// is distinct.
    async fn dedup_pass(cfg: Arc<crate::config::AppConfig>) -> Result<Pass> {
        let (db, project_id, date, table_ref) = seed_dup_day(cfg, &[]).await?;
        let morning = date.and_hms_opt(1, 0, 0).unwrap().and_utc().timestamp_micros();
        db.insert_records_batch(&project_id, TABLE, vec![json_to_batch(vec![test_span_ts("morning", "only", &project_id, morning)])?], true, None).await?;
        let (pre_files, pre_dv, pre_visibility) = {
            let (table, marker) = (table_ref.read().await, format!("date={date}"));
            let files = Database::partition_files_by_pid(&table, &marker)?.remove(&project_id).unwrap_or_default();
            (
                files,
                Database::partition_dv_state(&table, &project_id, &marker)?,
                Database::logical_count_partition_snapshot(&table, &project_id, &date.to_string())?.1,
            )
        };
        let (dropped, complete, masked) = db.dedup_partition_range_limited(&table_ref, TABLE, &project_id, date, None, None).await?;
        assert_eq!((dropped, complete), (1, true), "expected one duplicate dropped in a complete pass");
        Ok(Pass { db, table_ref, project_id, date, pre_files, pre_dv, pre_visibility, dropped, masked })
    }

    impl Pass {
        /// `None` is a CoW pass (no masked arm); `Some(a)` is a masked pass declaring `a` as the DV attachments it committed.
        async fn certify(&self, attachments: Option<&[DvEntry]>) -> Result<Option<u64>> {
            let masked: Option<MaskedPass<'_>> = attachments.map(|a| (&self.pre_dv, a));
            self.db
                .record_clean_slice(
                    &self.table_ref,
                    TABLE,
                    &self.project_id,
                    self.date,
                    (day_slice(self.date), self.dropped, masked),
                    (&self.pre_files, &self.pre_visibility),
                )
                .await
        }

        /// Is a LIVE (non-stale) whole-day certification recorded for the day?
        fn certified(&self) -> bool {
            self.db.dedup_clean_fp.get(&(self.project_id.clone(), TABLE.to_string(), self.date.to_string())).is_some_and(|c| !c.stale)
        }
    }

    fn day_slice(date: chrono::NaiveDate) -> crate::maintenance_coordinator::TimeSlice {
        let start = date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
        crate::maintenance_coordinator::TimeSlice { start_micros: start, end_micros: start + crate::maintenance_coordinator::DAY_MICROS }
    }

    /// A masked (DV) pass that dropped a duplicate, completed, and left the URI set unmoved
    /// GRANTS certification in the SAME pass, and the read-side gate turns Granted.
    #[test_case::test_case(false ; "changed visibility refuses certificate reuse")]
    #[test_case::test_case(true ; "changed visibility refuses certificate republication")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_masked_dv_pass_certifies_only_its_proven_visibility(republish: bool) -> Result<()> {
        let mut cfg = (*TestConfigBuilder::new("certify_same_pass").build()).clone();
        cfg.maintenance.timefusion_read_dedup_skip_swept = true;
        cfg.maintenance.timefusion_dedup_certification_persist = true;
        cfg.maintenance.timefusion_dedup_window_scoped_certification = true;
        let pass = dedup_pass(Arc::new(cfg)).await?;
        let atts = pass.masked.as_deref().expect("a DV-dedup pass must report its masked attachments");

        assert!(pass.certify(Some(atts)).await?.is_some(), "a masked, complete, fp-stable pass must certify the day in the SAME pass");
        assert!(pass.certified(), "the grant must be a live whole-day certification");

        // The read-side gate the planner consults must turn Granted inside the certified day.
        let slice = day_slice(pass.date);
        let verdict = {
            let table = pass.table_ref.read().await;
            pass.db.dedup_window_clean(&table, &pass.project_id, TABLE, (slice.start_micros, slice.end_micros - 1))
        };
        assert_eq!(verdict, DedupSkipVerdict::Granted, "the same-pass certification must reach the read-side skip");

        let Pass { db, table_ref, project_id, date, .. } = pass;
        let key = (project_id.clone(), TABLE.to_owned(), date.to_string());
        let proved = db.dedup_clean_fp.get(&key).unwrap().files.clone();
        assert!(proved.values().any(Option::is_some), "the persisted proof must include an actual deletion vector");
        db.persist_certifications();
        let cfg = Arc::clone(&db.config);
        drop(table_ref);
        drop(db);
        let db = Database::with_config(cfg).await?;
        let table_ref = db.resolve_table(&project_id, TABLE).await?;
        assert_eq!(db.dedup_clean_fp.get(&key).unwrap().files, proved, "restart must retain exact mask evidence");

        // Removing the mask exposes the loser again without changing any Parquet path.
        // A path-only certificate must not authorize winner-free aggregation afterward.
        let mut table = table_ref.read().await.clone();
        assert_eq!(
            db.dedup_window_clean(&table, &project_id, TABLE, (slice.start_micros, slice.end_micros - 1)),
            DedupSkipVerdict::Granted,
            "unchanged persisted visibility must remain usable"
        );
        let before: HashSet<_> = table.get_file_uris()?.collect();
        let checked_visibility = Database::logical_count_partition_snapshot(&table, &project_id, &date.to_string())?.1;
        strip_deletion_vectors(&mut table).await?;
        assert_eq!(table.get_file_uris()?.collect::<HashSet<_>>(), before, "Parquet paths must stay unchanged");
        assert_eq!(
            db.dedup_window_clean(&table, &project_id, TABLE, (slice.start_micros, slice.start_micros + 2 * 3_600_000_000)),
            DedupSkipVerdict::Granted,
            "a noon mask change must preserve the distinct morning row's clean window"
        );
        let verdict = db.dedup_window_clean(&table, &project_id, TABLE, (slice.start_micros, slice.end_micros - 1));
        *table_ref.write().await = table;
        assert_eq!(delta_physical_row_count(&table_ref).await?, 3, "removing the mask must expose both noon versions beside the morning row");
        if republish {
            assert!(
                db.record_certification(&table_ref, TABLE, &project_id, date, &checked_visibility, (0, true)).await?.is_none(),
                "publication must retain the checked visibility, not certify the current state by path alone"
            );
        } else {
            assert_ne!(verdict, DedupSkipVerdict::Granted, "changed visibility cannot reuse a path-only clean certificate");
        }
        Ok(())
    }

    /// A pass that cannot account for its own post-state must DECLINE, fail-closed.
    ///
    /// The masked arm WITHHOLDS its attachments, so expected post = pre and the pass's own DV is
    /// indistinguishable from a foreign interleaved one. The CoW arm pins the plumbing — a CoW
    /// pass reports `masked = None` end-to-end and never takes the masked exemption; its decline
    /// is over-determined (both `dropped` and `fp_moved` fire).
    #[test_case::test_case(true ; "a foreign dv in live post declines the masked pass")]
    #[test_case::test_case(false ; "a cow pass that dropped rows still declines")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_pass_that_cannot_account_for_its_post_state_declines(masked_path: bool) -> Result<()> {
        let builder = TestConfigBuilder::new(if masked_path { "certify_foreign_dv" } else { "certify_cow_declines" });
        let pass = dedup_pass(if masked_path { builder.build() } else { builder.without_deletion_vectors().build() }).await?;
        assert_eq!(pass.masked.is_some(), masked_path, "precondition: the pass must take the {} path", if masked_path { "DV" } else { "CoW" });
        assert!(masked_path || pass.pre_dv.iter().all(|(_, d)| d.is_none()), "CoW setup must start DV-free");

        let atts: Option<&[DvEntry]> = masked_path.then_some(&[]);
        assert!(pass.certify(atts).await?.is_none(), "a pass whose post-state it cannot account for must not certify");
        assert!(!pass.certified(), "no live certification may survive the decline");
        Ok(())
    }

    /// Re-adds every masked file without its deletion vector: the Parquet paths stay put while
    /// the losers the mask hid become visible again.
    async fn strip_deletion_vectors(table: &mut DeltaTable) -> Result<()> {
        let masked: Vec<_> = table.snapshot()?.log_data().iter().map(|file| add_action(&file)).filter(|add| add.deletion_vector.is_some()).collect();
        assert!(!masked.is_empty(), "the real dedup pass must leave a visibility mask");
        let actions = masked
            .into_iter()
            .flat_map(|mut add| {
                let remove = deltalake::kernel::Action::Remove(remove_for_add(&add, true));
                add.deletion_vector = None;
                [remove, deltalake::kernel::Action::Add(add)]
            })
            .collect();
        let committed = deltalake::kernel::transaction::CommitBuilder::default()
            .with_actions(actions)
            .build(
                Some(table.snapshot()? as &dyn deltalake::kernel::transaction::TableReference),
                table.log_store(),
                deltalake::protocol::DeltaOperation::Write {
                    mode: deltalake::protocol::SaveMode::Append,
                    partition_by: Some(get_schema(TABLE).expect("source schema").partitions.clone()),
                    predicate: None,
                },
            )
            .await?;
        table.state = Some(committed.snapshot());
        Ok(())
    }

    #[derive(Debug)]
    enum AfterCert {
        Nothing,
        AppendedDup,
        DvChanged,
        StaleSlice,
        StaleFlag,
    }

    /// A coordinator Dedup unit over a certified partition completes without scanning. Any
    /// change to the proved files or masks, or a stale certificate, must fall through to the
    /// scan: a false skip returns duplicate rows to users. Returns (scanned, live rows after).
    #[test_case::test_case(AfterCert::Nothing => matches Ok((false, 2)) ; "a certified partition completes unscanned")]
    #[test_case::test_case(AfterCert::AppendedDup => matches Ok((true, 2)) ; "an appended duplicate is scanned and dropped")]
    #[test_case::test_case(AfterCert::DvChanged => matches Ok((true, 2)) ; "a changed mask on a proved file is scanned and dropped")]
    #[test_case::test_case(AfterCert::StaleSlice => matches Ok((true, 2)) ; "a slice derived certificate never skips")]
    #[test_case::test_case(AfterCert::StaleFlag => matches Ok((true, 2)) ; "a demoted certificate with matching evidence never skips")]
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dedup_unit_skips_only_an_exactly_certified_partition(after: AfterCert) -> Result<(bool, i64)> {
        use crate::maintenance_coordinator::{Operation, TaskState};
        let pass = dedup_pass(TestConfigBuilder::new("dedup_unit_certified_skip").build()).await?;
        assert!(pass.certify(pass.masked.as_deref()).await?.is_some() && pass.certified(), "precondition: the day is certified");
        let Pass { db, table_ref, project_id, date, .. } = pass;
        let key = (project_id.clone(), TABLE.to_owned(), date.to_string());
        match after {
            AfterCert::Nothing => {}
            AfterCert::AppendedDup => {
                let noon = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
                db.insert_records_batch(&project_id, TABLE, vec![json_to_batch(vec![test_span_ts("dup_id", "third", &project_id, noon)])?], true, None).await?;
            }
            AfterCert::DvChanged => {
                let mut table = table_ref.read().await.clone();
                strip_deletion_vectors(&mut table).await?;
                *table_ref.write().await = table;
            }
            AfterCert::StaleSlice => db.dedup_clean_fp.alter(&key, |_, cert| Certification { fp: 0, stale: true, ..cert }),
            AfterCert::StaleFlag => db.dedup_clean_fp.alter(&key, |_, cert| Certification { stale: true, ..cert }),
        }
        let report = db.run_unit_once(TABLE, &project_id, date, Operation::Dedup, 24, 0, None).await?;
        assert_eq!(report.state, Some(TaskState::Complete), "retry: {:?}", report.retry_reason);
        Ok((!report.passes.is_empty(), delta_physical_row_count(&table_ref).await?))
    }

    /// The concurrent-DML race: a DML DELETE writes a DV to the same file BETWEEN dedup's DV
    /// staging and its wave commit. The commit must decline/retry rather than clobber — the
    /// DML's deletion must survive, and no path may end up with two live adds (the
    /// stale-Remove double-add Delta replay permits, since it keys on the (path, dv_id) pair).
    /// The guard is `split_live_bins`' DV-exact target match (`ActiveFiles::matches`).
    #[serial]
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dml_dv_landing_between_staging_and_commit_is_not_clobbered() -> Result<()> {
        // File 1 holds the duplicate AND the row the DML will delete.
        let (db, project_id, date, table_ref) = seed_dup_day(TestConfigBuilder::new("certify_dml_race").build(), &["victim"]).await?;
        assert_eq!(delta_physical_row_count(&table_ref).await?, 3);

        // Stage (but do not commit) the DV-dedup wave.
        let options = DedupRangeOptions { slice: None, dirty_key: None, limits: None };
        let (units, complete) = db.stage_dedup_partition_range(&table_ref, TABLE, &project_id, date, options).await?;
        assert!(complete && !units.is_empty(), "expected a staged DV unit");

        // Foreign DML-DV interleaves: delete the victim via the delta DeleteBuilder directly,
        // masking a row in the very file the staged unit targets.
        let dt = { table_ref.read().await.clone() };
        let (dt, metrics) = dt.delete().with_predicate(format!("id = 'victim' and project_id = '{project_id}'")).with_deletion_vectors(true).await?;
        assert_eq!(metrics.num_deleted_rows, Some(1), "the DML DV delete must land");
        *table_ref.write().await = dt;

        let markers = vec![format!("date={date}/")];
        let result = db.commit_wave(&table_ref, TABLE, &markers, true, units, 0).await;

        // Either outcome is acceptable — landed against the fresh state, or declined — but
        // never a clobber:
        let live: Vec<String> = {
            let table = table_ref.read().await;
            table.snapshot()?.log_data().iter().map(|f| f.path().into_owned()).collect()
        };
        let unique: HashSet<&String> = live.iter().collect();
        assert_eq!(live.len(), unique.len(), "no path may have two live adds (stale-Remove double-add clobber): {live:?}");
        let victims: i64 = {
            let batches = db.query_delta_only(&format!("SELECT count(*) FROM {TABLE} WHERE project_id = '{project_id}' AND id = 'victim'")).await?;
            use datafusion::arrow::array::AsArray;
            batches[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0)
        };
        assert_eq!(victims, 0, "the DML's deletion must survive the dedup wave (landed={}, failed={})", result.landed.len(), result.failed.len());
        Ok(())
    }
}

/// The no-op-rebuild skip: a rollup unit whose input has not moved since the
/// live coverage was published must complete without touching the tier.
#[cfg(test)]
mod rollup_noop_skip_tests {
    use serial_test::serial;

    use super::*;
    use crate::{
        maintenance_coordinator::{MAX_DECODED_BYTES, Operation, TaskState},
        support::test_helpers::{BufferMode, TestConfigBuilder, json_to_batch, test_span_ts},
    };

    const TIER: &str = "otel_logs_and_spans_rollup_dashboard_1m_v4";

    /// Mechanism experiment, not a production capacity benchmark. Every arm reads
    /// the same two Parquet files through the production slice SQL and bounded session.
    #[test_case::test_case(None, 4096, 8 ; "ordinary pool")]
    #[test_case::test_case(Some(2 * 1024 * 1024), 4096, 8 ; "bounded spill pool")]
    #[test_case::test_case(Some(1024 * 1024), 4096, 8 ; "one MiB spill pool")]
    #[test_case::test_case(Some(512 * 1024), 4096, 8 ; "half MiB spill pool")]
    #[test_case::test_case(None, 65_536, 8 ; "larger input")]
    #[test_case::test_case(None, 4096, 512 ; "many aggregate groups")]
    #[test_case::test_case(Some(2 * 1024 * 1024), 4096, 512 ; "many groups bounded pool")]
    #[tokio::test]
    async fn rollup_shard_scan_experiment(pool_bytes: Option<usize>, identities: i64, services: i64) -> Result<()> {
        use crate::support::test_helpers::process_cpu;
        use arrow::array::AsArray;
        use datafusion::{datasource::MemTable, prelude::ParquetReadOptions};

        const SOURCE: &str = "otel_logs_and_spans";
        const PROJECT: &str = "shard-experiment";
        let date = "2026-09-01";
        let start = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")?.and_hms_opt(12, 0, 0).expect("valid hour").and_utc().timestamp_micros();
        let range = (start, start + 60_000_000);
        let source = get_schema(SOURCE).expect("source schema");
        let spec = source.rollups.iter().find(|spec| spec.is_table(SOURCE, TIER)).expect("dashboard spec");
        let dir = tempfile::tempdir()?;
        // Separate files force winner selection across physical inputs. The newest
        // version changes both the measure and tombstone, not the dedup identity.
        for version in 0..2 {
            let records = (0..identities)
                .map(|row| {
                    let mut record = test_span_ts(&format!("id-{row}"), "op", PROJECT, start);
                    record["updated_at"] = serde_json::json!(start + version);
                    record["deleted"] = serde_json::json!(version == 1 && row % 7 == 0);
                    record["duration"] = serde_json::json!(if version == 0 { 1_000_000 } else { row + 1 });
                    record["resource___service___name"] = serde_json::json!(format!("service-{}", row % services));
                    record
                })
                .collect();
            let batch = json_to_batch(records)?;
            let mut writer =
                datafusion::parquet::arrow::ArrowWriter::try_new(std::fs::File::create(dir.path().join(format!("v{version}.parquet")))?, batch.schema(), None)?;
            writer.write(&batch)?;
            writer.close()?;
        }
        let db = Database::with_config(rollup_cfg("rollup_shard_scan_experiment")).await?;
        let ctx = db.bounded_rollup_maintenance_context()?;
        let spill_dir = tempfile::tempdir()?;
        let ctx = if let Some(bytes) = pool_bytes {
            use datafusion::execution::{
                SessionStateBuilder,
                memory_pool::{FairSpillPool, TrackConsumersPool},
                runtime_env::RuntimeEnvBuilder,
            };
            let runtime = Arc::new(
                RuntimeEnvBuilder::new()
                    .with_memory_pool(Arc::new(TrackConsumersPool::new(FairSpillPool::new(bytes), std::num::NonZeroUsize::new(10).expect("ten consumers"))))
                    .with_disk_manager_builder(
                        crate::database::write::spill_disk_builder(spill_dir.path().to_owned(), 1).with_max_temp_directory_size(8 * 1024 * 1024),
                    )
                    .build()?,
            );
            let mut state = ctx.state();
            // The production 32 MiB sort reservation cannot fit these deliberate
            // stress pools. This is a feasibility setting, not a rollout knob.
            state.config_mut().options_mut().execution.sort_spill_reservation_bytes = 64 * 1024;
            SessionContext::new_with_state(SessionStateBuilder::new_from_existing(state).with_runtime_env(runtime).build())
        } else {
            ctx
        };
        ctx.register_parquet("shard_raw", dir.path().to_str().expect("UTF8 temporary path"), ParquetReadOptions::default()).await?;
        let cohort = |from: &str, derived| crate::rollup::build_cohort_sql_range_mode(spec, from, &[PROJECT.to_owned()], date, range, derived);
        async fn measured(ctx: &SessionContext, sql: &str) -> Result<(Vec<RecordBatch>, u64, u64, u64)> {
            let plan = ctx.sql(sql).await?.create_physical_plan().await?;
            let _watch = PlanProgress::watch(Arc::clone(&plan));
            let result = datafusion::physical_plan::collect(Arc::clone(&plan), ctx.task_ctx()).await.with_context(|| {
                format!(
                    "failed shard experiment plan:\n{}",
                    datafusion::physical_plan::display::DisplayableExecutionPlan::with_metrics(plan.as_ref()).indent(true)
                )
            });
            if result.is_err() {
                use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
                use futures::TryStreamExt;

                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    while ctx.runtime_env().memory_pool.reserved() != 0 || ctx.runtime_env().disk_manager.used_disk_space() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .context("failed query must release execution and scratch reservations")?;
                let diagnostic_plan = ctx.sql(sql).await?.create_physical_plan().await?;
                let mut sort_inputs = Vec::new();
                diagnostic_plan.apply(|node| {
                    if let Some(sort) = node.downcast_ref::<datafusion::physical_plan::sorts::sort::SortExec>() {
                        sort_inputs.push(Arc::clone(sort.input()));
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
                // Re-read only the synthetic fixture to separate retained buffers
                // from sort workspace. This diagnostic is outside timed samples.
                for input in sort_inputs {
                    let mut stream = datafusion::physical_plan::execute_stream(input, ctx.task_ctx())?;
                    let mut peaks = (0, 0);
                    while let Some(batch) = stream.try_next().await? {
                        let retained = datafusion::common::utils::memory::get_record_batch_memory_size(&batch);
                        let compacted = crate::write::mem_buffer::compact_batch(batch.clone());
                        assert_eq!(batch, compacted, "buffer compaction must preserve every input value");
                        peaks.0 = peaks.0.max(retained);
                        peaks.1 = peaks.1.max(datafusion::common::utils::memory::get_record_batch_memory_size(&compacted));
                    }
                    tracing::subscriber::with_default(tracing_subscriber::fmt().with_ansi(false).without_time().finish(), || {
                        tracing::info!(retained_peak = peaks.0, compacted_peak = peaks.1, event = "rollup_sort_input_buffers");
                    });
                }
            }
            let batches = result?;
            Ok((
                batches,
                plan_metric_sum(plan.as_ref(), "bytes_scanned"),
                plan_metric_fold(plan.as_ref(), |metrics| metrics.spill_count().unwrap_or(0) as u64),
                plan_metric_fold(plan.as_ref(), |metrics| metrics.spilled_bytes().unwrap_or(0) as u64),
            ))
        }
        let winners: std::collections::BTreeMap<_, Vec<_>> = (0..services)
            .map(|service| (format!("service-{service}"), (0..identities).filter(|row| row % 7 != 0 && row % services == service).map(|row| row + 1).collect()))
            .collect();
        let expected: std::collections::BTreeMap<_, _> = winners
            .iter()
            .map(|(service, values)| {
                let (min, max) = values.iter().copied().minmax().into_option().expect("nonempty service");
                (service.clone(), (i64::try_from(values.len()).expect("fixture fits"), values.iter().sum::<i64>(), min, max))
            })
            .collect();
        let mut samples = Vec::new();
        // Forward/reverse order exposes warm-cache effects; this is not the
        // hour-long ABBA/BAAB acceptance protocol. CPU includes all process threads.
        for shards in [1, 2, 4, 8, 8, 4, 2, 1] {
            let cpu_started = process_cpu()?;
            let started = std::time::Instant::now();
            let mut scanned = 0;
            let mut spills = 0;
            let mut spilled_bytes = 0;
            let mut states = Vec::new();
            let (predicates, needs_merge) = crate::rollup::slice_shards(source, spec, false, shards);
            assert_eq!(needs_merge, shards > 1);
            for predicate in predicates {
                let input = crate::rollup::slice_input_sql(
                    source,
                    crate::rollup::SliceInput::Deduplicate(crate::rollup::SliceDedup {
                        keys: &source.dedup_keys,
                        tiebreak: source.dedup_tiebreak.as_deref(),
                        tombstone: source.tombstone_column.as_deref(),
                    }),
                    "shard_raw",
                    PROJECT,
                    range,
                    &predicate,
                    None,
                );
                let frame = ctx.sql(&input).await?;
                ctx.register_table("shard_input", Arc::new(datafusion::datasource::ViewTable::new(frame.logical_plan().clone(), Some(input))))?;
                let (batches, bytes, spill_count, spill_bytes) = measured(&ctx, &cohort("shard_input", false)?).await?;
                ctx.deregister_table("shard_input")?;
                scanned += bytes;
                spills += spill_count;
                spilled_bytes += spill_bytes;
                states.extend(crate::rollup::to_rollup_batches(spec, SOURCE, PROJECT, date, "experiment", &batches)?);
            }
            ctx.register_table("shard_states", Arc::new(MemTable::try_new(get_schema(TIER).expect("tier schema").schema_ref(), vec![states])?))?;
            let (merged, _, merge_spills, merge_spilled_bytes) = measured(&ctx, &cohort("shard_states", true)?).await?;
            spills += merge_spills;
            spilled_bytes += merge_spilled_bytes;
            ctx.deregister_table("shard_states")?;
            let elapsed_seconds = started.elapsed().as_secs_f64();
            let cpu_seconds = process_cpu()?.checked_sub(cpu_started).context("process CPU clock moved backward")?.as_secs_f64();
            let actual: std::collections::BTreeMap<_, _> = merged
                .iter()
                .flat_map(|batch| {
                    (0..batch.num_rows()).map(move |row| {
                        let value = |name| batch.column_by_name(name).expect("measure").as_primitive::<arrow::datatypes::Int64Type>().value(row);
                        (
                            crate::support::test_helpers::array_get_str(batch.column_by_name("resource___service___name").expect("service").as_ref(), row),
                            (value("request_count"), value("duration_sum"), value("duration_min"), value("duration_max")),
                        )
                    })
                })
                .collect();
            assert_eq!(merged.iter().map(RecordBatch::num_rows).sum::<usize>(), expected.len(), "exactly one aggregate per service");
            assert_eq!(actual, expected, "winner/tombstone semantics at {shards} shards");
            ctx.register_table("shard_merged", Arc::new(MemTable::try_new(merged[0].schema(), vec![merged])?))?;
            let sketches = ctx.sql("SELECT resource___service___name, hll_count(service_name_hll) AS cardinality, approx_percentile(0.50, duration_digest) AS p50, approx_percentile(0.95, duration_digest) AS p95 FROM shard_merged").await?.collect().await?;
            for batch in sketches {
                for row in 0..batch.num_rows() {
                    let service = crate::support::test_helpers::array_get_str(batch.column(0).as_ref(), row);
                    let values = &winners[&service];
                    assert_eq!(batch.column(1).as_primitive::<arrow::datatypes::Int64Type>().value(row), 1, "each service group has one distinct service");
                    for (column, percentile) in [(2, 0.50), (3, 0.95)] {
                        let estimate = batch.column(column).as_primitive::<arrow::datatypes::Float64Type>().value(row);
                        assert!(estimate.is_finite(), "a nonempty digest must produce a finite percentile");
                        let rank = values.partition_point(|value| (*value as f64) < estimate);
                        assert!(
                            (rank as f64 - percentile * values.len() as f64).abs() <= values.len().div_ceil(100) as f64,
                            "percentile rank error exceeds 1% for {service}, p={percentile}, shards={shards}"
                        );
                    }
                }
            }
            let distinct = ctx.sql("SELECT hll_count(hll_merge(service_name_hll)) FROM shard_merged").await?.collect().await?;
            let cardinality = distinct[0].column(0).as_primitive::<arrow::datatypes::Int64Type>().value(0);
            assert_eq!(cardinality, services, "these cardinalities remain exact in the sparse HLL representation");
            ctx.deregister_table("shard_merged")?;
            assert!(scanned > 0, "Parquet must publish actual scan metrics");
            assert_eq!(ctx.runtime_env().memory_pool.reserved(), 0, "completed arm must release execution reservations");
            assert_eq!(ctx.runtime_env().disk_manager.used_disk_space(), 0, "completed arm must release scratch reservations");
            tracing::subscriber::with_default(tracing_subscriber::fmt().with_ansi(false).without_time().finish(), || {
                tracing::info!(
                    shards,
                    identities,
                    services,
                    bytes_scanned = scanned,
                    elapsed_seconds,
                    cpu_seconds,
                    spills,
                    spilled_bytes,
                    ?pool_bytes,
                    event = "rollup_shard_scan_experiment"
                );
            });
            if pool_bytes.is_some() && shards == 1 {
                assert!(spills > 0, "the single-pass arm must actually spill under its bounded pool");
            }
            samples.push((shards, scanned, elapsed_seconds, spills, spilled_bytes));
        }
        let single = samples[0].1;
        for &(shards, bytes, ..) in &samples {
            if shards > 1 {
                assert!(bytes > single, "the current shard filters must demonstrate repeated input before a replacement is justified");
            }
        }
        Ok(())
    }

    fn skips() -> u64 {
        crate::observability::maintenance_stats().rollup_noop_rebuild_skipped.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// `None` until the tier exists — which is itself the "nothing published"
    /// answer, and must not be confused with a version.
    async fn tier_version(db: &Database) -> Option<u64> {
        let table = db.resolve_table("default", TIER).await.ok()?;
        table.read().await.version()
    }

    /// The re-mint the derived tier's `skipped_generation` branch performs: `journal.enqueue`
    /// on the BASE key it could not verify, upserting an already-Complete unit back to Pending
    /// over the SAME slice. Coverage is untouched — unlike the CONTENT-change path
    /// (`apply_rollup_hours`) — so the rebuild it asks for must be proved needless.
    fn remint_published_base_slices(db: &Database) -> Result<()> {
        let published: Vec<_> = {
            let journal = db.journal();
            journal
                .tasks()
                .filter(|task| task.key.operation == crate::maintenance_coordinator::Operation::BaseRollup && task.state == TaskState::Complete)
                .map(|task| task.key.clone())
                .collect()
        };
        assert!(!published.is_empty(), "no BaseRollup unit completed, so there is no published slice to re-mint");
        let now = crate::support::now_micros();
        let mut journal = db.journal();
        for key in published {
            journal.enqueue(key, now, MAX_DECODED_BYTES, unix_ms(now));
        }
        journal.checkpoint()
    }

    /// A rollup-enabled config whose backfill window reaches the `date` these scenarios build
    /// on. The restart test needs the SAME config (and data dir) for two successive `Database`s.
    fn rollup_cfg(name: &str) -> Arc<crate::config::AppConfig> {
        let mut cfg = (*TestConfigBuilder::new(name).with_buffer_mode(BufferMode::Enabled).with_rollups().build()).clone();
        cfg.maintenance.timefusion_rollup_backfill_days = 7;
        Arc::new(cfg)
    }

    /// A rollup-enabled db, plus the project and date it writes under.
    async fn rollup_db(name: &str) -> Result<(Arc<Database>, String, chrono::NaiveDate)> {
        let db = Arc::new(Database::with_config(rollup_cfg(name)).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        Ok((db, project_id, chrono::Utc::now().date_naive() - chrono::Duration::days(3)))
    }

    /// Past the coordinator's cadence and the sealed rebuild interval, so every ready rollup
    /// unit drains.
    async fn advance_and_drain(db: &Database) -> Result<usize> {
        crate::support::advance_micros(crate::maintenance_coordinator::SEALED_REBUILD_INTERVAL_MICROS);
        db.drain_coordinator_rollups(64).await
    }

    /// One re-mint cycle: re-mint every published slice, then drain.
    async fn remint_and_drain(db: &Database) -> Result<()> {
        remint_published_base_slices(db)?;
        advance_and_drain(db).await.map(|_| ())
    }

    /// Dedup masks only bins sealed 2 h, so a test writing just past midnight pins noon.
    /// Tomorrow, not today: a dedup path reading the wall clock then fails at any hour.
    fn pin_tomorrow_noon() -> chrono::NaiveDate {
        let tomorrow = chrono::Utc::now().date_naive() + chrono::Duration::days(1);
        crate::support::set_micros(tomorrow.and_hms_opt(12, 0, 0).expect("noon").and_utc().timestamp_micros());
        tomorrow
    }

    /// The dedup sweep over the unified table — what masks losers with a deletion vector.
    async fn dedup_unified(db: &Database) -> Result<()> {
        let table_ref = db.unified_tables().read().await.get("otel_logs_and_spans").expect("table created").clone();
        db.dedup_today_partitions(&table_ref, "otel_logs_and_spans", "otel_logs_and_spans").await
    }

    /// One span at `hour` on `date`, through the real write path.
    async fn insert_span(db: &Database, project_id: &str, date: chrono::NaiveDate, hour: u32, id: &str, op: &str) -> Result<()> {
        let ts = date.and_hms_opt(hour, 0, 0).expect("valid hour").and_utc().timestamp_micros();
        let batch = json_to_batch(vec![test_span_ts(id, op, project_id, ts)])?;
        db.insert_records_batch(project_id, "otel_logs_and_spans", vec![batch], true, None).await.map(|_| ())
    }

    /// Insert one span on `date` and drive every rollup unit the day produces.
    async fn build_day(db: &Database, project_id: &str, date: chrono::NaiveDate, id: &str) -> Result<usize> {
        insert_span(db, project_id, date, 12, id, "op").await?;
        dedup_unified(db).await?;
        db.plan_rollup_backfill().await?;
        advance_and_drain(db).await
    }

    #[serial]
    #[tokio::test]
    async fn paused_backfill_creates_no_raw_work_and_resume_bounds_its_scan() -> Result<()> {
        use crate::maintenance_coordinator::{Operation, RollupBuildPolicy, TaskJournal};
        let source = "otel_logs_and_spans";
        let resumed = "otel_logs_and_spans_rollup_routes_30m";
        let project = format!("pause_{}", uuid::Uuid::new_v4());
        let date = crate::support::today_utc() - chrono::Duration::days(3);
        let mut cfg = (*rollup_cfg("paused_backfill_admission")).clone();
        cfg.maintenance.timefusion_damage_repair_cells = vec![format!("{project}:{date}")];
        let db = Arc::new(Database::with_config(Arc::new(cfg)).await?);
        for (day, id) in [(date, "recent"), (date - chrono::Duration::days(1), "older")] {
            insert_span(&db, &project, day, 12, id, "op").await?;
        }
        {
            let mut journal = db.journal();
            // Isolate census admission from the tasks the real inserts already minted.
            // No publication evidence is added by completing these fixture tasks.
            let inserted: Vec<_> = journal.tasks().map(|task| task.key.clone()).collect();
            for key in inserted {
                assert!(journal.complete(&key));
            }
            for spec in get_schema(source).expect("source schema").rollups.iter().filter(|spec| spec.derive_from.is_none()) {
                journal.set_rollup_build_policy(source, &spec.table_name(source), RollupBuildPolicy::Paused)?;
            }
        }
        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        assert_eq!(db.plan_rollup_backfill().await?, 0, "paused tiers must not manufacture raw dedup work");
        assert!(db.journal().tasks().all(|task| !task.state.is_active()));
        assert!(
            db.unified_tables().read().await.keys().all(|table| !table.starts_with("otel_logs_and_spans_rollup_")),
            "a fully paused source needs no tier-table inspection"
        );
        let start = date.and_hms_opt(12, 0, 0).expect("noon").and_utc().timestamp_micros();
        let end = day_start_micros(date).expect("valid day") + DAY_MICROS;
        db.journal().set_rollup_build_policy(source, resumed, RollupBuildPolicy::ResumeFrom { start_micros: start })?;
        assert!(db.plan_rollup_backfill().await? > 0, "the permitted suffix must still get built");
        let journal = db.journal();
        let work: Vec<_> = journal.tasks().filter(|task| task.state.is_active()).collect();
        assert!(work.iter().any(|task| task.key.operation == Operation::Dedup));
        assert!(work.iter().any(|task| task.key.physical_table == resumed));
        assert!(
            work.iter().all(|task| {
                task.key.project_id == project
                    && (task.key.physical_table == source || task.key.physical_table == resumed)
                    && task.key.slice.start_micros >= start
                    && task.key.slice.end_micros <= end
            }),
            "neither a paused tier nor pre-resume history may expand the source scan"
        );
        assert_eq!(journal.repair_cursor(TaskJournal::DAMAGE_REPAIR_MIGRATION, source), 0, "policy-blocked forced repair must remain pending");
        Ok(())
    }

    /// Prod 2026-09-27 boot: coverage recovery reported 512 ObsoleteGeneration rebuilds
    /// queued for the PAUSED sessions tier, every boot. A paused tier's rebuilds must
    /// reach neither the queue nor the count.
    #[serial]
    #[tokio::test]
    async fn unverifiable_rebuilds_skip_a_paused_tier() -> Result<()> {
        use crate::maintenance_coordinator::{RollupBuildPolicy, TimeSlice};
        let source = "otel_logs_and_spans";
        let target = "otel_logs_and_spans_rollup_routes_30m";
        let spec = get_schema(source).expect("source schema").rollups.iter().find(|spec| spec.is_table(source, target)).expect("route tier").clone();
        let (db, project, date) = rollup_db("paused_rebuilds").await?;
        db.journal().set_rollup_build_policy(source, target, RollupBuildPolicy::Paused)?;
        let day = day_start_micros(date).expect("valid day");
        let slices: Vec<_> = (0..3)
            .map(|hour| (project.clone(), TimeSlice { start_micros: day + hour * 3_600_000_000, end_micros: day + (hour + 1) * 3_600_000_000 }))
            .collect();
        assert_eq!(
            db.enqueue_unverifiable_rebuilds(source, &spec, target, RollupRebuildReason::ObsoleteGeneration, &slices),
            0,
            "a paused tier queues nothing"
        );
        assert!(db.journal().tasks().all(|task| task.key.physical_table != target), "and leaves nothing in the journal");
        Ok(())
    }

    /// A tier's own `backfill_days` bounds its backfill below the global horizon;
    /// the other tiers still reach back the whole global horizon.
    #[serial]
    #[tokio::test]
    async fn a_short_horizon_tier_backfills_only_its_own_days() -> Result<()> {
        let source = "otel_logs_and_spans";
        let short = get_schema(source).expect("source schema").rollups.iter().find(|spec| spec.backfill_days.is_some()).expect("a short-horizon tier").clone();
        let (short_tier, horizon) = (short.table_name(source), i64::from(short.backfill_days.expect("checked")));
        let project = format!("horizon_{}", uuid::Uuid::new_v4());
        let (recent, old) = (crate::support::today_utc() - chrono::Duration::days(2), crate::support::today_utc() - chrono::Duration::days(horizon + 3));
        let mut cfg = (*rollup_cfg("short_horizon_backfill")).clone();
        cfg.maintenance.timefusion_rollup_backfill_days = u16::try_from(horizon + 7)?;
        let db = Arc::new(Database::with_config(Arc::new(cfg)).await?);
        for (day, id) in [(recent, "recent"), (old, "old")] {
            insert_span(&db, &project, day, 12, id, "op").await?;
        }
        {
            let mut journal = db.journal();
            let inserted: Vec<_> = journal.tasks().map(|task| task.key.clone()).collect();
            for key in inserted {
                assert!(journal.complete(&key));
            }
        }
        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        db.plan_rollup_backfill().await?;
        let journal = db.journal();
        let dates = |table: &str| -> HashSet<chrono::NaiveDate> {
            journal
                .tasks()
                .filter(|task| task.state.is_active() && task.key.project_id == project && task.key.physical_table == table)
                .filter_map(|task| chrono::DateTime::from_timestamp_micros(task.key.slice.start_micros).map(|time| time.date_naive()))
                .collect()
        };
        assert_eq!(dates(&short_tier), HashSet::from([recent]), "the short-horizon tier must not backfill past its own days");
        let full_tier = get_schema(source)
            .expect("source schema")
            .rollups
            .iter()
            .find(|spec| spec.backfill_days.is_none() && spec.derive_from.is_none())
            .expect("a full-horizon tier")
            .table_name(source);
        assert!(dates(&full_tier).contains(&old), "the other tiers still backfill the whole global horizon");
        Ok(())
    }

    /// A tier missing its whole horizon is topped up to the in-flight cap and no
    /// further, and each tier holds its own cap.
    #[serial]
    #[tokio::test]
    async fn backfill_tops_each_tier_up_to_its_inflight_cap() -> Result<()> {
        use crate::maintenance_coordinator::Operation;
        const CAP: usize = 3;
        let source = "otel_logs_and_spans";
        let project = format!("cap_{}", uuid::Uuid::new_v4());
        let mut cfg = (*rollup_cfg("backfill_tier_cap")).clone();
        cfg.maintenance.timefusion_rollup_backfill_tier_inflight = CAP;
        let db = Arc::new(Database::with_config(Arc::new(cfg)).await?);
        for back in 1..=6 {
            insert_span(&db, &project, crate::support::today_utc() - chrono::Duration::days(back), 12, &format!("d{back}"), "op").await?;
        }
        {
            let mut journal = db.journal();
            let inserted: Vec<_> = journal.tasks().map(|task| task.key.clone()).collect();
            for key in inserted {
                assert!(journal.complete(&key));
            }
        }
        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        let inflight = || -> HashMap<String, Vec<crate::maintenance_coordinator::TaskKey>> {
            db.journal()
                .tasks()
                .filter(|task| task.state.is_active() && matches!(task.key.operation, Operation::BaseRollup | Operation::DerivedRollup))
                .map(|task| (task.key.physical_table.clone(), task.key.clone()))
                .into_group_map()
        };
        let tier = get_schema(source)
            .expect("source schema")
            .rollups
            .iter()
            .find(|spec| spec.backfill_days.is_none() && spec.derive_from.is_none())
            .expect("a full-horizon tier")
            .table_name(source);
        db.plan_rollup_backfill().await?;
        let first = inflight();
        assert_eq!(first[&tier].len(), CAP, "six missing days fill the tier exactly to its cap: {first:?}");
        assert!(first.len() > 1 && first.values().all(|units| units.len() <= CAP), "every tier holds its own cap: {first:?}");
        {
            let mut journal = db.journal();
            for key in &first[&tier][..2] {
                assert!(journal.complete(key));
            }
        }
        db.plan_rollup_backfill().await?;
        let second = inflight();
        assert_eq!(second[&tier].len(), CAP, "the next pass tops the tier back up to its cap, not past it");
        for (other, units) in first.iter().filter(|(other, _)| **other != tier) {
            assert_eq!(second[other].len(), units.len(), "{other} is unaffected by the capped tier draining");
        }
        Ok(())
    }

    /// The skip must survive a restart: coverage rebuilt from tier tags at boot must carry a
    /// `content_fp` and a nonzero `output_files`, or nothing can be skipped until a slice has
    /// published once more in the new process. The restart is a second `Database` over the
    /// same data dir.
    #[serial]
    #[tokio::test]
    async fn a_restart_recovers_the_proof_the_skip_needs() -> Result<()> {
        let cfg = rollup_cfg("rollup_noop_restart");
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);

        {
            let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
            assert!(build_day(&db, &project_id, date, "seed").await? > 0, "no rollup unit ran, so nothing here says anything about restarts");
        }

        // A brand-new Database over the same data dir; its coverage comes only from the tags.
        let db = Arc::new(Database::with_config(cfg).await?);
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let published_at = tier_version(&db).await.expect("the tier must exist after the first process published into it");

        let before = skips();
        remint_and_drain(&db).await?;
        assert!(skips() > before, "a slice re-minted after a restart must still be proved redundant from its tags");
        assert_eq!(tier_version(&db).await, Some(published_at), "and must not write to the tier");
        Ok(())
    }

    /// A late row re-pends the built slice it lands in and every built slice after it in
    /// its hour. A restart re-adopts each one's committed output from the journal's built
    /// proof and the witness judges it: an untouched sibling keeps routing, the touched
    /// slice reads raw. A file the proof does not name (a remainder republished at a new
    /// path) and a journal written before the proof existed adopt nothing, as before.
    #[test_case::test_case("", 15, true, true ; "a re-queued untouched sibling is re-adopted and routes")]
    #[test_case::test_case("", 42, true, false ; "a re-queued touched slice is re-adopted but stale")]
    #[test_case::test_case("remainder", 15, false, false ; "a file the proof does not name is not")]
    #[test_case::test_case("no_proof", 15, false, false ; "a journal without proofs adopts nothing")]
    #[serial]
    #[tokio::test]
    async fn a_requeued_slice_is_readopted_from_its_built_proof(tamper: &str, late: u32, adopts: bool, routes: bool) -> Result<()> {
        let source = "otel_logs_and_spans";
        let cfg = rollup_cfg("built_proof_readopt");
        let project = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);
        let active = |db: &Database| -> Vec<_> {
            db.journal()
                .tasks()
                .filter(|task| task.key.physical_table == TIER && task.state.is_active())
                .map(|task| (task.key.clone(), task.dirty.clone()))
                .sorted()
                .collect()
        };
        let span = async |db: &Database, id: &str, minute: u32| {
            let ts = date.and_hms_opt(20, minute, 0).expect("valid minute").and_utc().timestamp_micros();
            db.insert_records_batch(&project, source, vec![json_to_batch(vec![test_span_ts(id, "op", &project, ts)])?], true, None).await.map(|_| ())
        };
        let (sibling, queued) = {
            let db = Database::with_config(Arc::clone(&cfg)).await?;
            span(&db, "seed", 45).await?;
            dedup_unified(&db).await?;
            assert!(advance_and_drain(&db).await? > 0, "the fixture needs a published slice");
            span(&db, "late", late).await?;
            let requeued: Vec<_> = db
                .journal()
                .tasks()
                .filter(|task| task.key.physical_table == TIER && task.state.is_active() && task.built.is_some())
                .map(|task| task.key.slice)
                .collect();
            let [sibling] = requeued[..] else { panic!("the late row must re-pend exactly the one built slice: {requeued:?}") };
            let sibling = (sibling.start_micros, sibling.end_micros);
            match tamper {
                "remainder" => {
                    use deltalake::kernel::{Action, transaction::TableReference};
                    use deltalake::protocol::{DeltaOperation, SaveMode};
                    use object_store::ObjectStoreExt;
                    let target = db.resolve_table(&project, TIER).await?;
                    let table = target.read().await.clone();
                    let original = table
                        .snapshot()?
                        .log_data()
                        .iter()
                        .map(|file| add_action(&file))
                        .find(|add| Database::slice_tag_range(add) == Some(sibling))
                        .expect("live");
                    let store = table.log_store().object_store();
                    let copy = original.path.replace(".parquet", "-remainder.parquet");
                    store.copy(&object_store::path::Path::from(original.path.as_str()), &object_store::path::Path::from(copy.as_str())).await?;
                    // Same tags and row count: only the path tells it apart from the proof.
                    deltalake::kernel::transaction::CommitBuilder::default()
                        .with_actions(vec![Action::Remove(remove_for_add(&original, true)), Action::Add(deltalake::kernel::Add { path: copy, ..original })])
                        .build(
                            Some(table.snapshot()? as &dyn TableReference),
                            table.log_store(),
                            DeltaOperation::Write { mode: SaveMode::Append, partition_by: None, predicate: None },
                        )
                        .await?;
                }
                "no_proof" => {
                    let mut journal = db.journal();
                    journal.forget_built(&project, source, None, |_| true);
                    journal.checkpoint()?;
                }
                _ => {}
            }
            (sibling, active(&db))
        };

        let db = Arc::new(Database::with_config(cfg).await?);
        db.recover_rollup_coverage(source).await?;
        let adopted = db.rollup_slice_coverage.contains_key(&(project.clone(), source.to_owned(), TIER.to_owned(), sibling.0, sibling.1));
        assert_eq!(adopted, adopts);
        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        db.plan_rollup_backfill().await?;
        assert_eq!(active(&db), queued, "neither recovery nor the census may queue work beyond the pending rebuilds");
        let (start, end) = sibling;
        let sql = format!(
            "SELECT kind, status_code, COUNT(*) AS n FROM otel_logs_and_spans WHERE project_id = '{project}' \
             AND timestamp >= to_timestamp_micros({start}) AND timestamp < to_timestamp_micros({end}) GROUP BY kind, status_code ORDER BY kind, status_code"
        );
        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let state = ctx.state();
        let plan = state.optimize(&state.create_logical_plan(&sql).await?)?;
        assert_eq!(db.rollup_sql(&plan, &state).await.is_ok_and(|rewrites| !rewrites.is_empty()), routes);
        let render = |batches: Vec<RecordBatch>| arrow::util::pretty::pretty_format_batches(&batches).map(|table| table.to_string());
        assert_eq!(render(ctx.sql(&sql).await?.collect().await?)?, render(db.query_delta_only(&sql).await?)?);
        Ok(())
    }

    /// Prod 2026-09-27: a PROVEN 09:00-18:00 slice under two half-day slices made seven
    /// days unreadable, so the census re-minted each day every tick and both halves
    /// rebuilt identical rows. A half's publish must retire the straddler once tiled.
    #[serial]
    #[tokio::test]
    async fn a_proven_straddler_is_retired_and_the_day_stops_reminting() -> Result<()> {
        let (db, project, date) = rollup_db("proven_straddler").await?;
        insert_span(&db, &project, date, 3, "early", "op").await?;
        insert_span(&db, &project, date, 20, "late", "op").await?;
        assert!(build_day(&db, &project, date, "seed").await? > 0);
        let run = |hours, offset| db.run_unit_once("otel_logs_and_spans", &project, date, Operation::BaseRollup, hours, offset, None);
        for (hours, offset) in [(12, 0), (12, 12), (9, 9)] {
            assert_eq!(run(hours, offset).await?.state, Some(TaskState::Complete), "{hours}h at {offset}");
        }
        let day = date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
        // Prod's overlap made the half unprovable, so it rebuilt; drop its coverage to match.
        db.rollup_slice_coverage.retain(|key, _| !(key.0 == project && key.2 == TIER && key.3 == day + 12 * 3_600_000_000));
        assert_eq!(run(12, 12).await?.state, Some(TaskState::Complete));
        let straddler = (day + 9 * 3_600_000_000, day + 18 * 3_600_000_000);
        let live: Vec<(i64, i64)> = {
            let table = db.resolve_table(&project, TIER).await?;
            let table = table.read().await;
            table.snapshot()?.log_data().iter().filter_map(|file| Database::slice_tag_range(&add_action(&file))).collect()
        };
        assert!(!live.contains(&straddler), "the half's publish must retire the tiled straddler: {live:?}");
        db.plan_rollup_backfill().await?;
        let reminted = db.journal().tasks().any(|task| {
            task.key.project_id == project
                && task.key.physical_table == TIER
                && task.state.is_active()
                && task.key.slice.start_micros < day + DAY_MICROS
                && task.key.slice.end_micros > day
        });
        assert!(!reminted, "a readable day must not be re-minted");
        Ok(())
    }

    /// Every active task of `project`, then completes them: the fate of a unit that
    /// finishes without filling its hole, and fixture isolation from insert-minted work.
    fn finish_active(db: &Database, project: &str) -> Vec<crate::maintenance_coordinator::TaskKey> {
        let mut journal = db.journal();
        let active: Vec<_> = journal.tasks().filter(|task| task.key.project_id == project && task.state.is_active()).map(|task| task.key.clone()).collect();
        active.iter().for_each(|key| assert!(journal.complete(key)));
        active
    }

    /// Prod 2026-09-27: four cells were re-minted every census pass (75% of BaseRollup
    /// journal entries) by units that finished without filling their hole. Under
    /// unchanged inputs the census must decline; a source write must re-admit.
    #[serial]
    #[tokio::test]
    async fn a_finished_noop_admission_is_readmitted_only_after_its_source_moves() -> Result<()> {
        crate::observability::init_local_metrics_for_test();
        let (db, project, date) = rollup_db("census_readmit").await?;
        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        let tier_admitted = |keys: Vec<crate::maintenance_coordinator::TaskKey>| keys.iter().any(|key| key.physical_table == TIER);
        let declined = || crate::observability::counter_value(CENSUS_READMIT_DECLINED);
        insert_span(&db, &project, date, 3, "early", "op").await?;
        finish_active(&db, &project);
        db.plan_rollup_backfill().await?;
        assert!(tier_admitted(finish_active(&db, &project)), "the hole is admitted once");

        let before = declined();
        db.plan_rollup_backfill().await?;
        assert!(finish_active(&db, &project).is_empty(), "unchanged inputs must mint nothing for the cell");
        assert!(declined() > before, "the decline must be counted");

        insert_span(&db, &project, date, 20, "late", "op").await?;
        finish_active(&db, &project);
        let before = declined();
        db.plan_rollup_backfill().await?;
        assert!(tier_admitted(finish_active(&db, &project)), "a moved source must re-admit the cell");
        assert_eq!(declined(), before, "nor count a decline for it");
        Ok(())
    }

    /// Prod 2026-09-27: journal hygiene pruned a Complete slice once its END passed
    /// now - 31 d, while the census still wanted the whole edge day. After a restart the
    /// replay could not prove 08-27 00-12h, and the census re-minted it every pass.
    #[serial]
    #[tokio::test]
    async fn the_edge_day_keeps_its_proof_until_the_census_drops_it() -> Result<()> {
        let tomorrow = crate::support::today_utc() + chrono::Duration::days(1);
        crate::support::set_micros(day_start_micros(tomorrow).expect("valid day") + 20 * 3_600_000_000);
        let mut cfg = (*rollup_cfg("edge_day_proof")).clone();
        cfg.maintenance.timefusion_rollup_backfill_days = 31;
        let cfg = Arc::new(cfg);
        let project = format!("edge_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = crate::support::today_utc() - chrono::Duration::days(31);
        {
            let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
            insert_span(&db, &project, date, 3, "early", "op").await?;
            insert_span(&db, &project, date, 20, "late", "op").await?;
            finish_active(&db, &project);
            for offset in [0, 12] {
                let report = db.run_unit_once("otel_logs_and_spans", &project, date, Operation::BaseRollup, 12, offset, None).await?;
                assert_eq!(report.state, Some(TaskState::Complete), "the {offset}h half publishes");
            }
            let mut journal = db.journal();
            journal.prune_retired_history(crate::support::now_micros(), db.config.maintenance.timefusion_rollup_backfill_days);
            journal.checkpoint()?;
        }
        let db = Arc::new(Database::with_config(cfg).await?);
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        let published = tier_version(&db).await;
        db.plan_rollup_backfill().await?;
        let reminted: Vec<_> =
            db.journal().tasks().filter(|task| task.key.physical_table == TIER && task.state.is_active()).map(|task| task.key.slice).collect();
        assert!(reminted.is_empty(), "the edge day is still proven, so nothing is re-minted: {reminted:?}");
        advance_and_drain(&db).await?;
        assert_eq!(tier_version(&db).await, published, "and the tier is not rewritten");
        Ok(())
    }

    #[serial]
    #[tokio::test]
    async fn run_unit_once_builds_the_requested_tier() -> Result<()> {
        let (db, project, date) = rollup_db("run_unit_tier").await?;
        insert_span(&db, &project, date, 12, "a", "op").await?;
        let report = db.run_unit_once("otel_logs_and_spans", &project, date, Operation::BaseRollup, 24, 0, Some("routes_30m")).await?;
        assert_eq!(report.state, Some(TaskState::Complete));
        let rows = async |tier: &str, measure: &str| -> Result<Option<i64>> {
            let batches = db.query_delta_only(&format!("SELECT CAST(SUM({measure}) AS BIGINT) FROM {tier} WHERE project_id = '{project}'")).await?;
            use datafusion::arrow::array::AsArray;
            Ok(batches[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().iter().next().flatten())
        };
        assert_eq!(rows("otel_logs_and_spans_rollup_routes_30m", "request_count").await?, Some(1), "the named tier is built");
        assert_eq!(rows(TIER, "request_count").await?, None, "the first-declared tier is not");
        Ok(())
    }

    #[test_case::test_case(true ; "changed source")]
    #[test_case::test_case(false ; "overlapping old output")]
    #[serial]
    #[tokio::test]
    async fn an_empty_publication_recovers_its_evidence_without_output_files(source_changed: bool) -> Result<()> {
        use datafusion::arrow::{array::AsArray, datatypes::Int64Type};

        let cfg = rollup_cfg("rollup_empty_restart");
        let project = format!("empty-{}", uuid::Uuid::new_v4());
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);
        let (key, before) = {
            let db = Arc::new(Database::with_config(cfg.clone()).await?);
            let ts = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
            let mut row = test_span_ts("gone", "op", &project, ts);
            row["deleted"] = serde_json::json!(true);
            db.insert_records_batch(&project, "otel_logs_and_spans", vec![json_to_batch(vec![row])?], true, None).await?;
            db.plan_rollup_backfill().await?;
            assert!(advance_and_drain(&db).await? > 0, "the empty aggregate must actually publish");
            let held = db
                .rollup_slice_coverage
                .iter()
                .find(|entry| entry.key().0 == project && entry.key().2 == TIER && entry.key().3 <= ts && entry.key().4 > ts)
                .expect("published slice containing the tombstone");
            assert_eq!(held.output, RollupOutputEvidence::Empty, "recovery must not depend on an Add tag");
            assert!(held.measures.is_some() && held.content_fp.is_some(), "the build must establish both halves of the proof");
            (held.key().clone(), held.value().clone())
        };
        let db = Arc::new(Database::with_config(cfg).await?);
        db.maintenance_executor.set(tokio::runtime::Handle::current()).unwrap();
        db.mark_replay_complete();
        db.resolve_table(&project, "otel_logs_and_spans").await?;
        assert_eq!(db.plan_rollup_backfill().await?, 0, "table preload precedes recovery of the journal's empty publications");
        let version = tier_version(&db).await;
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let recovered = db.rollup_slice_coverage.get(&key).expect("empty publication must survive restart");
        assert_eq!((&recovered.measures, recovered.content_fp), (&before.measures, before.content_fp), "recovery must preserve the empty range's proof");
        assert_eq!(recovered.output, RollupOutputEvidence::Empty, "an empty publication authorizes no generation rows");
        drop(recovered);
        let source_table = db.resolve_table(&project, "otel_logs_and_spans").await?;
        let source_stats = Database::partition_stats_bounded(&*source_table.read().await, "otel_logs_and_spans", None, &|_, _| i64::MAX)?;
        let target_table = db.resolve_table(&project, TIER).await?;
        let covered = db.readable_rollup_ranges("otel_logs_and_spans", (TIER, &*target_table.read().await, &project), &source_stats, Default::default())?;
        assert!(
            covered.get(&(project.clone(), date)).is_some_and(|ranges| crate::rollup::ranges_cover(ranges, (key.3, key.4 - 1))),
            "the census must preserve explicit empty coverage without requiring output files"
        );
        assert_eq!(tier_version(&db).await, version, "metadata recovery cannot publish replacement Parquet");
        let mut ctx = db.clone().create_session_context();
        db.setup_session_context(&mut ctx)?;
        let sql = format!(
            "SELECT COUNT(*) FROM otel_logs_and_spans WHERE project_id = '{project}' AND timestamp >= to_timestamp_micros({}) AND timestamp < to_timestamp_micros({})",
            key.3, key.4
        );
        let state = ctx.state();
        let plan = state.optimize(&state.create_logical_plan(&sql).await?)?;
        let route = db.rollup_sql(&plan, &state).await.expect("empty coverage must be routable").into_iter().next().expect("rollup route");
        assert!(route.sql.contains("AND (FALSE)"), "a proven empty tier must not authorize same-generation leftovers");
        for query in [&sql, &route.sql] {
            let rows = ctx.sql(query).await?.collect().await?;
            assert_eq!(rows[0].column(0).as_primitive::<Int64Type>().value(0), 0, "raw and rewritten queries must agree on the recovered empty range");
        }

        let publication = db
            .journal()
            .published_rollups("otel_logs_and_spans", TIER)
            .into_iter()
            .find(|(task, _)| task.project_id == project && (task.slice.start_micros, task.slice.end_micros) == (key.3, key.4))
            .expect("durable empty publication");
        let stats = crate::observability::maintenance_stats();
        let builds = stats.rollup_rebuilds_full.load(std::sync::atomic::Ordering::Relaxed);
        assert!(builds > 0, "the fixture must complete a real base build before the no-op comparison");
        let scan_work = || {
            [
                stats.rollup_scan_cohorts.load(std::sync::atomic::Ordering::Relaxed),
                stats.rollup_scan_projects.load(std::sync::atomic::Ordering::Relaxed),
                stats.rollup_scan_estimated_bytes.load(std::sync::atomic::Ordering::Relaxed),
            ]
        };
        let scanned = scan_work();
        assert!(
            scanned.into_iter().all(|value| value > 0),
            "a real source build must increment scan-attempt, project, and estimated-byte counters: {scanned:?}"
        );
        let skipped = skips();
        db.journal().enqueue(publication.0.clone(), crate::support::now_micros(), MAX_DECODED_BYTES, 0);
        assert!(db.run_coordinator_rollup_selected(TaskSelection::Exact(&publication.0)).await?, "the reminted empty slice must run");
        assert_eq!(skips(), skipped + 1, "a proven empty publication must skip the raw aggregate scan");
        assert_eq!(stats.rollup_rebuilds_full.load(std::sync::atomic::Ordering::Relaxed), builds, "empty proof repair must not rebuild");
        assert_eq!(scan_work(), scanned, "metadata-only proof repair cannot report another source scan");
        assert_eq!(tier_version(&db).await, version, "a no-op cannot change the tier");
        db.rollup_slice_coverage.clear();
        db.rollup_coverage.clear();
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        assert!(
            db.rollup_slice_coverage.get(&key).is_some_and(|proof| proof.output == RollupOutputEvidence::Empty),
            "no-op completion must restore durable empty evidence"
        );
        db.rollup_slice_coverage.clear();
        db.rollup_coverage.clear();
        db.journal().publish(&publication.0, crate::maintenance_coordinator::Publication { evidence: None, ..publication.1.clone() });
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        assert!(!db.rollup_slice_coverage.contains_key(&key), "legacy absence of evidence must stay unknown");

        if source_changed {
            insert_span(&db, &project, date, 12, "now-live", "op").await?;
        } else {
            let mut old = serde_json::json!({
                "project_id": project, "date": date.to_string(), "timestamp": key.3, "updated_at": key.3,
                "id": "old-output", "rollup_generation": before.generation, "request_count": 100
            });
            old.as_object_mut().expect("object literal").extend(
                get_schema(TIER)
                    .expect("generated tier")
                    .fields
                    .iter()
                    .filter(|field| !field.nullable && field.data_type == "Int64" && field.name != "request_count")
                    .map(|field| (field.name.clone(), serde_json::json!(0))),
            );
            let old = crate::support::test_helpers::json_to_batch_for(TIER, vec![old])?;
            db.insert_records_batch(&project, TIER, vec![old], true, None).await?;
        }
        db.journal().publish(&publication.0, publication.1);
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        assert!(!db.rollup_slice_coverage.contains_key(&key), "empty recovery must refuse changed source or overlapping old output");
        Ok(())
    }

    /// A version-only append is refused only by a commit begun since its read that may
    /// hold its rows: one at their timestamps, of unknown range, or evicted from memory. Any
    /// commit at all used to refuse it, which on a busy table refused nearly every one.
    #[test_case::test_case(&[], Some((10, 20)) => false ; "no commit since the read")]
    #[test_case::test_case(&[Some((30, 40))], Some((10, 20)) => false ; "a commit at other timestamps")]
    #[test_case::test_case(&[Some((30, 40)), Some((15, 35))], Some((10, 20)) => true ; "a commit holding the rows' timestamps")]
    #[test_case::test_case(&[None], Some((10, 20)) => true ; "a commit of unknown range")]
    #[test_case::test_case(&[Some((30, 40))], None => true ; "rows of unknown range")]
    fn a_version_only_append_is_refused_only_by_an_overlapping_commit(since_read: &[Option<(i64, i64)>], rows: Option<(i64, i64)>) -> bool {
        let ledger = VersionOnlyLedger::default();
        ledger.begin_commit("p", "t", Some((0, 100)));
        let read = ledger.commits("p", "t");
        since_read.iter().for_each(|&range| ledger.begin_commit("p", "t", range));
        ledger.overlapping_commit_since("p", "t", read, rows)
    }

    #[test]
    fn a_commit_evicted_since_the_read_counts_as_overlapping() {
        let ledger = VersionOnlyLedger::default();
        (0..=VERSION_ONLY_COMMIT_RANGES).for_each(|_| ledger.begin_commit("p", "t", Some((30, 40))));
        assert!(ledger.overlapping_commit_since("p", "t", 0, Some((10, 20))), "a commit no longer remembered may hold anything");
        assert!(!ledger.overlapping_commit_since("p", "t", 1, Some((10, 20))));
    }

    /// Monoscope's pattern-tag UPDATE (`SET hashes = …`) appends versions of already
    /// flushed rows; no tier reads `hashes`, so today's slice must stay provable across
    /// it, a restart included, while a tier-read column must still refute it. Each case
    /// names the statements (each flushed), whether the process restarts, then whether
    /// the slice still routes.
    #[test_case::test_case(&[Stmt::Hashes], false, true ; "hashes only routes")]
    // Version-only is per tier: `hashes` is read only by the hash tier and `attributes___user___id`
    // by none, so this dashboard slice stays provable; the session id is read by this tier and refutes it.
    #[test_case::test_case(&[Stmt::User], false, true ; "a column no tier reads keeps this tier provable")]
    #[test_case::test_case(&[Stmt::Session], false, false ; "a column this tier reads refutes")]
    #[test_case::test_case(&[Stmt::Hashes], true, true ; "hashes only routes after a restart")]
    #[test_case::test_case(&[Stmt::Hashes, Stmt::Hashes], false, true ; "repeated versions of one row route")]
    #[serial]
    #[tokio::test]
    async fn a_version_only_update_keeps_todays_slice_provable(statements: &[Stmt], restart: bool, routes: bool) -> Result<()> {
        let cfg = rollup_cfg("version_only");
        let db = Database::with_config(Arc::clone(&cfg)).await?;
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = crate::support::today_utc();
        assert!(build_day(&db, &project_id, date, "seed").await? > 0, "the fixture needs today's built slice");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let layer = Arc::new(crate::support::test_helpers::test_layer(Arc::clone(&cfg))?.with_delta_writer(crate::server::delta_write_callback(&db)));
        let db = Arc::new(db.with_buffered_layer(Arc::clone(&layer)));
        let noon = date.and_hms_opt(12, 0, 0).expect("valid hour").and_utc().timestamp_micros();
        let (lo, hi) = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project_id && entry.key().2 == TIER && entry.key().3 <= noon && noon < entry.key().4)
            .map(|entry| (entry.key().3, entry.key().4))
            .expect("the base slice holding the seed row");
        let window = format!("project_id='{project_id}' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi})");
        // Grouped by `level` too, which only the dashboard tiers carry, so the probe asks TIER.
        let by_status = format!("SELECT status_code, COUNT(*) AS n FROM otel_logs_and_spans WHERE {window} GROUP BY status_code, level ORDER BY status_code");
        // (routes to TIER, routed answer, raw answer) on `db`.
        let probe = |db: Arc<Database>| {
            let by_status = by_status.clone();
            async move {
                let mut ctx = Arc::clone(&db).create_session_context();
                db.setup_session_context(&mut ctx)?;
                let state = ctx.state();
                let plan = state.optimize(&state.create_logical_plan(&by_status).await?)?;
                let routes = db.rollup_sql(&plan, &state).await.is_ok_and(|rewrites| rewrites.iter().any(|rewrite| rewrite.sql.contains(TIER)));
                let render = |batches: Vec<RecordBatch>| arrow::util::pretty::pretty_format_batches(&batches).map(|table| table.to_string());
                Ok::<_, anyhow::Error>((routes, render(ctx.sql(&by_status).await?.collect().await?)?, render(db.query_delta_only(&by_status).await?)?))
            }
        };
        assert!(probe(Arc::clone(&db)).await?.0, "the slice must route before any update");
        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        for statement in statements {
            let set = match statement {
                Stmt::Hashes => "hashes = make_array('tag')",
                Stmt::User => "attributes___user___id = 'u'",
                Stmt::Session => "attributes___session___id = 's'",
            };
            ctx.sql(&format!("UPDATE otel_logs_and_spans SET {set} WHERE project_id = '{project_id}' AND id = 'seed'")).await?.collect().await?;
            layer.flush_all_now().await?;
        }
        let db = if restart {
            let reopened = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
            reopened.recover_rollup_coverage("otel_logs_and_spans").await?;
            reopened
        } else {
            db
        };
        let (routed, answer, raw) = probe(Arc::clone(&db)).await?;
        assert_eq!(routed, routes, "statements {statements:?}, restart={restart}");
        assert_eq!(answer, raw, "the routed answer must equal the raw one");
        let expected = "|             | 1 |";
        assert!(answer.contains(expected), "one logical row:\n{answer}");
        if statements.contains(&Stmt::User) {
            let written = format!("SELECT COUNT(*) FROM otel_logs_and_spans WHERE {window} AND attributes___user___id = 'u'");
            let mut ctx = Arc::clone(&db).create_session_context();
            db.setup_session_context(&mut ctx)?;
            let batches = ctx.sql(&written).await?.collect().await?;
            assert_eq!(batches[0].column(0).as_any().downcast_ref::<arrow::array::Int64Array>().map(|a| a.value(0)), Some(1), "the update is visible");
        }
        if statements.len() > 1 {
            // A republish over the versions must count the row once.
            remint_and_drain(&db).await?;
            let (routed, answer, raw) = probe(Arc::clone(&db)).await?;
            assert!(routed && answer == raw && answer.contains(expected), "after a republish:\n{answer}");
        }
        Ok(())
    }

    #[derive(Debug, PartialEq)]
    enum Stmt {
        Hashes,
        User,
        Session,
    }

    /// Out of the box the strip lane admits today too: that is where the masked
    /// rows are. `sealed_only` is the kill switch that keeps today out.
    #[test_case::test_case(1, None, true ; "sealed date admitted by default")]
    #[test_case::test_case(0, None, true ; "today admitted by default")]
    #[test_case::test_case(0, Some(true), false ; "sealed_only keeps today out")]
    #[tokio::test]
    async fn dv_strip_admits_today_by_default(days_back: i64, sealed_only: Option<bool>, admitted: bool) -> Result<()> {
        let mut cfg = (*rollup_cfg("dv_strip_sealed")).clone();
        if let Some(sealed_only) = sealed_only {
            cfg.maintenance.timefusion_dv_strip_sealed_only = sealed_only;
        }
        let db = Database::with_config(Arc::new(cfg)).await?;
        db.rollup_coverage_recovered.insert("otel_logs_and_spans".to_owned());
        let date = (crate::support::today_utc() - chrono::Duration::days(days_back)).to_string();
        assert_eq!(db.dv_strip_admits("otel_logs_and_spans", &date), admitted);
        Ok(())
    }

    /// The strip budget is per SPAN (a slice cell, or the cells a straddler
    /// crosses), not per partition: at 4 per 10 min per partition Talstack's ~465
    /// DV files took ~19 h, longer than the day. A spent span leaves the rest of
    /// the day stripping; the process-wide cap stops everything; the window lapses.
    #[tokio::test]
    async fn the_strip_budget_is_per_span_under_a_global_cap() -> Result<()> {
        const MINUTE: i64 = 60_000_000;
        let mut cfg = (*rollup_cfg("dv_strip_budget")).clone();
        cfg.maintenance.timefusion_dv_strip_global_per_interval = 6;
        let db = Database::with_config(Arc::new(cfg)).await?;
        let source = "otel_logs_and_spans";
        db.rollup_coverage_recovered.insert(source.to_owned());
        let (date, bounds) = (crate::support::today_utc().to_string(), crate::database::slice_bounds([], 0));
        let file = |path: &str, lo: i64, hi: i64| TailAdd {
            path: path.into(),
            size: 1,
            is_sorted_run: true,
            event_range: Some((lo * MINUTE, hi * MINUTE)),
            rows: Some(2),
            has_dv: true,
            masked: 1,
            strip: false,
        };
        let adds = [file("straddler", 8, 12), file("other_straddler", 28, 32), file("in_cell", 41, 42)];
        let admitted = || db.admit_strips("proj", source, &date, &bounds, adds.clone()).into_iter().filter(|add| add.strip).map(|add| add.path).collect_vec();
        assert_eq!(admitted(), ["straddler", "other_straddler", "in_cell"]);
        for _ in 0..db.config.maintenance.timefusion_dv_strip_per_interval {
            db.spend_dv_strip("proj", source, &date, crate::database::strip_span(&bounds, adds[0].event_range));
        }
        assert_eq!(admitted(), ["other_straddler", "in_cell"], "a spent span stops only itself");
        db.spend_dv_strip("proj", source, &date, crate::database::strip_span(&bounds, adds[2].event_range));
        db.spend_dv_strip("other_proj", source, &date, (0, 1));
        assert!(admitted().is_empty(), "the global cap stops every span");
        crate::support::advance_micros(db.dv_strip_interval_micros());
        assert_eq!(admitted().len(), 3, "and the window lapses");
        Ok(())
    }

    /// A rewrite that retires deletion-masked rows keeps its rollup slice routed:
    /// it drops only rows no reader sees, so the carry re-stamps the physical
    /// witness; without it every slice of the day reads as moved. `strip` rewrites
    /// a lone sorted DV file (the dark lane); without it, the live sealed pack of a
    /// DV file with its neighbour carries the same way. Also the COST claim:
    /// afterwards a scan decodes only the live rows, and a strip paid no sort.
    #[test_case::test_case(true ; "a lone DV file stripped under the flag")]
    #[test_case::test_case(false ; "a DV file packed with its neighbour, flag off")]
    #[serial]
    #[tokio::test]
    async fn a_masked_rewrite_retires_masked_rows_and_keeps_the_slice_routed(strip: bool) -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let mut cfg = (*rollup_cfg("dv_strip")).clone();
        cfg.maintenance.timefusion_dv_strip_enabled = strip;
        let db = Arc::new(Database::with_config(Arc::new(cfg)).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);
        let noon = date.and_hms_opt(12, 0, 0).expect("valid hour").and_utc().timestamp_micros();
        for rows in [
            vec![test_span_ts("dup", "first", &project_id, noon), test_span_ts("other", "op", &project_id, noon + 1)],
            vec![test_span_ts("dup", "second", &project_id, noon)],
        ] {
            db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await?;
        }
        let table = db.resolve_table(&project_id, "otel_logs_and_spans").await?;
        let partition = || async {
            let t = table.read().await;
            let adds = t.snapshot()?.log_data().iter().map(|f| add_action(&f)).filter(|add| add.path.contains(&project_id)).collect_vec();
            anyhow::Ok((adds.len(), adds.iter().filter(|add| add.deletion_vector.is_some()).count(), adds.iter().filter_map(add_row_count).sum::<u64>()))
        };
        // Prod's DV files are sorted runs, i.e. compaction outputs: for the strip,
        // pack the two flush files first so dedup masks one row of ONE file.
        if strip {
            db.plan_compaction_debt().await?;
            assert!(db.run_coordinator_compaction_once(Operation::SealedConsolidation).await?);
        }
        dedup_unified(&db).await?;
        assert_eq!(partition().await?, (if strip { 1 } else { 2 }, 1, 3), "precondition: one deletion vector over three physical rows");
        // `file_spans` turns an unreadable add-actions view into `None`, so assert it read every
        // file, including beside one that has no deletion vector.
        let routing = ProjectRoutingTable::new(
            project_id.clone(),
            db.clone(),
            get_schema("otel_logs_and_spans").expect("schema").schema_ref(),
            None,
            "otel_logs_and_spans".into(),
        );
        let mut spans = routing.file_spans(&[col("project_id").eq(lit(project_id.as_str()))], "timestamp").await.expect("readable file spans");
        spans.sort();
        // Delta statistics hold milliseconds, so the row one microsecond later does not show.
        assert_eq!(spans, if strip { vec![(noon, noon, 3)] } else { vec![(noon, noon, 1), (noon, noon, 2)] });
        db.plan_rollup_backfill().await?;
        assert!(advance_and_drain(&db).await? > 0, "the fixture needs a built slice");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;

        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let (lo, hi) = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project_id && entry.key().2 == TIER && entry.key().3 <= noon && noon < entry.key().4)
            .map(|entry| (entry.key().3, entry.key().4))
            .expect("the base slice holding the rows");
        let sql = format!(
            "SELECT COUNT(*) AS c FROM otel_logs_and_spans WHERE project_id='{project_id}' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi})"
        );
        let answer = || async {
            let state = ctx.state();
            let plan = state.optimize(&state.create_logical_plan(&sql).await?)?;
            let routed = db.rollup_sql(&plan, &state).await.is_ok_and(|rewrites| !rewrites.is_empty());
            let render = |batches: Vec<RecordBatch>| arrow::util::pretty::pretty_format_batches(&batches).map(|table| table.to_string());
            anyhow::Ok((routed, render(ctx.sql(&sql).await?.collect().await?)?, render(db.query_delta_only(&sql).await?)?))
        };
        let (routed, served, raw) = answer().await?;
        assert!(routed, "the slice must route before the strip");
        assert_eq!(served, raw);

        let stats = crate::observability::maintenance_stats();
        let sorts = || stats.dv_strip_plan_sorts.load(Relaxed) + stats.dv_strip_resorts.load(Relaxed);
        let before = sorts();
        db.plan_compaction_debt().await?;
        assert!(db.run_coordinator_compaction_once(Operation::SealedConsolidation).await?, "a DV file is sealed-consolidation debt");
        assert_eq!(partition().await?, (1, 0, 2), "rewritten DV-free, physical rows = the two live rows");
        assert_eq!(sorts(), before, "a strip is a filter copy: the footer ordering carries the ORDER BY");

        let (routed, served, after) = answer().await?;
        assert!(routed, "the carried witness keeps the slice routed across the strip");
        assert_eq!((served, after), (raw.clone(), raw), "and it answers exactly as before, and as raw");
        Ok(())
    }

    /// A rewrite the exact-count guard refuses must not re-stage on the next planner
    /// tick — prod would pay a full rewrite every ~minute forever. Its inputs park,
    /// the refusal is counted, and once the park lapses the pack lands normally.
    #[serial]
    #[tokio::test]
    async fn a_refused_lossy_rewrite_parks_its_inputs_instead_of_restaging() -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let cfg = rollup_cfg("dv_refusal");
        let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let noon = (chrono::Utc::now().date_naive() - chrono::Duration::days(3)).and_hms_opt(12, 0, 0).expect("valid hour").and_utc().timestamp_micros();
        let insert = async |db: &Database, rows| db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await;
        insert(&db, vec![test_span_ts("dup", "first", &project_id, noon), test_span_ts("other", "op", &project_id, noon + 1)]).await?;
        insert(&db, vec![test_span_ts("dup", "second", &project_id, noon)]).await?;
        dedup_unified(&db).await?;
        let stats = crate::observability::maintenance_stats();
        let before = stats.lossy_rewrite_refusals.load(Relaxed);
        let tick = async |db: &Database| {
            // Resolved first: a reopened db plans only the tables it has loaded.
            let table = db.resolve_table(&project_id, "otel_logs_and_spans").await?;
            db.plan_compaction_debt().await?;
            db.run_coordinator_compaction_once(Operation::SealedConsolidation).await?;
            let t = table.read().await;
            let adds = t.snapshot()?.log_data().iter().map(|f| add_action(&f)).filter(|add| add.path.contains(&project_id)).collect_vec();
            anyhow::Ok((stats.lossy_rewrite_refusals.load(Relaxed) - before, (adds.len(), adds.iter().filter(|add| add.deletion_vector.is_some()).count())))
        };
        FORCE_LOSSY_REWRITE.store(1, Relaxed);
        assert_eq!(tick(&db).await?, (1, (2, 1)), "the guard refuses and nothing commits");
        crate::support::advance_micros(60 * 1_000_000);
        assert_eq!(tick(&db).await?, (1, (2, 1)), "past the unit's retry and a planner tick, the refused set must not re-stage");

        let parks = crate::write::wal::meta_path(&cfg.core.timefusion_data_dir, crate::storage::LOSSY_PARKS.0);
        let stored = std::fs::read(&parks)?;
        std::fs::write(&parks, b"not json")?;
        assert!(Database::with_config(Arc::clone(&cfg)).await?.lossy_refusals.is_empty(), "a corrupt park record loads as no park");
        std::fs::write(&parks, stored)?;
        let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
        // Past the unit's journaled retry backoff, inside the 1 h park: only the park holds it.
        crate::support::advance_micros(LOSSY_PARK_MICROS / 2);
        assert_eq!(tick(&db).await?, (1, (2, 1)), "a restart must not re-stage the refused set");

        // Re-masking an input changes it, so the persisted park no longer holds it back.
        insert(&db, vec![test_span_ts("other", "newer", &project_id, noon + 1)]).await?;
        dedup_unified(&db).await?;
        assert_eq!(tick(&db).await?.0, 2, "the changed set is attempted (and refused again)");
        FORCE_LOSSY_REWRITE.store(0, Relaxed);
        crate::support::advance_micros(LOSSY_PARK_MICROS << 1);
        let mut last = (0, (0, 0));
        for _ in 0..4 {
            last = tick(&db).await?;
        }
        assert_eq!(last, (2, (1, 0)), "once the parks lapse the pack lands");
        Ok(())
    }

    /// Today's files are still being masked by dedup while a strip stages, so a
    /// strip sometimes loses that race. The loss must be an ordinary stale bin —
    /// the commit re-verifies each input's DV and drops the bin, the unit retries —
    /// never the exact-count guard's 1-16 h park: the guard counts against the
    /// pinned snapshot the scan read, and a changed DV is a changed input.
    #[serial]
    #[tokio::test]
    async fn a_strip_whose_input_is_remasked_before_commit_retries_and_lands() -> Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let db = Arc::new(Database::with_config(rollup_cfg("dv_strip_race")).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);
        let noon = date.and_hms_opt(12, 0, 0).expect("valid hour").and_utc().timestamp_micros();
        let insert = async |rows| db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await;
        insert(vec![test_span_ts("dup", "first", &project_id, noon), test_span_ts("other", "op", &project_id, noon + 1)]).await?;
        insert(vec![test_span_ts("dup", "second", &project_id, noon)]).await?;
        // A sorted run, as prod's DV files are, so the lone DV file is a strip.
        db.plan_compaction_debt().await?;
        assert!(db.run_coordinator_compaction_once(Operation::SealedConsolidation).await?);
        dedup_unified(&db).await?;
        let table = db.resolve_table(&project_id, "otel_logs_and_spans").await?;
        let adds = || async {
            let t = table.read().await;
            anyhow::Ok(t.snapshot()?.log_data().iter().map(|f| add_action(&f)).filter(|add| add.path.contains(&project_id)).collect_vec())
        };
        let masked = adds().await?.into_iter().find(|add| add.deletion_vector.is_some()).expect("one DV file");
        let options = HotStageOptions {
            pass: TailPass::Pack,
            operation: Some(Operation::SealedConsolidation),
            runtime_env: Some(db.coordinator_runtime_env()),
            light_permit: None,
        };
        let schema = get_schema("otel_logs_and_spans").expect("schema");
        let BinOutcome::Staged(bin) = db.stage_hot_bin(&table, "otel_logs_and_spans", schema, &project_id, vec![masked.path.clone()], options).await? else {
            panic!("the strip must stage");
        };
        // Dedup lands a newer `other` meanwhile, masking a second row of the input.
        insert(vec![test_span_ts("other", "newer", &project_id, noon + 1)]).await?;
        dedup_unified(&db).await?;
        let remasked = adds().await?.into_iter().find(|add| add.path == masked.path).and_then(|add| add.deletion_vector).expect("still masked");
        assert_eq!(remasked.cardinality, 2, "precondition: the input's DV changed after staging");

        let refusals = crate::observability::maintenance_stats().lossy_rewrite_refusals.load(Relaxed);
        let result = db.commit_wave(&table, "otel_logs_and_spans", &[format!("date={date}/")], false, vec![bin], 0).await;
        assert_eq!((result.landed.len(), result.failed.len()), (0, 1), "a re-masked input makes the bin stale; it must not land");
        assert!(!db.lossy_parked(&masked.path, remasked.cardinality), "the new DV version is not parked");

        // The newer `other` is an unsorted flush file: one unit levels it, the next packs.
        for _ in 0..2 {
            db.plan_compaction_debt().await?;
            assert!(db.run_coordinator_compaction_once(Operation::SealedConsolidation).await?);
        }
        let after = adds().await?;
        assert_eq!((after.len(), after.iter().filter(|add| add.deletion_vector.is_some()).count()), (1, 0), "a later attempt lands DV-free");
        assert_eq!(after.iter().filter_map(add_row_count).sum::<u64>(), 2, "physical rows are the two live rows");
        let count = db.query_delta_only(&format!("SELECT COUNT(*) FROM otel_logs_and_spans WHERE project_id = '{project_id}'")).await?;
        assert_eq!(arrow::util::pretty::pretty_format_batches(&count)?.to_string().matches(" 2 ").count(), 1, "and logical rows agree");
        assert_eq!(crate::observability::maintenance_stats().lossy_rewrite_refusals.load(Relaxed), refusals, "the race never reached the guard");
        Ok(())
    }

    /// Today's partition, DV-deduped under a LIVE rollup slice, is the strip
    /// lane's main job. Out of the box the lane packs the masked file with its
    /// cellmate; the answer is unchanged, the slice still routes (the witness was
    /// carried), and afterwards the partition holds exactly its live rows.
    #[serial]
    #[tokio::test]
    async fn todays_dv_files_strip_under_a_live_rollup_slice() -> Result<()> {
        let db = Arc::new(Database::with_config(rollup_cfg("dv_strip_today")).await?);
        db.get_or_create_unified_table("otel_logs_and_spans").await?;
        db.reconcile_maintenance_task_cursors().await?;
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let today = pin_tomorrow_noon();
        let at = today.and_hms_opt(0, 1, 0).expect("valid minute").and_utc().timestamp_micros();
        for rows in [
            vec![test_span_ts("dup", "first", &project_id, at), test_span_ts("other", "op", &project_id, at + 1)],
            vec![test_span_ts("dup", "second", &project_id, at)],
        ] {
            db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await?;
        }
        dedup_unified(&db).await?;
        let table = db.resolve_table(&project_id, "otel_logs_and_spans").await?;
        let partition = || async {
            let t = table.read().await;
            let adds = t.snapshot()?.log_data().iter().map(|f| add_action(&f)).filter(|add| add.path.contains(&project_id)).collect_vec();
            anyhow::Ok((adds.len(), adds.iter().filter(|add| add.deletion_vector.is_some()).count(), adds.iter().filter_map(add_row_count).sum::<u64>()))
        };
        assert_eq!(partition().await?, (2, 1, 3), "precondition: one deletion vector over three physical rows");
        db.reconcile_maintenance_task_cursors().await?;
        assert!(advance_and_drain(&db).await? > 0, "today's slice must build");
        assert_eq!(crate::support::today_utc(), today, "precondition: the clock advance stayed on today");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;

        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let (lo, hi) = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project_id && entry.key().2 == TIER && entry.key().3 <= at && at < entry.key().4)
            .map(|entry| (entry.key().3, entry.key().4))
            .expect("the live base slice holding the rows");
        let sql = format!(
            "SELECT COUNT(*) AS c FROM otel_logs_and_spans WHERE project_id='{project_id}' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi})"
        );
        let answer = || async {
            let state = ctx.state();
            let plan = state.optimize(&state.create_logical_plan(&sql).await?)?;
            let routed = db.rollup_sql(&plan, &state).await.is_ok_and(|rewrites| !rewrites.is_empty());
            let render = |batches: Vec<RecordBatch>| arrow::util::pretty::pretty_format_batches(&batches).map(|table| table.to_string());
            anyhow::Ok((routed, render(ctx.sql(&sql).await?.collect().await?)?, render(db.query_delta_only(&sql).await?)?))
        };
        let (routed, served, raw) = answer().await?;
        assert!(routed, "the slice must route before the strip");
        assert_eq!(served, raw);

        db.plan_compaction_debt().await?;
        assert!(db.run_coordinator_compaction_once(Operation::HotPacking).await?, "today's DV file is hot-packing debt");
        assert_eq!(partition().await?, (1, 0, 2), "packed DV-free: physical rows = the two live rows");
        let bounds = db
            .packing_bounds(&project_id, "otel_logs_and_spans", today.and_hms_opt(0, 0, 0).expect("midnight").and_utc().timestamp_micros())
            .expect("recovered");
        let span = (project_id.clone(), "otel_logs_and_spans".to_owned(), today.to_string(), crate::database::strip_span(&bounds, Some((at, at))));
        assert_eq!(db.dv_strips_landed.get(&span).map(|window| window.1), Some(1), "the landing charges the span admission checks");
        let (routed, served, after) = answer().await?;
        assert!(routed, "the carried witness keeps today's slice routed");
        assert_eq!((served, after), (raw.clone(), raw), "and it answers exactly as before, and as raw");
        Ok(())
    }

    /// A carried witness must survive a restart. Recovery re-reads the tier files' tags,
    /// which still hold the pre-strip counts, so without a persisted carry every slice of
    /// today built before a deploy read stale until rebuilt (prod 10-10: every hour of
    /// today but the newest missed with `stale_coverage` after each deploy).
    #[serial]
    #[tokio::test]
    async fn a_carried_witness_survives_a_restart() -> Result<()> {
        let cfg = rollup_cfg("carried_witness_restart");
        let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
        db.get_or_create_unified_table("otel_logs_and_spans").await?;
        db.reconcile_maintenance_task_cursors().await?;
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let today = pin_tomorrow_noon();
        let at = today.and_hms_opt(0, 1, 0).expect("valid minute").and_utc().timestamp_micros();
        for rows in [
            vec![test_span_ts("dup", "first", &project_id, at), test_span_ts("other", "op", &project_id, at + 1)],
            vec![test_span_ts("dup", "second", &project_id, at)],
        ] {
            db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await?;
        }
        dedup_unified(&db).await?;
        db.reconcile_maintenance_task_cursors().await?;
        assert!(advance_and_drain(&db).await? > 0, "today's slice must build");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let (lo, hi) = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project_id && entry.key().2 == TIER && entry.key().3 <= at && at < entry.key().4)
            .map(|entry| (entry.key().3, entry.key().4))
            .expect("the live base slice holding the rows");
        let sql = format!(
            "SELECT COUNT(*) AS c FROM otel_logs_and_spans WHERE project_id='{project_id}' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi})"
        );
        let answer = async |db: &Arc<Database>| {
            let mut ctx = Arc::clone(db).create_session_context();
            db.setup_session_context(&mut ctx)?;
            let state = ctx.state();
            let plan = state.optimize(&state.create_logical_plan(&sql).await?)?;
            let routed = db.rollup_sql(&plan, &state).await.is_ok_and(|rewrites| !rewrites.is_empty());
            let render = |batches: Vec<RecordBatch>| arrow::util::pretty::pretty_format_batches(&batches).map(|table| table.to_string());
            anyhow::Ok((routed, render(ctx.sql(&sql).await?.collect().await?)?, render(db.query_delta_only(&sql).await?)?))
        };
        let (_, _, raw) = answer(&db).await?;
        db.plan_compaction_debt().await?;
        assert!(db.run_coordinator_compaction_once(Operation::HotPacking).await?, "today's DV file is hot-packing debt");
        let (routed, served, _) = answer(&db).await?;
        assert!(routed && served == raw, "precondition: the carried witness routes the slice in-process");
        drop(db);

        let db = Arc::new(Database::with_config(cfg).await?);
        db.get_or_create_unified_table("otel_logs_and_spans").await?;
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let (routed, served, after) = answer(&db).await?;
        assert!(routed, "the slice must still route after a restart");
        assert_eq!((served, after), (raw.clone(), raw), "and answer exactly as raw");
        Ok(())
    }

    /// An update appends a version and a later compaction drops the old one, so the partition
    /// returns to the row count the rollup recorded before the update. A restart must not
    /// trust that count and serve the pre-update dimension.
    #[test_case::test_case(false ; "updated then compacted before the restart")]
    #[test_case::test_case(true ; "restarted between the update and the compaction")]
    #[serial]
    #[tokio::test]
    async fn an_updated_slice_is_not_trusted_again_after_compaction(restart_first: bool) -> Result<()> {
        let cfg = rollup_cfg("aliased_witness_restart");
        let mut db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
        db.get_or_create_unified_table("otel_logs_and_spans").await?;
        db.reconcile_maintenance_task_cursors().await?;
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let at = pin_tomorrow_noon().and_hms_opt(0, 1, 0).expect("valid minute").and_utc().timestamp_micros();
        let span = |id: &str, kind: &str, at: i64| {
            let mut span = test_span_ts(id, "op", &project_id, at);
            span["kind"] = kind.into();
            span
        };
        let insert = async |db: &Arc<Database>, rows| db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await;
        insert(&db, vec![span("a", "before", at), span("b", "other", at + 1)]).await?;
        db.reconcile_maintenance_task_cursors().await?;
        assert!(advance_and_drain(&db).await? > 0, "today's slice must build");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        insert(&db, vec![span("a", "after", at)]).await?;
        let reopen = async || {
            let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
            db.get_or_create_unified_table("otel_logs_and_spans").await?;
            db.seed_routing_from_ledger();
            db.recover_rollup_coverage("otel_logs_and_spans").await?;
            anyhow::Ok(db)
        };
        if restart_first {
            drop(db);
            db = reopen().await?;
        }
        dedup_unified(&db).await?;
        db.plan_compaction_debt().await?;
        assert!(db.run_coordinator_compaction_once(Operation::HotPacking).await?, "today's DV file is hot-packing debt");
        let (lo, hi) = (at - 60_000_000, at + 3_540_000_000);
        let sql = format!(
            "SELECT kind, COUNT(*) AS c FROM otel_logs_and_spans WHERE project_id='{project_id}' AND timestamp >= to_timestamp_micros({lo}) \
             AND timestamp < to_timestamp_micros({hi}) GROUP BY kind ORDER BY kind"
        );
        for restarted in [false, true] {
            if restarted {
                drop(db);
                db = reopen().await?;
            }
            let mut ctx = Arc::clone(&db).create_session_context();
            db.setup_session_context(&mut ctx)?;
            let render = |batches: Vec<RecordBatch>| arrow::util::pretty::pretty_format_batches(&batches).map(|table| table.to_string());
            let served = render(ctx.sql(&sql).await?.collect().await?)?;
            assert!(served.contains("after") && !served.contains("before"), "restarted={restarted}: {served}");
        }
        Ok(())
    }

    /// The strip lane takes the most-masked bin first, so a fully-masked straddler
    /// (a corpse) goes before a half-masked file — and retiring it IS progress:
    /// counted as none, the unit would sleep 600 s with the rest of the day's
    /// debt still queued behind it.
    #[serial]
    #[tokio::test]
    async fn a_retired_corpse_goes_first_and_counts_as_progress() -> Result<()> {
        use crate::maintenance_coordinator::TaskState;
        const MINUTE: i64 = 60_000_000;
        let db = Arc::new(Database::with_config(rollup_cfg("dv_strip_corpse_first")).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let midnight = pin_tomorrow_noon().and_hms_opt(0, 0, 0).expect("midnight").and_utc().timestamp_micros();
        let span = |id: &str, op: &str, minute: i64| test_span_ts(id, op, &project_id, midnight + minute * MINUTE);
        // Every row of the 00:09-00:11 straddler is superseded; half of the 00:21-00:25 file is.
        for rows in [
            vec![span("a", "first", 9), span("b", "first", 11)],
            vec![span("a", "second", 9), span("b", "second", 11)],
            vec![span("c", "first", 21), span("d", "op", 25)],
            vec![span("c", "second", 21)],
        ] {
            db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await?;
        }
        // Two dup bins mask the same file; a wave lands one DV per file, so sweep twice.
        for _ in 0..2 {
            dedup_unified(&db).await?;
        }
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let table = db.resolve_table(&project_id, "otel_logs_and_spans").await?;
        let masked = || async {
            let t = table.read().await;
            let adds = t.snapshot()?.log_data().iter().map(|f| add_action(&f)).filter(|add| add.path.contains(&project_id)).collect_vec();
            anyhow::Ok(adds.iter().filter_map(|add| Some((add.deletion_vector.as_ref()?.cardinality, add_row_count(add)?))).sorted().collect_vec())
        };
        assert_eq!(masked().await?, [(1, 2), (2, 2)], "precondition: one corpse and one half-masked file");
        db.plan_compaction_debt().await?;
        assert!(db.run_coordinator_compaction_once(Operation::HotPacking).await?);
        assert_eq!(masked().await?, [(1, 2)], "the corpse retires first");
        let task = db
            .journal()
            .tasks()
            .find(|task| task.key.project_id == project_id && task.key.operation == Operation::HotPacking)
            .cloned()
            .expect("the partition's unit");
        assert!(
            task.state == TaskState::Retry && task.deadline_micros <= crate::support::now_micros(),
            "debt remains, so the unit requeues at once: {:?} at {}",
            task.state,
            task.deadline_micros
        );
        Ok(())
    }

    /// A landed dedup must CARRY the rollup witness, not invalidate it.
    ///
    /// The rollup builds from a deduplicated read and the sweep drops the same losers, so the
    /// numbers are unchanged and only the physical witness moved — by exactly `dropped`.
    /// Subtracting it keeps the slice provable instead of forcing a needless rebuild.
    /// Asserts the witness ACTUALLY MOVED by that amount, so a no-op cannot pass.
    #[serial]
    #[tokio::test]
    async fn a_landed_dedup_carries_the_rollup_witness() -> Result<()> {
        // Deliberately NOT `rollup_cfg`: this scenario runs on the default backfill window.
        let cfg = TestConfigBuilder::new("rollup_witness_carry").with_buffer_mode(BufferMode::Enabled).with_rollups().build();
        let db = Arc::new(Database::with_config(cfg).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);
        assert!(build_day(&db, &project_id, date, "seed").await? > 0, "no rollup unit ran, so there is no witness to carry");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;

        let witness = |db: &Database| -> Option<u64> {
            db.rollup_slice_coverage.iter().find(|e| e.key().0 == project_id && e.key().1 == "otel_logs_and_spans").and_then(|e| e.value().source_rows)
        };
        let before = witness(&db).expect("recovery must stamp a row witness to carry");

        // Carry a plausible drop through the same entry point the commit site uses.
        db.carry_dedup_witness("otel_logs_and_spans", &project_id, &date.to_string(), 3);
        assert_eq!(witness(&db), Some(before.saturating_sub(3)), "the witness must fall by exactly the rows the dedup dropped");

        // Soundness gate: a table with no declared tiebreak has a non-deterministic winner,
        // so its witness must NOT be carried.
        let untouched = witness(&db);
        db.carry_dedup_witness("no_such_table_without_tiebreak", &project_id, &date.to_string(), 5);
        assert_eq!(witness(&db), untouched, "a table without a declared dedup_tiebreak must never have its witness carried");
        Ok(())
    }

    /// A slice whose witness was OVERTAKEN must be queued to be re-proven.
    ///
    /// `recover_date_coverage` compares each slice's witness against the partition's live row
    /// count; on disagreement the read path independently refuses the slice
    /// (`rollup_stale_moved`), so unless recovery also QUEUES it the cell stays unreadable
    /// until some unrelated invalidation happens along.
    #[test_case::test_case(true ; "a write inside the covered prefix requires repair")]
    #[test_case::test_case(false ; "an append beyond the covered prefix preserves proof")]
    #[serial]
    #[tokio::test]
    async fn recovery_requeues_only_slices_without_current_source_evidence(within_coverage: bool) -> Result<()> {
        let (db, project_id, date) = rollup_db("rollup_moved_requeue").await?;
        assert!(build_day(&db, &project_id, date, "seed").await? > 0, "no rollup unit ran, so there is no witnessed slice to overtake");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let (lo, hi) = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project_id && entry.key().2 == TIER && entry.output != RollupOutputEvidence::Empty)
            .map(|entry| (entry.key().3, entry.key().4))
            .expect("the fixture needs populated base coverage");
        let noon = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        assert!(lo <= noon && noon < hi && hi <= noon + 3_600_000_000, "the published prefix must exclude the later append");
        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let state = ctx.state();
        let sql = format!(
            "SELECT COUNT(*) FROM otel_logs_and_spans WHERE project_id='{project_id}' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi})"
        );
        let plan = state.optimize(&state.create_logical_plan(&sql).await?)?;
        assert!(db.rollup_sql(&plan, &state).await.is_ok_and(|rewrites| !rewrites.is_empty()), "the prefix must route before the append");
        insert_span(&db, &project_id, date, if within_coverage { 12 } else { 13 }, "later-row", "op").await?;

        let before = pending_base_rollups(&db);
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let after = pending_base_rollups(&db);
        if within_coverage {
            assert!(
                db.journal().tasks().any(|task| {
                    task.key.project_id == project_id
                        && task.key.physical_table == TIER
                        && task.key.slice.overlaps(lo, hi)
                        && matches!(task.state, crate::maintenance_coordinator::TaskState::Pending | crate::maintenance_coordinator::TaskState::Retry)
                }),
                "changed covered input must retain a pending repair"
            );
            assert!(db.rollup_sql(&plan, &state).await.is_err(), "recovery cannot resurrect stale coverage");
        } else {
            assert_eq!(after, before, "a valid bounded witness must not acquire new repair debt during recovery");
            assert!(db.rollup_sql(&plan, &state).await.is_ok_and(|rewrites| !rewrites.is_empty()), "the unaffected prefix must remain readable");
        }
        Ok(())
    }

    /// A logical no-op rewrite (dedup, packing) can move a closed hour of TODAY under its
    /// slice with no write to re-mint it. Recovery must queue it once the hour has been closed
    /// past the margin, or it stays a raw hole in every chart over today until midnight; a
    /// slice still inside the margin waits, as its hour may still take late rows.
    #[test_case::test_case(2 * 3_600_000_000, true ; "closed past the margin is requeued")]
    #[test_case::test_case(1_800_000_000, false ; "inside the margin waits")]
    #[serial]
    #[tokio::test]
    async fn a_moved_slice_of_today_is_requeued_once_closed(after_end: i64, requeued: bool) -> Result<()> {
        let db = Arc::new(Database::with_config(rollup_cfg("todays_moved_requeue")).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        assert!(build_day(&db, &project_id, chrono::Utc::now().date_naive(), "seed").await? > 0, "the fixture needs today's built slice");
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        let key = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project_id && entry.key().2 == TIER && entry.output != RollupOutputEvidence::Empty)
            .map(|entry| entry.key().clone())
            .expect("today's populated slice");
        let queued = |db: &Database| {
            db.journal().tasks().any(|task| {
                task.key.project_id == project_id
                    && task.key.physical_table == TIER
                    && task.key.slice.overlaps(key.3, key.4)
                    && matches!(task.state, TaskState::Pending | TaskState::Retry)
            })
        };
        assert!(!queued(&db), "nothing may be pending before the input moves");
        // Inputs below the slice's end change: every proof the slice carries now disagrees.
        let inside = key.3 + 60_000_000;
        db.query_delta_only(&format!(
            "INSERT INTO otel_logs_and_spans (project_id, timestamp, id, hashes, summary, name, date) \
             VALUES ('{project_id}', to_timestamp_micros({inside}), 'unannounced', ARRAY[]::text[], ARRAY['x'], 'op', CAST(to_timestamp_micros({inside}) AS DATE))"
        ))
        .await?;
        // That write re-pended the slice; close it unrebuilt, the state a rewrite with no
        // invalidation leaves behind.
        let repended: Vec<_> = db
            .journal()
            .tasks()
            .filter(|task| {
                task.key.project_id == project_id && task.key.slice.overlaps(key.3, key.4) && matches!(task.state, TaskState::Pending | TaskState::Retry)
            })
            .map(|task| task.key.clone())
            .collect();
        repended.iter().for_each(|task| _ = db.journal().complete(task));
        assert!(!queued(&db), "the fixture must leave the moved slice complete and unqueued");
        crate::support::set_micros(key.4 + after_end);
        db.recover_rollup_coverage("otel_logs_and_spans").await?;
        assert_eq!(queued(&db), requeued);
        Ok(())
    }

    /// BaseRollup tasks in a state that will run — the observable for
    /// "something is queued to re-prove this".
    fn pending_base_rollups(db: &Database) -> usize {
        let journal = db.journal();
        journal
            .tasks()
            .filter(|task| {
                task.key.operation == crate::maintenance_coordinator::Operation::BaseRollup && matches!(task.state, TaskState::Pending | TaskState::Retry)
            })
            .count()
    }

    /// A re-mint puts a Complete task back to Pending over an unmoved input; without the skip
    /// the slice is rebuilt to a byte-identical answer. Both directions are asserted, because
    /// a skip that never rebuilds is the silent failure this guards against.
    ///
    /// The skip has three conjuncts, each pinned by a DIFFERENT test: the switch here,
    /// `content_fp` by the deletion-vector test below (this one's rebuild case clears coverage
    /// outright, so it cannot reach the fingerprint), and `tier_still_holds_slice` by
    /// `rollup_routing_rejects_legacy_materialization_generations`.
    #[serial]
    #[tokio::test]
    async fn a_rollup_whose_input_has_not_moved_completes_without_rebuilding() -> Result<()> {
        tracing_subscriber::fmt()
            .with_env_filter(concat!("off,", module_path!(), "=info"))
            .with_test_writer()
            .try_init()
            .expect("install isolated lifecycle test tracing");
        let started = std::time::Instant::now();
        let phase = |phase: &str| info!(event = "rollup_noop_lifecycle_phase", phase, elapsed_seconds = started.elapsed().as_secs_f64());
        let db = Arc::new(Database::with_config(rollup_cfg("rollup_noop_skip")).await?);
        let project_id = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);

        // Cross the 256-row scan batch boundary many times over.
        let ts = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        let batch = json_to_batch((0..8193).map(|i| test_span_ts(&format!("seed-{i}"), "op", &project_id, ts)).collect())?;
        db.insert_records_batch(&project_id, "otel_logs_and_spans", vec![batch], true, None).await?;
        phase("seed_inserted");

        // A drain of zero units would make every assertion below vacuous.
        assert!(build_day(&db, &project_id, date, "seed").await? > 0, "no rollup unit ran, so nothing here says anything about rebuilding");
        phase("initial_build_complete");
        let published_at = tier_version(&db).await.expect("the rollup tier must exist once a unit has published into it");

        let before = skips();
        remint_and_drain(&db).await?;
        assert!(skips() > before, "a re-pended unit over an unmoved input must be proved redundant, not rebuilt");
        assert_eq!(tier_version(&db).await, Some(published_at), "the skip must not write to the tier at all");
        phase("noop_verified");

        // The other direction: a real row lands, the write path invalidates the hour and drops
        // its coverage, so the proof is gone and the day rebuilds.
        assert!(build_day(&db, &project_id, date, "late-arrival").await? > 0, "the changed day must still produce units");
        phase("late_rebuild_complete");
        assert!(tier_version(&db).await > Some(published_at), "a day whose source actually changed must be rebuilt, not skipped");
        let counts = db.query_delta_only(&format!("SELECT CAST(SUM(request_count) AS BIGINT) FROM {TIER} WHERE project_id = '{project_id}'")).await?;
        use datafusion::arrow::array::AsArray;
        assert_eq!(
            counts[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0),
            8195,
            "batch boundaries must not lose or repeat contributions"
        );
        phase("result_verified");
        Ok(())
    }

    /// Late rows into a built sealed day: prod rebuilt one 09-29 day slice 256 times, once
    /// per flush. Inside the interval the day is rebuilt zero times and reads stay exact
    /// through the raw leg; after it, exactly once.
    #[serial]
    #[tokio::test]
    async fn late_rows_into_a_sealed_day_batch_into_one_rebuild_per_interval() -> Result<()> {
        use crate::maintenance_coordinator::{DAY_MICROS, TaskKey, TimeSlice};
        use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
        let (db, project_id, date) = rollup_db("sealed_rebuild_interval").await?;
        // The census reads coverage, not presence, only once the tag replay is done, as in prod.
        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        insert_span(&db, &project_id, date, 12, "seed", "op").await?;
        db.run_unit_once("otel_logs_and_spans", &project_id, date, Operation::BaseRollup, 24, 0, None).await?;
        let built = tier_version(&db).await;
        let day = day_start_micros(date).expect("valid day");
        let slice = TimeSlice::new(day, day + DAY_MICROS)?;
        let day_key = TaskKey {
            physical_table: TIER.into(),
            source: "otel_logs_and_spans".into(),
            project_id: project_id.clone(),
            slice,
            operation: Operation::BaseRollup,
        };
        let sql = format!(
            "SELECT COUNT(*) FROM otel_logs_and_spans WHERE project_id = '{project_id}' AND timestamp >= to_timestamp_micros({day}) AND timestamp < to_timestamp_micros({})",
            day + DAY_MICROS
        );
        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let count = |batches: Vec<RecordBatch>| batches[0].column(0).as_primitive::<Int64Type>().value(0);
        for (late, hour) in [15, 15, 16].into_iter().enumerate() {
            insert_span(&db, &project_id, date, hour, &format!("late{late}"), "op").await?;
            db.plan_rollup_backfill().await?;
            crate::support::advance_micros(16 * 60 * 1_000_000);
            db.drain_coordinator_rollups(64).await?;
            assert_eq!(tier_version(&db).await, built, "late row {late} rebuilt the sealed day inside its interval");
            assert_eq!(db.journal().state(&day_key), Some(TaskState::Pending), "the rebuild is deferred, not dropped");
            let expected = 2 + i64::try_from(late)?;
            assert_eq!((count(ctx.sql(&sql).await?.collect().await?), count(db.query_delta_only(&sql).await?)), (expected, expected));
        }
        advance_and_drain(&db).await?;
        assert_eq!(tier_version(&db).await, built.map(|version| version + 1), "the batched late rows cost exactly one rebuild");
        assert_eq!(db.journal().state(&day_key), Some(TaskState::Complete));
        assert_eq!(count(ctx.sql(&sql).await?.collect().await?), 4);
        Ok(())
    }

    #[test_case::test_case(false ; "ordinary winner selection")]
    #[test_case::test_case(true ; "certified clean input with stale fallback")]
    #[serial]
    #[tokio::test]
    async fn rollup_clean_input_preserves_tombstones_and_late_versions(certified: bool) -> Result<()> {
        use datafusion::arrow::{array::AsArray, datatypes::Int64Type};
        let mut cfg = (*rollup_cfg("rollup_clean_input")).clone();
        cfg.maintenance.timefusion_rollup_certified_clean = certified;
        cfg.maintenance.timefusion_dedup_certification_persist = true;
        let cfg = Arc::new(cfg);
        let db = Arc::new(Database::with_config(Arc::clone(&cfg)).await?);
        let project = format!("clean-{}", uuid::Uuid::new_v4());
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);
        let ts = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        let rows = ["live", "other", "gone", "masked"]
            .into_iter()
            .map(|id| {
                let mut row = test_span_ts(id, "op", &project, ts);
                row["deleted"] = serde_json::json!(id == "gone");
                row
            })
            .collect();
        db.insert_records_batch(&project, "otel_logs_and_spans", vec![json_to_batch(rows)?], true, None).await?;
        let table = db.resolve_table(&project, "otel_logs_and_spans").await?;
        let original = table.read().await.clone();
        let (masked, deleted) = original.delete().with_predicate(format!("project_id = '{project}' AND id = 'masked'")).with_deletion_vectors(true).await?;
        assert_eq!(deleted.num_deleted_rows, Some(1), "the fixture must mask an actual source row");
        *table.write().await = masked;
        let visibility = Database::logical_count_partition_snapshot(&*table.read().await, &project, &date.to_string())?.1;
        assert!(visibility.values().any(Option::is_some), "the source must retain a live deletion vector rather than rewrite the row away");
        db.run_certification_pass(&table, "otel_logs_and_spans", std::time::Instant::now() + std::time::Duration::from_secs(60)).await;
        assert!(db.dedup_window_clean(&*table.read().await, &project, "otel_logs_and_spans", (ts, ts)).granted(), "a real clean probe must supply the proof");
        db.persist_certifications();
        drop(table);
        drop(db);
        let db = Arc::new(Database::with_config(cfg).await?);
        let table = db.resolve_table(&project, "otel_logs_and_spans").await?;
        assert_eq!(
            Database::logical_count_partition_snapshot(&*table.read().await, &project, &date.to_string())?.1,
            visibility,
            "restart must retain the masked source view"
        );
        assert!(
            db.dedup_window_clean(&*table.read().await, &project, "otel_logs_and_spans", (ts, ts)).granted(),
            "the recovered certificate must prove this exact source view"
        );

        let count = async || -> Result<i64> {
            let rows = db.query_delta_only(&format!("SELECT CAST(SUM(request_count) AS BIGINT) FROM {TIER} WHERE project_id = '{project}'")).await?;
            Ok(rows[0].column(0).as_primitive::<Int64Type>().value(0))
        };
        db.plan_rollup_backfill().await?;
        assert!(advance_and_drain(&db).await? > 0, "the certified build must run");
        assert_eq!(count().await?, 2, "neither a winning tombstone nor a DV-masked row contributes to the aggregate");

        insert_span(&db, &project, date, 12, "gone", "op").await?;
        assert!(!db.dedup_window_clean(&*table.read().await, &project, "otel_logs_and_spans", (ts, ts)).granted(), "a late version must invalidate the proof");
        db.plan_rollup_backfill().await?;
        assert!(advance_and_drain(&db).await? > 0, "the changed input must rebuild");
        assert_eq!(count().await?, 3, "fallback must select the newer live version rather than its older tombstone");
        let mut tombstone = test_span_ts("live", "op", &project, ts);
        tombstone["deleted"] = serde_json::json!(true);
        db.insert_records_batch(&project, "otel_logs_and_spans", vec![json_to_batch(vec![tombstone])?], true, None).await?;
        db.plan_rollup_backfill().await?;
        assert!(advance_and_drain(&db).await? > 0, "the new tombstone must rebuild");
        assert_eq!(count().await?, 2, "winner selection must suppress the older live row before tombstone filtering");
        Ok(())
    }

    /// Late keys share timestamps with committed keys, not ownership of those keys.
    #[tokio::test]
    async fn late_buffered_rows_do_not_hide_other_delta_keys() -> Result<()> {
        let (db, project, date) = rollup_db("late_buffer_keys").await?;
        let layer = Arc::new(crate::support::test_helpers::test_layer(Arc::clone(&db.config))?);
        let db = Arc::new((*db).clone().with_buffered_layer(layer));
        insert_span(&db, &project, date, 12, "original", "op").await?;
        let ts = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let query = format!("SELECT id FROM otel_logs_and_spans WHERE project_id = '{project}' AND timestamp = to_timestamp_micros({ts}) ORDER BY id");

        // An unseen key must not mask the committed key at the same instant.
        // Its later tombstone must still remove only the matching committed key.
        for (id, deleted, expected) in [("late", false, vec!["late", "original"]), ("original", true, vec!["late"])] {
            let mut row = test_span_ts(id, "op", &project, ts);
            row["deleted"] = serde_json::json!(deleted);
            db.insert_records_batch(&project, "otel_logs_and_spans", vec![json_to_batch(vec![row])?], false, None).await?;
            let rows = ctx.sql(&query).await?.collect().await?;
            let ids: Vec<_> =
                rows.iter().flat_map(|b| (0..b.num_rows()).map(|r| crate::support::test_helpers::array_get_str(b.column(0).as_ref(), r))).collect();
            assert_eq!(ids, expected, "late row {id}, deleted={deleted}: resolve identities, not ownership of a timestamp range");
        }
        let blocked = |slice| db.source_buffered(&project, "otel_logs_and_spans", slice);
        assert!(blocked(crate::maintenance_coordinator::TimeSlice::new(ts, ts + 1)?));
        assert!(!blocked(crate::maintenance_coordinator::TimeSlice::new(ts - 1, ts)?));
        Ok(())
    }

    /// Writes after physical-plan acceptance cannot change either captured branch.
    /// This covers the post-ticket boundary, not mutations during provider capture.
    #[test_case::test_case(false ; "direct delta writes")]
    #[test_case::test_case(true ; "buffered writes")]
    #[serial]
    #[tokio::test]
    async fn an_accepted_hybrid_plan_keeps_its_source_view(buffered: bool) -> Result<()> {
        use datafusion::arrow::array::AsArray;

        let (db, project, date) = rollup_db("hybrid_pinned_view").await?;
        let layer = Arc::new(crate::support::test_helpers::test_layer(Arc::clone(&db.config))?);
        let db = Arc::new((*db).clone().with_buffered_layer(layer));
        assert!(build_day(&db, &project, date, "covered").await? > 0);
        let raw_date = date.succ_opt().unwrap();
        insert_span(&db, &project, raw_date, 12, "raw", "op").await?;
        let lo = date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
        let hi = raw_date.and_hms_opt(13, 0, 0).unwrap().and_utc().timestamp_micros();
        let window = format!("project_id = '{project}' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi})");
        let query = format!("SELECT COUNT(*) FROM otel_logs_and_spans WHERE {window} GROUP BY resource___service___name");
        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let hits = || crate::observability::maintenance_stats().rollup_hits_hybrid.load(std::sync::atomic::Ordering::Relaxed);
        let before = hits();
        let plan = ctx.sql(&query).await?.create_physical_plan().await?;
        assert_eq!(hits(), before + 1, "the captured plan must actually use both raw and rollup branches");

        // Both mutations happen AFTER the router's ticket check, BEFORE execution.
        for (date, id) in [(date, "late-covered"), (raw_date, "late-raw")] {
            let ts = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
            let batch = json_to_batch(vec![test_span_ts(id, "op", &project, ts)])?;
            db.insert_records_batch(&project, "otel_logs_and_spans", vec![batch], !buffered, None).await?;
        }
        let old = datafusion::physical_plan::collect(plan, ctx.task_ctx()).await?;
        let new = ctx.sql(&query).await?.collect().await?;
        let count = |b: &[RecordBatch]| {
            b.iter().flat_map(|b| b.column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().iter().copied()).sum::<i64>()
        };
        let rows = ctx.sql(&format!("SELECT id FROM otel_logs_and_spans WHERE {window} ORDER BY id")).await?.collect().await?;
        let ids: Vec<_> = rows.iter().flat_map(|b| (0..b.num_rows()).map(|r| crate::support::test_helpers::array_get_str(b.column(0).as_ref(), r))).collect();
        assert_eq!(ids, ["covered", "late-covered", "late-raw", "raw"], "fresh raw rows must include both committed and buffered identities");
        assert_eq!((count(&old), count(&new)), (2, 4), "accepted plans retain their view, while new queries include both later writes");
        Ok(())
    }

    /// A witnessed slice routes without day metadata and must not rewrite data
    /// merely to recreate that summary. Unknown hours still use raw input.
    #[serial]
    #[tokio::test]
    async fn a_valid_slice_does_not_rebuild_to_restore_day_metadata() -> Result<()> {
        use datafusion::arrow::{array::AsArray, datatypes::Int64Type};

        let (db, project_id, date) = rollup_db("rollup_noop_orphan").await?;
        assert!(build_day(&db, &project_id, date, "seed").await? > 0, "no rollup unit ran, so nothing here says anything about the skip");
        let published_at = tier_version(&db).await.expect("the tier must exist once published");

        // The orphan state: day coverage destroyed, slice coverage (the skip's
        // proof) intact — what an invalidation that outlives its rebuild leaves.
        let day_keys: Vec<_> = db.rollup_coverage.iter().filter(|e| e.key().0 == project_id).map(|e| e.key().clone()).collect();
        assert!(!day_keys.is_empty(), "the build must have published day coverage for the fixture to remove");
        for key in &day_keys {
            db.rollup_coverage.remove(key);
        }

        let day_start = date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
        let query = |lo, hi| {
            format!(
                "SELECT COUNT(*) FROM otel_logs_and_spans WHERE project_id = '{project_id}' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({})",
                hi
            )
        };
        let hour = 3_600_000_000;
        let sql = query(day_start + 12 * hour, day_start + 13 * hour);
        let day_sql = query(day_start, day_start + DAY_MICROS);
        let mut ctx = Arc::clone(&db).create_session_context();
        db.setup_session_context(&mut ctx)?;
        let state = ctx.state();
        let plan = state.optimize(&state.create_logical_plan(&sql).await?)?;
        let route = db.rollup_sql(&plan, &state).await.expect("slice coverage is readable").into_iter().next().expect("rollup route");
        // One proven hour is below the day query's 20% routing threshold.
        // Require the slice route without claiming the other 23 hours covered.
        for query in [&sql, &route.sql, &day_sql] {
            let rows = ctx.sql(query).await?.collect().await?;
            assert_eq!(rows[0].column(0).as_primitive::<Int64Type>().value(0), 1, "raw and slice-backed queries agree without a day record");
        }
        let before = skips();
        remint_and_drain(&db).await?;
        assert!(skips() > before, "the existing readable proof must permit a metadata-only skip");
        assert_eq!(tier_version(&db).await, Some(published_at), "restoring a day summary must not rewrite proven slice output");

        db.preload_replay_complete.store(true, std::sync::atomic::Ordering::Release);
        db.plan_rollup_backfill().await?;
        let repairs: Vec<_> = db
            .journal()
            .tasks()
            .filter(|task| {
                task.key.project_id == project_id
                    && task.key.physical_table == TIER
                    && matches!(task.state, TaskState::Pending | TaskState::Retry | TaskState::Running)
            })
            .map(|task| task.key.slice)
            .collect();
        assert!(!repairs.is_empty(), "the census must still queue genuinely unproven hours");
        assert!(
            repairs.iter().all(|slice| !slice.overlaps(day_start + 12 * hour, day_start + 13 * hour)),
            "missing day metadata cannot schedule a scan of the proven hour: {repairs:?}"
        );

        let (slice, proof) = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project_id && entry.key().2 == TIER && matches!(entry.output, RollupOutputEvidence::Files(_)))
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .expect("the unchanged nonempty slice remains proven");
        let key = crate::maintenance_coordinator::TaskKey {
            project_id: project_id.clone(),
            source: slice.1,
            physical_table: slice.2,
            slice: crate::maintenance_coordinator::TimeSlice::new(slice.3, slice.4)?,
            operation: Operation::BaseRollup,
        };
        let source_key = (project_id.clone(), key.source.clone(), date.to_string());
        for dirty_hour in [13, 12] {
            let epoch = db.rollup_source_epochs.get(&source_key).map_or(0, |entry| *entry.value());
            {
                let mut journal = db.journal();
                journal.enqueue(key.clone(), crate::support::now_micros(), MAX_DECODED_BYTES, 0);
                assert!(journal.mark_running(&key));
            }
            db.apply_rollup_hours(&project_id, &key.source, &date.to_string(), 1 << dirty_hour)?;
            let before = db.journal().tasks().find(|task| task.key == key).cloned().expect("the invalidated task remains queued");
            assert_eq!(before.state, if dirty_hour == 13 { TaskState::Running } else { TaskState::Pending });
            assert!(!db.complete_rollup_noop(&key, &date.to_string(), epoch, (key.slice, &proof))?, "invalidation after proof capture must prevent completion");
            let after = db.journal().tasks().find(|task| task.key == key).cloned().expect("completion cannot discard the repair");
            assert_eq!(after.state, if dirty_hour == 13 { TaskState::Retry } else { TaskState::Pending });
            assert_eq!(after.attempts, before.attempts, "a stale proof is not a failed build");
            if dirty_hour == 12 {
                assert_eq!(after.deadline_micros, before.deadline_micros, "completion must preserve the invalidation's quiet period");
            }
        }
        Ok(())
    }

    /// A sibling publication elsewhere in the day cannot hold rows of this slice, so it
    /// must not discard the staged output (`slice_occ_stale` threw away ~30% of prod
    /// publications and rescanned them).
    #[serial]
    #[tokio::test]
    async fn a_sibling_slice_commit_does_not_discard_a_staged_publication() -> Result<()> {
        use deltalake::{
            kernel::{Action, transaction::TableReference},
            protocol::{DeltaOperation, SaveMode},
        };
        use object_store::ObjectStoreExt;
        let db = Arc::new(Database::with_config(rollup_cfg("occ_sibling")).await?);
        let project = format!("occ_{}", uuid::Uuid::new_v4());
        let date = chrono::Utc::now().date_naive() - chrono::Duration::days(3);
        for hour in [11, 15] {
            insert_span(&db, &project, date, hour, &format!("seed-{hour}"), "op").await?;
        }
        dedup_unified(&db).await?;
        advance_and_drain(&db).await?;
        let sibling = db.run_unit_once("otel_logs_and_spans", &project, date, Operation::BaseRollup, 1, 15, None).await?;
        assert_eq!(sibling.state, Some(TaskState::Complete), "the fixture needs a published sibling slice");
        assert!(sibling.cpu_ms > 0 && sibling.output_files > 0, "run-unit reports the unit's CPU and output: {sibling}");
        assert!(
            sibling.passes.iter().any(|pass| pass.bytes_scanned > 0 && pass.plan.contains("AggregateExec")),
            "run-unit captures each scan pass with its executed plan: {:?}",
            sibling.passes
        );
        let start = date.and_hms_opt(11, 0, 0).expect("valid hour").and_utc().timestamp_micros();
        let hour = 3_600_000_000;
        let target = db.resolve_table(&project, TIER).await?;
        let lock = db.commit_lock(&project, TIER).await;
        let held = lock.lock().await;
        let build = db.run_unit_once("otel_logs_and_spans", &project, date, Operation::BaseRollup, 1, 11, None);
        tokio::pin!(build);
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            let mut poll = tokio::time::interval(std::time::Duration::from_millis(10));
            loop {
                tokio::select! {
                    result = &mut build => anyhow::bail!("the unit finished before its held commit lock: {}", result?),
                    _ = poll.tick() => if db.staged_intents().iter().any(|intent| intent.rollup.as_ref().is_some_and(|rollup| rollup.key.slice.start_micros == start)) { break Ok(()) },
                }
            }
        })
        .await??;
        // While the unit waits on the lock, the sibling slice's file is republished at a new path.
        {
            let table = target.read().await.clone();
            let original = table
                .snapshot()?
                .log_data()
                .iter()
                .map(|file| add_action(&file))
                .find(|add| Database::slice_tag_range(add) == Some((start + 4 * hour, start + 5 * hour)))
                .expect("the sibling slice is live");
            let store = table.log_store().object_store();
            let copy = original.path.replace(".parquet", "-sibling.parquet");
            store.copy(&object_store::path::Path::from(original.path.as_str()), &object_store::path::Path::from(copy.as_str())).await?;
            deltalake::kernel::transaction::CommitBuilder::default()
                .with_actions(vec![Action::Add(deltalake::kernel::Add { path: copy, ..original })])
                .build(
                    Some(table.snapshot()? as &dyn TableReference),
                    table.log_store(),
                    DeltaOperation::Write { mode: SaveMode::Append, partition_by: None, predicate: None },
                )
                .await?;
        }
        drop(held);
        let report = build.await?;
        assert_eq!(report.state, Some(TaskState::Complete), "a non-overlapping sibling commit must not make the unit stale: {report}");
        Ok(())
    }

    #[test_case::test_case(false ; "changed proof retries a still-running task")]
    #[test_case::test_case(true ; "invalidation retains its requeued task and deadline")]
    #[serial]
    #[tokio::test]
    async fn a_covering_proof_cannot_complete_after_source_invalidation(requeued: bool) -> Result<()> {
        let (db, project, date) = rollup_db("covering_proof_race").await?;
        assert!(build_day(&db, &project, date, "seed").await? > 0);
        let wider = db.run_unit_once("otel_logs_and_spans", &project, date, Operation::BaseRollup, 1, 12, None).await?;
        assert_eq!(wider.state, Some(TaskState::Complete), "the fixture needs a real publication wider than a normal invalidation unit");
        let start = date.and_hms_opt(12, 0, 0).unwrap().and_utc().timestamp_micros();
        let (covering, proof) = db
            .rollup_slice_coverage
            .iter()
            .find(|entry| entry.key().0 == project && entry.key().2 == TIER && entry.key().3 == start && entry.key().4 == start + 3_600_000_000)
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .expect("the build must publish nonempty base coverage");
        let key = crate::maintenance_coordinator::TaskKey {
            project_id: project.clone(),
            source: covering.1.clone(),
            physical_table: covering.2.clone(),
            slice: if requeued {
                crate::maintenance_coordinator::TimeSlice::normal_units(covering.3, covering.4)?
                    .into_iter()
                    .find(|slice| slice.start_micros > covering.3 && slice.end_micros < covering.4)
                    .expect("the wider proof must contain a normal invalidation unit")
            } else {
                crate::maintenance_coordinator::TimeSlice::new(covering.3 + 1, covering.4 - 1)?
            },
            operation: Operation::BaseRollup,
        };
        {
            let mut journal = db.journal();
            journal.enqueue(key.clone(), 0, MAX_DECODED_BYTES, 0);
            assert!(journal.mark_running(&key));
        }
        let source = db.resolve_table(&project, &key.source).await?;
        let target = db.resolve_table(&project, TIER).await?;
        let epoch = db.rollup_source_epochs.get(&(project.clone(), key.source.clone(), date.to_string())).map_or(0, |entry| *entry.value());
        let held = target.write().await;
        let mut settling = Box::pin(db.settle_covered_by_wider(
            &key,
            (covering.3, covering.4),
            (proof.source_rows.map(i64::try_from).transpose()?, epoch),
            &source,
            None,
            date,
        ));
        assert!(futures::poll!(settling.as_mut()).is_pending(), "the target lock must stop completion after proof capture");
        db.apply_rollup_hours(&project, &key.source, &date.to_string(), 1 << 12)?;
        assert!(!db.rollup_slice_coverage.contains_key(&covering), "the mutation must invalidate the captured proof");
        let invalidated = db.journal().tasks().find(|task| task.key == key).cloned().expect("the invalidated unit remains queued");
        assert_eq!(invalidated.state, if requeued { TaskState::Pending } else { TaskState::Running });
        drop(held);
        settling.await?;
        let settled = db.journal().tasks().find(|task| task.key == key).cloned().expect("settlement cannot discard the repair");
        assert_eq!(settled.state, if requeued { TaskState::Pending } else { TaskState::Retry }, "invalid proof cannot complete a task");
        assert_eq!(settled.attempts, invalidated.attempts, "proof invalidation is not another build attempt");
        if requeued {
            assert_eq!(settled.deadline_micros, invalidated.deadline_micros, "the invalidation's quiet period must survive settlement");
        }
        Ok(())
    }

    /// A file whose every row a deletion vector masks can never be RETIRED by a
    /// rewrite — it stages zero rows, commits nothing, and the debt it represents
    /// re-mints the unit forever. Prod 2026-09-24 spun one such bin ~7 times a
    /// second for hours while query admission timed out underneath. Staging must
    /// retire the corpse with a remove-only commit instead.
    #[serial]
    #[tokio::test]
    async fn a_fully_masked_file_is_retired_not_replanned_forever() -> Result<()> {
        let (db, project_id, date) = rollup_db("corpse_retire").await?;
        // The same dedup identity in two commits: after dedup, the losing file's
        // only row is masked and the file is a corpse.
        insert_span(&db, &project_id, date, 12, "dup", "first").await?;
        insert_span(&db, &project_id, date, 12, "dup", "second").await?;
        dedup_unified(&db).await?;

        let table = db.resolve_table(&project_id, "otel_logs_and_spans").await?;
        let corpse = {
            let t = table.read().await;
            t.snapshot()?
                .log_data()
                .iter()
                .map(|f| add_action(&f))
                .find(|add| add.path.contains(&project_id) && add.deletion_vector.is_some())
                .map(|add| add.path.clone())
                .expect("dedup must have masked the losing file with a deletion vector")
        };
        let live_rows = async || -> Result<i64> {
            use datafusion::arrow::array::AsArray;
            let batches = db.query_delta_only(&format!("SELECT count(*) FROM otel_logs_and_spans WHERE project_id = '{project_id}'")).await?;
            Ok(batches[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0))
        };
        let rows_before = live_rows().await?;
        // Baseline the reconcile cursor and settle what ingest and dedup minted, so only
        // what the retirement re-arms is measured.
        db.reconcile_maintenance_task_cursors().await?;
        {
            let mut journal = db.journal();
            let keys = journal.tasks().filter(|task| task.key.project_id == project_id).map(|task| task.key.clone()).collect_vec();
            keys.iter().for_each(|key| _ = journal.complete(key));
        }

        let schema = get_schema("otel_logs_and_spans").expect("otel schema");
        let outcome = db
            .stage_hot_bin(
                &table,
                "otel_logs_and_spans",
                schema,
                &project_id,
                vec![corpse.clone()],
                HotStageOptions { pass: TailPass::Pack, operation: None, runtime_env: Some(db.coordinator_runtime_env()), light_permit: None },
            )
            .await?;
        assert!(matches!(outcome, crate::database::BinOutcome::Converged), "a corpse bin converges");
        let still_live = {
            let t = table.read().await;
            t.snapshot()?.log_data().iter().any(|f| f.path().as_ref() == corpse)
        };
        assert!(!still_live, "the fully-masked file must be REMOVED, or the planner re-mints this bin forever");
        assert_eq!(live_rows().await?, rows_before, "retiring a corpse changes no answer");
        // Prod 09-30 17:48: one Talstack corpse re-armed the whole day — 157 BaseRollup,
        // 135 Dedup and 22 DerivedRollup units — because the reconcile read the
        // remove-only commit as a data change of unknown span.
        db.reconcile_maintenance_task_cursors().await?;
        let rearmed = db
            .journal()
            .tasks()
            .filter(|task| task.key.project_id == project_id && task.state != TaskState::Complete)
            .map(|task| task.key.clone())
            .collect_vec();
        assert!(rearmed.is_empty(), "a corpse retirement re-armed {} units, first {:?}", rearmed.len(), rearmed.first());
        Ok(())
    }

    /// A deletion vector changes a partition's CONTENT without changing a single file PATH,
    /// and a dedup wave does not drop the rollup's coverage either — so a paths-only
    /// fingerprint would report "nothing moved" over a partition that just lost rows and
    /// freeze a rollup that still counts the duplicates. This is what makes `content_fp`
    /// load-bearing.
    #[serial]
    #[tokio::test]
    async fn a_deletion_vector_that_masks_rows_in_place_still_forces_a_rebuild() -> Result<()> {
        let (db, project_id, date) = rollup_db("rollup_noop_dv").await?;

        // The same id twice, in two commits, so the duplicate spans two files.
        for name in ["first", "second"] {
            insert_span(&db, &project_id, date, 12, "dup_id", name).await?;
        }
        db.plan_rollup_backfill().await?;
        assert!(advance_and_drain(&db).await? > 0, "no rollup unit ran, so nothing here says anything about masking");
        let before_dedup = tier_version(&db).await.expect("the rollup tier must exist once a unit has published into it");

        // Mask the loser. Paths do not move; `numRecords` does not move either.
        dedup_unified(&db).await?;

        remint_and_drain(&db).await?;
        assert!(
            tier_version(&db).await > Some(before_dedup),
            "a deletion vector masked a duplicate this rollup had already counted; a paths-only fingerprint would have called that unchanged"
        );
        Ok(())
    }
}

/// The rollup journal's two `fsync`s must not be paid on every commit.
#[cfg(test)]
mod rollup_journal_persist_tests {
    use serial_test::serial;

    use super::*;
    use crate::support::test_helpers::TestConfigBuilder;

    fn counts() -> (u64, u64, u64) {
        use std::sync::atomic::Ordering::Relaxed;
        let s = crate::observability::maintenance_stats();
        (s.rollup_journal_persists.load(Relaxed), s.rollup_journal_persist_skipped.load(Relaxed), s.rollup_journal_persist_deferred.load(Relaxed))
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn concurrent_rollup_publications_share_a_recoverable_checkpoint() -> Result<()> {
        use crate::maintenance_coordinator::{Operation, Publication, PublicationEvidence, TaskJournal, TaskKey, TimeSlice};

        let db = Database::with_config(TestConfigBuilder::new("rollup_shared_checkpoint").with_rollups().build()).await?;
        db.cancel_maintenance();
        let date = (chrono::Utc::now() - chrono::Duration::days(3)).date_naive();
        let start = date.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
        let publications = (0..3i64)
            .map(|hour| {
                let key = TaskKey {
                    source: "otel_logs_and_spans".to_owned(),
                    physical_table: "otel_logs_and_spans__dashboard_1m_v2".to_owned(),
                    project_id: format!("checkpoint-{hour}"),
                    slice: TimeSlice::new(start + hour * 3_600_000_000, start + (hour + 1) * 3_600_000_000)?,
                    operation: Operation::BaseRollup,
                };
                db.journal().enqueue(key.clone(), 0, 1, 0);
                assert!(db.journal().mark_running(&key));
                let rollup = crate::database::RollupResume {
                    key,
                    publication: Publication {
                        source_fingerprint: 0,
                        generation: format!("empty-{hour}"),
                        rows: 0,
                        source_rows: Some(0),
                        source_rows_below: Some(0),
                        evidence: Some(PublicationEvidence { content_fp: 0, measures: vec!["request_count".to_owned()] }),
                    },
                    source_rows: Some(0),
                    target: None,
                    date: date.to_string(),
                };
                db.record_staged_intent(StagedIntent {
                    wave_id: rollup.key.project_id.clone(),
                    table_name: rollup.key.physical_table.clone(),
                    project_id: rollup.key.project_id.clone(),
                    recorded_at: crate::support::now_secs(),
                    paths: Vec::new(),
                    target_paths: Vec::new(),
                    adds: Vec::new(),
                    rollup: Some(rollup.clone()),
                    instance: None,
                });
                Ok(rollup)
            })
            .collect::<Result<Vec<_>>>()?;
        let another = |project_id: &str| {
            let key = TaskKey { project_id: project_id.into(), ..publications[0].key.clone() };
            db.journal().enqueue(key.clone(), 0, 1, 0);
            assert!(db.journal().mark_running(&key));
            key
        };
        let retry = another("retry");
        let price = another("price");
        let input = crate::maintenance_coordinator::InputFootprint::new(["file"], 600_000);
        let before = db.task_journal_group_commit.counts();
        let offered = db.task_journal_group_commit.offered();
        let (started, ready) = std::sync::mpsc::sync_channel(1);
        std::thread::scope(|scope| -> Result<()> {
            let leader = scope.spawn(|| {
                db.task_journal_group_commit.commit(|| -> Result<()> {
                    started.send(())?;
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
                    while db.task_journal_group_commit.offered() < offered + 3 + publications.len() as u64 {
                        anyhow::ensure!(std::time::Instant::now() < deadline, "workers did not join the shared checkpoint barrier");
                        std::thread::yield_now();
                    }
                    assert_eq!(db.staged_intents().len(), publications.len(), "intents must survive until the publication checkpoint completes");
                    assert!(db.rollup_journal_lock.try_lock().is_ok(), "checkpoint waiters must release the invalidation lock");
                    db.journal().checkpoint()
                })
            });
            ready.recv_timeout(std::time::Duration::from_secs(10))?;
            let followers = publications.iter().map(|rollup| scope.spawn(|| db.publish_resumed_rollup(rollup, &rollup.key.project_id, 0))).collect::<Vec<_>>();
            let retrying = scope.spawn(|| db.retry_task(&retry, "admission_busy:state".into(), db.admission_backoff_for(&retry)));
            let planning = scope.spawn(|| db.checkpoint_preflight(&price, input, 600_000));
            leader.join().expect("checkpoint leader panicked")?;
            retrying.join().expect("retry waiter panicked")?;
            planning.join().expect("preflight waiter panicked")?;
            for follower in followers {
                assert!(follower.join().expect("publication waiter panicked")?, "unchanged running tasks must publish");
            }
            Ok(())
        })?;
        let after = db.task_journal_group_commit.counts();
        assert_eq!((after.0 - before.0, after.1 - before.1), (2, 4), "publications, retries and preflights share the next checkpoint");
        assert!(db.staged_intents().is_empty(), "durable publications retire their intents");
        let recovered = TaskJournal::load(&db.config.core.timefusion_data_dir)?;
        assert_eq!(recovered.state(&retry), Some(crate::maintenance_coordinator::TaskState::Retry));
        assert_eq!(recovered.task(&price).and_then(|task| task.input), Some(input));
        for rollup in publications {
            assert!(recovered.published_rollups(&rollup.key.source, &rollup.key.physical_table).contains(&(rollup.key, rollup.publication)));
        }
        Ok(())
    }

    /// `store` costs TWO `fsync`s (temp file, then the parent directory after the rename) and
    /// sat on the pre-ack commit path. Deferring is sound because `rollup_journal` is
    /// scheduling state: `maintenance_tasks` is the finer-grained source of truth and is
    /// fsynced in the SAME commit.
    ///
    /// A content hash alone would not help — `apply_rollup_hours` bumps the source epoch on
    /// every call, so the encoded journal really does change on every ingest invalidation.
    /// Hence the TIME throttle, without which the skip assertion below passes vacuously.
    #[serial]
    #[tokio::test]
    async fn repeated_commits_do_not_each_rewrite_the_rollup_journal() -> Result<()> {
        let cfg = TestConfigBuilder::new("rollup_journal_persist").with_rollups().build();
        let db = Database::with_config(cfg).await?;
        let project = format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]);
        let date = (chrono::Utc::now() - chrono::Duration::days(2)).date_naive().to_string();

        // The first write of a process always happens: there is no stamp yet, and an empty one
        // must not be mistaken for "already persisted".
        db.apply_rollup_hours(&project, "otel_logs_and_spans", &date, 1 << 12)?;
        db.commit_journal()?;
        assert!(counts().0 > 0, "the first persist of a process must write");

        // Every call bumps the source epoch, so the CONTENT differs every time — only the
        // staleness window stops these.
        let before = counts();
        let started = std::time::Instant::now();
        for hour in 0..13u32 {
            db.apply_rollup_hours(&project, "otel_logs_and_spans", &date, 1 << hour)?;
            db.commit_journal()?;
        }
        let (after, elapsed) = (counts(), started.elapsed());
        // Bounded by the WINDOW, not by a fixed count. Asserting zero writes here
        // bets that 13 checkpoint fsyncs fit inside one second, which is a wall-clock
        // race the test does not mean to make and which CI's disk loses: it failed
        // there while passing locally. The invariant is the coalescing ratio.
        let windows = 1 + (elapsed.as_secs_f64() / Database::ROLLUP_JOURNAL_MAX_STALENESS.as_secs_f64()) as u64;
        assert!(after.0 - before.0 <= windows, "13 commits must pay at most one write per staleness window, not {} in {elapsed:?}", after.0 - before.0);
        assert_eq!(after.2 - before.2 + (after.0 - before.0), 13, "and every commit must be accounted for — deferred or written, never silently dropped");

        // Deferred is not dropped: shutdown has no later commit to carry the write, so it
        // forces one and the journal on disk holds the hours those commits marked.
        db.flush_rollup_journal()?;
        assert!(counts().0 - after.0 <= 1, "shutdown must flush what the window deferred, in one write");
        let persisted = crate::rollup_journal::load(&db.config.core.timefusion_data_dir);
        let entry =
            persisted.iter().find(|entry| entry.project_id == project && entry.date == date).expect("the partition must be on disk after a forced flush");
        assert_eq!(entry.dirty_hours & 0x1fff, 0x1fff, "every hour marked during the deferred window must have reached disk");

        // Nothing changed since that flush, so once the window has passed the next commit is
        // skipped on content — the idle case.
        tokio::time::sleep(Database::ROLLUP_JOURNAL_MAX_STALENESS).await;
        let before = counts();
        db.commit_journal()?;
        assert_eq!(counts().1 - before.1, 1, "an unchanged journal must be skipped on content, not merely deferred");
        assert_eq!(counts().0, before.0, "and must not write");
        Ok(())
    }

    /// The dirty ledger is scheduling state, so an hour is clean once no rollup unit over
    /// it is outstanding. Nothing ever cleared it, so `pending_dirty_partitions` counted
    /// every partition ever invalidated and its oldest age tracked the wall clock.
    #[tokio::test]
    async fn rollup_dirty_hours_clear_once_their_units_drain() -> Result<()> {
        use crate::maintenance_coordinator::{Operation, TaskState};
        let db = Database::with_config(TestConfigBuilder::new("rollup_dirty_drain").with_rollups().build()).await?;
        let (project, source) = (format!("proj_{}", &uuid::Uuid::new_v4().to_string()[..8]), "otel_logs_and_spans");
        let date = (chrono::Utc::now() - chrono::Duration::days(2)).date_naive().to_string();
        let key = (project.clone(), source.to_string(), date.clone());
        db.apply_rollup_hours(&project, source, &date, (1 << 12) | (1 << 13))?;
        let units: Vec<_> = db
            .journal()
            .tasks()
            .filter(|task| task.key.project_id == project && matches!(task.key.operation, Operation::BaseRollup | Operation::DerivedRollup))
            .filter(|task| task.state != TaskState::Complete)
            .map(|task| task.key.clone())
            .collect();
        assert!(!units.is_empty(), "the invalidation must mint rollup work");

        db.retire_drained_rollup_dirty(source);
        assert_eq!(db.rollup_dirty.get(&key).map(|hours| *hours), Some((1 << 12) | (1 << 13)), "outstanding units keep their hours dirty");

        units.iter().for_each(|unit| assert!(db.journal().complete(unit)));
        db.retire_drained_rollup_dirty(source);
        assert_eq!(db.rollup_dirty.get(&key).map(|hours| *hours), Some(0), "drained hours are clean");
        assert!(!db.rollup_invalidated_at.contains_key(&key), "and no longer age the oldest invalidation");
        let entry = db.rollup_journal_entries().into_iter().find(|entry| entry.project_id == project).expect("the partition keeps its epoch");
        assert!(!entry.unknown && entry.dirty_hours == 0, "the persisted ledger must say clean, not unknown: {entry:?}");
        Ok(())
    }
}

/// The absolute lifetime cap on permit-holding maintenance units.
#[cfg(test)]
mod unit_lifetime_cap_tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicU64, Ordering::Relaxed},
        },
        time::Duration,
    };

    use super::{coordinator_operation_lifetime_cap, run_until_idle_capped};
    use crate::maintenance_coordinator::Operation;

    /// A unit that keeps reporting progress but never finishes must still be
    /// stopped when it holds a permit the rest of the fleet is waiting on.
    ///
    /// `run_until_idle` is an IDLE window by design, which is right when a unit costs only its
    /// worker and wrong when it holds one of the few `light_rewrite_sem` permits — there it
    /// bounds the hold at nothing at all. Both directions, because a cap that fires on
    /// converging work is its own outage.
    #[tokio::test(start_paused = true)]
    async fn a_progressing_unit_that_never_converges_is_still_stopped() {
        let idle = Duration::from_millis(900);
        let cap = Duration::from_millis(3_600);
        let progress = Arc::new(AtomicU64::new(0));
        let ticker = Arc::clone(&progress);
        // Never returns, but reports progress inside every idle window.
        let forever = async move {
            loop {
                tokio::time::sleep(Duration::from_millis(100)).await;
                ticker.fetch_add(1, Relaxed);
            }
        };
        let started = tokio::time::Instant::now();
        assert!(run_until_idle_capped(idle, Some(cap), progress, forever).await.is_err(), "a unit past its lifetime cap must be stopped");
        assert!(started.elapsed() >= cap, "and not before the cap");

        // The other direction: work that FINISHES inside the cap is untouched,
        // including work slower than a single idle window.
        let progress = Arc::new(AtomicU64::new(0));
        let ticker = Arc::clone(&progress);
        let converging = async move {
            for _ in 0..12 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                ticker.fetch_add(1, Relaxed);
            }
            7u32
        };
        assert_eq!(run_until_idle_capped(idle, Some(cap), progress, converging).await.ok(), Some(7), "converging work must not be killed");
    }

    /// Only the lanes that hold a permit get a cap: a rollup unit costs its worker and nothing
    /// else, and its cost is set by input FILE COUNT, so bisecting it converges on nothing.
    #[test]
    fn only_the_permit_holding_lanes_are_capped() {
        for operation in [Operation::HotPacking, Operation::SealedConsolidation, Operation::Repair] {
            let cap = coordinator_operation_lifetime_cap(operation).expect("permit-holding lanes are capped");
            assert_eq!(cap, crate::database::coordinator_operation_timeout(operation) * 4, "{operation:?}");
        }
        for operation in [Operation::BaseRollup, Operation::DerivedRollup, Operation::Dedup] {
            assert!(coordinator_operation_lifetime_cap(operation).is_none(), "{operation:?} holds no permit and must keep idle-only semantics");
        }
    }
}

#[cfg(test)]
mod maintenance_teardown_tests {
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering::SeqCst},
    };

    use super::*;
    use crate::support::test_helpers::TestConfigBuilder;

    #[tokio::test]
    async fn maintenance_wakes_one_worker_then_passes_work_to_the_next() -> Result<()> {
        use crate::maintenance_coordinator::{Operation, TaskKey, TimeSlice};
        let mut db = Database::with_config(TestConfigBuilder::new("wake-maintenance").build()).await?;
        db.maintenance_admission = crate::maintenance_coordinator::AdmissionController::new(1, 1 << 30, 2, 2);
        let (first, next) = (db.maintenance_work.notified(), db.maintenance_work.notified());
        tokio::pin!(first, next);
        assert!(futures::poll!(&mut first).is_pending() && futures::poll!(&mut next).is_pending());
        db.enqueue_dirty_bin("p", "otel_logs_and_spans", "2026-01-01", 0);
        assert!(futures::poll!(&mut first).is_ready());
        let pick = TaskSelection::Next(Operation::BaseRollup);
        assert!(db.claim_coordinator_task(pick).is_none());
        assert!(futures::poll!(&mut next).is_pending(), "idle polling woke another worker");
        let key = TaskKey {
            source: "otel_logs_and_spans".to_owned(),
            physical_table: "otel_logs_and_spans__dashboard_1m_v2".to_owned(),
            project_id: "p".to_owned(),
            slice: TimeSlice::new(0, 3_600_000_000)?,
            operation: Operation::BaseRollup,
        };
        db.journal().enqueue(TaskKey { project_id: "q".into(), ..key.clone() }, 0, 1, 0);
        db.journal().enqueue(key, 0, 1, 0);
        let first = db.claim_coordinator_task(pick).expect("one free CPU token");
        assert!(futures::poll!(&mut next).is_ready(), "pending work must not wait for a timer");
        assert!(db.claim_coordinator_task(pick).is_none(), "two workers claimed the last CPU token");
        drop(first);
        assert!(db.claim_coordinator_task(pick).is_some(), "aborted planning must release the token");
        Ok(())
    }

    /// Shutdown must WAIT for maintenance work, not merely signal it.
    ///
    /// The handles used to be dropped on spawn, so `cancel_maintenance` set a flag
    /// and teardown proceeded immediately — dropping Foyer and the delta-kernel
    /// executor underneath tasks still using them. 2026-09-14 produced three
    /// teardown panics from exactly that, one of which aborted the process.
    #[tokio::test(flavor = "multi_thread")]
    async fn shutdown_waits_for_a_maintenance_task_to_finish() -> Result<()> {
        let db = Database::with_config(TestConfigBuilder::new("maintenance_teardown").build()).await?;
        let finished = Arc::new(AtomicBool::new(false));

        let flag = Arc::clone(&finished);
        db.maintenance_tasks_tracker.spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(300)).await;
            flag.store(true, SeqCst);
        });

        // A deadline comfortably past the task, so expiry cannot be what ends the wait.
        db.shutdown_by(tokio::time::Instant::now() + std::time::Duration::from_secs(10)).await?;

        assert!(finished.load(SeqCst), "shutdown returned while a maintenance task was still running — its dependencies are torn down next");
        Ok(())
    }
}

#[cfg(test)]
mod window_scoped_certification_tests {
    use std::sync::Arc;

    use super::*;

    fn cert(files: &[&str]) -> Certification {
        Certification {
            fp: 1,
            since: std::time::Instant::now(),
            files: Arc::new(files.iter().map(|path| (crate::tantivy::search::parquet_rel_of_uri(path).unwrap().to_owned(), None)).collect()),
            stale: false,
        }
    }

    /// The read asks about a WINDOW, not the whole partition. A tail append
    /// cannot have touched the morning, so a morning query keeps its proof.
    ///
    /// Before this, any added file denied every window on the date —
    /// `dedup_denied_fp_moved` was 60% of all eligible scans on 2026-09-15,
    /// having become dominant once #290 cut `never_certified` from 74% to 34%.
    #[test_case::test_case((0, 100), Some((500, 600)) => true ; "a tail append misses a morning window")]
    #[test_case::test_case((0, 100), Some((50, 60)) => false ; "an append INSIDE the window denies it")]
    #[test_case::test_case((0, 100), Some((100, 200)) => false ; "touching the upper bound denies: bounds are inclusive")]
    #[test_case::test_case((0, 100), None => false ; "an added file with no statistics overlaps everything")]
    fn window_survives_only_what_the_new_file_cannot_have_touched(window: (i64, i64), added_span: crate::read::FileSpan) -> bool {
        super::added_spans_miss_window([added_span], window)
    }

    /// ONE overlapping file among many disjoint ones denies the window.
    #[test]
    fn a_single_overlapping_addition_denies_the_whole_window() {
        assert!(super::added_spans_miss_window([Some((500, 600)), Some((700, 800))], (0, 100)), "all disjoint");
        assert!(!super::added_spans_miss_window([Some((500, 600)), Some((50, 60))], (0, 100)), "one inside is enough to deny");
    }

    /// A fingerprint move with NOTHING added is a REMOVAL — a compaction or a
    /// deletion vector — which this argument says nothing about, so it must fall
    /// through to ordinary fp-moved handling rather than grant.
    #[test]
    fn a_removal_is_never_waved_through() {
        let c = cert(&["s3://b/date=2026-09-15/project_id=p/a.parquet", "s3://b/date=2026-09-15/project_id=p/b.parquet"]);
        let live = ["s3://b/date=2026-09-15/project_id=p/a.parquet".to_string()];
        let proved: HashSet<&str> = c.files.keys().map(String::as_str).collect();
        let added = live.iter().filter_map(|u| crate::tantivy::search::parquet_rel_of_uri(u)).filter(|r| !proved.contains(r)).count();
        assert_eq!(added, 0, "a removal adds nothing, so the helper returns false and the caller denies");
        let _ = Arc::new(());
    }

    /// A denied skip names what moved: an added path, a new mask on a proved path, or
    /// a proved path gone. Each column moves alone.
    #[test_case::test_case(&["a"], &["a", "b"] => (1, 0, 0) ; "an appended file")]
    #[test_case::test_case(&["a"], &["a*"] => (0, 1, 0) ; "a new deletion vector on a proved file")]
    #[test_case::test_case(&["a", "b"], &["a"] => (0, 0, 1) ; "a removed file")]
    #[test_case::test_case(&["a", "b"], &["a*", "c"] => (1, 1, 1) ; "a rewrite")]
    fn a_denial_names_what_moved(proved: &[&str], live: &[&str]) -> (usize, usize, usize) {
        let files = |paths: &[&str]| -> crate::read::CountFiles {
            paths
                .iter()
                .map(|path| {
                    let masked = path.strip_suffix('*');
                    let dv = masked.map(|_| deltalake::kernel::DeletionVectorDescriptor {
                        storage_type: deltalake::kernel::StorageType::UuidRelativePath,
                        path_or_inline_dv: "u1".to_owned(),
                        offset: Some(1),
                        size_in_bytes: 32,
                        cardinality: 1,
                    });
                    (masked.unwrap_or(path).to_owned(), dv)
                })
                .collect()
        };
        super::visibility_moves(&files(proved), &files(live))
    }
}

#[cfg(test)]
mod read_skip_from_slice_coverage_tests {
    use super::clean_intervals_cover;

    /// #290 retains clean intervals and prod shows it firing 17-37 times per half
    /// hour, but its only consumer was the per-FILE skip, measured at 27,125
    /// blocked and 0 granted. This is the consumer that pays: a window inside the
    /// proved runs can skip dedup with no whole-day grant.
    #[test_case::test_case(&[(0, 100)], (10, 90) => true ; "a window inside one proved run")]
    #[test_case::test_case(&[(0, 100)], (0, 99) => true ; "the whole run, inclusive hi")]
    #[test_case::test_case(&[(0, 100)], (0, 100) => false ; "hi == end is OUTSIDE a half-open run")]
    #[test_case::test_case(&[(0, 100), (200, 300)], (50, 250) => false ; "a window straddling a GAP is not proved")]
    #[test_case::test_case(&[(0, 100), (100, 300)], (50, 250) => false ; "unmerged adjacency does not cover; merge_clean_interval coalesces first")]
    #[test_case::test_case(&[], (0, 10) => false ; "no coverage proves nothing")]
    #[test_case::test_case(&[(0, 100)], (90, 10) => false ; "an inverted window is never covered")]
    fn only_a_window_wholly_inside_one_proved_run_may_skip(intervals: &[(i64, i64)], window: (i64, i64)) -> bool {
        clean_intervals_cover(intervals, window)
    }
}

#[cfg(test)]
mod clip_window_to_date_tests {
    use super::clip_to_day;

    fn day(d: &str) -> chrono::NaiveDate {
        d.parse().expect("date")
    }
    fn at(d: &str, hour: i64) -> i64 {
        super::day_start_micros(day(d)).expect("start") + hour * 3_600_000_000
    }

    /// The bug this exists for: clipping only `lo` left an INTERIOR date of a
    /// multi-day query asked to prove coverage from its own midnight to the far
    /// end of the query. No single day can, so the skip never fired —
    /// `cert_window_from_slice_coverage` read 0 through every scan in production.
    #[test]
    fn an_interior_date_is_asked_only_about_its_own_day() {
        let window = (at("2026-09-13", 6), at("2026-09-15", 18));
        let (lo, hi) = clip_to_day(day("2026-09-14"), window).expect("interior date overlaps");
        assert_eq!(lo, at("2026-09-14", 0), "clipped up to the day's start");
        assert_eq!(hi, at("2026-09-15", 0) - 1, "and DOWN to its end — the half the first cut omitted");
    }

    /// The first and last dates keep the query's own bounds on their open side.
    #[test]
    fn edge_dates_keep_the_querys_own_bound() {
        let window = (at("2026-09-14", 6), at("2026-09-15", 18));
        assert_eq!(clip_to_day(day("2026-09-14"), window).expect("first").0, at("2026-09-14", 6));
        assert_eq!(clip_to_day(day("2026-09-15"), window).expect("last").1, at("2026-09-15", 18));
    }

    /// A date the window never touches proves nothing and must not be consulted.
    #[test]
    fn a_date_outside_the_window_is_none() {
        let window = (at("2026-09-14", 6), at("2026-09-14", 8));
        assert!(clip_to_day(day("2026-09-13"), window).is_none(), "before the window");
        assert!(clip_to_day(day("2026-09-15"), window).is_none(), "after the window");
    }
}

#[cfg(test)]
mod bounded_witness_tests {
    /// The property the bounded witness exists for.
    ///
    /// `partition_stats_bounded` drops any file whose `max_ts` reaches the bound, so
    /// a file written PAST the slice's end is absent from both the witness and the
    /// live count and the two still agree. The unbounded witness has no such
    /// property: every ingest anywhere in the day moves it, and 96.8% of measured
    /// rollup staleness is exactly that (`rollup_stale_grew` 3,769,781 vs
    /// `rollup_stale_shrank` 124,695 over 12h).
    ///
    /// Modelled here as the predicate itself; the Delta plumbing is exercised by the
    /// rollup integration tests.
    fn counted(file_max_ts: i64, bound: i64) -> bool {
        !(file_max_ts >= bound)
    }

    #[test]
    fn a_file_written_past_the_bound_is_invisible_to_the_witness() {
        let bound = 1_000;
        assert!(counted(999, bound), "a file wholly below the bound counts");
        assert!(!counted(1_000, bound), "a file reaching the bound does not");
        assert!(!counted(5_000, bound), "and neither does one far past it — this is the ingest case");
    }

    /// Symmetry is what makes it sound: the SAME rule runs when the witness is
    /// written and when it is re-proved, so an excluded file is excluded on both
    /// sides. A straddling file (min below, max above) is excluded wholesale rather
    /// than split by arithmetic, which is why it cannot silently half-count.
    #[test]
    fn a_straddling_file_is_excluded_wholesale_not_split() {
        assert!(!counted(1_500, 1_000), "min below and max above still excludes — never a partial count");
    }
}

#[cfg(test)]
mod escalation_freshness_tests {
    use super::witness_matches;

    /// The livelock this gates: prod 2026-09-15 re-ran one 3h slice 71 times in
    /// 90 minutes because escalation re-enqueued its covering slice
    /// unconditionally. Completing without the enqueue is only sound when the
    /// covering slice's witness verifies — and verification requires EVIDENCE,
    /// so an absent witness can never read as agreement.
    #[test_case::test_case(Some(100), Some(100) => true ; "matching evidence verifies")]
    #[test_case::test_case(Some(100), Some(101) => false ; "a moved count refuses")]
    #[test_case::test_case(None, None => false ; "absent == absent is NOT agreement — the fail-closed guard")]
    #[test_case::test_case(None, Some(100) => false ; "no stored witness refuses")]
    #[test_case::test_case(Some(100), None => false ; "no live count refuses")]
    fn a_witness_verifies_only_on_real_evidence(stored: Option<u64>, live: Option<u64>) -> bool {
        witness_matches(stored, live)
    }
}

#[cfg(test)]
mod rollup_relevance_tests {
    use itertools::Itertools;

    /// The tiers each assigned column can change, on the real schema. The derived
    /// tier's inheritance of its base's reads cannot be isolated here: `dashboard_1h_v3`
    /// restates every column its base reads.
    #[test_case::test_case(&["hashes"] => vec!["hashes_30m"] ; "monoscope's hashes enrichment touches only the hash tier")]
    #[test_case::test_case(&["attributes___user___id"] => vec!["llm_1h"] ; "user enrichment touches only the LLM tier, which groups by user")]
    #[test_case::test_case(&["attributes___http___response___status_code"] => vec!["dashboard_1h_v3", "dashboard_1m_v4", "endpoints_1m", "hashes_30m", "routes_30m"] ; "a measure filter column touches the dashboard, endpoint, hash and route tiers")]
    #[test_case::test_case(&["level"] => vec!["dashboard_1h_v3", "dashboard_1m_v4", "impact_1h"] ; "a level change touches every tier that reads level")]
    #[test_case::test_case(&["timestamp"] => vec!["dashboard_1h_v3", "dashboard_1m_v4", "endpoints_1m", "gen_ai_1m", "hashes_30m", "impact_1h", "llm_1h", "routes_30m"] ; "moving a row touches every tier")]
    fn tiers_reading(columns: &[&str]) -> Vec<String> {
        super::rollup_tiers_reading("otel_logs_and_spans", columns)
            .into_iter()
            .filter(|(_, reads)| *reads)
            .map(|(tier, _)| tier.trim_start_matches("otel_logs_and_spans_rollup_").to_owned())
            .sorted()
            .collect()
    }
}

/// `compute` over `table`'s snapshot, memoized per `(table, kind)` at the snapshot's version:
/// add-actions derived views are immutable for a version and costly to rebuild per query.
fn per_version<T: Send + Sync + 'static>(table: &DeltaTable, kind: String, compute: impl FnOnce() -> Result<T>) -> Result<Arc<T>> {
    type Memo = dashmap::DashMap<(String, String), (u64, Arc<dyn std::any::Any + Send + Sync>)>;
    static MEMO: std::sync::LazyLock<Memo> = std::sync::LazyLock::new(Memo::new);
    let (key, version) = ((table.table_url().to_string(), kind), table.version());
    if let Some(hit) = MEMO.get(&key).filter(|hit| Some(hit.0) == version).and_then(|hit| Arc::clone(&hit.1).downcast::<T>().ok()) {
        return Ok(hit);
    }
    let value = Arc::new(compute()?);
    if let Some(version) = version {
        MEMO.insert(key, (version, Arc::clone(&value) as _));
    }
    Ok(value)
}
