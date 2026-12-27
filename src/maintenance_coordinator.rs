//! Durable, byte-bounded work units shared by background maintenance.
//!
//! Work is journaled before it can be selected, and a worker only receives a
//! unit whose decoded-byte reservation fits the configured ceiling.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fs::{self, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
};

use itertools::Itertools;
use serde::{Deserialize, Serialize};

use crate::support::lock;

pub const NORMAL_SLICE_MICROS: i64 = 10 * 60 * 1_000_000;
pub const DAY_MICROS: i64 = 24 * 60 * 60 * 1_000_000;
/// Proven base ranges keyed by (source, project, derived table, UTC date).
pub(crate) type BaseTierCoverage = HashMap<(String, String, String, String), Vec<(i64, i64)>>;
/// Widths `coarsen_sealed_slices` fuses sealed units to, widest first. Each
/// divides the one above, so an aligned unit at any width sits inside exactly
/// one bucket at every coarser width.
pub const COARSEN_WIDTHS: [i64; 3] = [DAY_MICROS, 6 * 60 * 60 * 1_000_000, 60 * 60 * 1_000_000];
/// What one `coarsen_sealed_slices` pass actually did, per stage.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, derive_more::Add)]
pub struct CoarsenReport {
    /// Units dropped because a wider live unit already covers them.
    pub subsumed: usize,
    /// Units replaced by a wider fused unit.
    pub fused: usize,
    /// Sealed units eligible to fuse, before any group was rejected.
    pub candidates: usize,
    /// Candidates whose bucket a Running / equal-or-wider / superseded unit held.
    pub blocked: usize,
    /// Candidates in a group whose priced estimate exceeded MAX_DECODED_BYTES.
    pub over_budget: usize,
    /// Buckets that fit ONLY because members sharing a file set were charged once.
    pub priced_by_footprint: usize,
    /// Rollup candidates whose fused unit's priced state would exceed half the pool.
    pub over_state: usize,
}

/// A fused rollup unit's row-priced state (`None`: no prior output) and the pool it
/// must leave room in.
pub type StatePricing<'a> = (&'a dyn Fn(&TaskKey) -> Option<u64>, u64);

/// Room for no sibling: the bound [`TaskJournal::split_state_task`] splits above and
/// coarsening never fuses above. `None` (no prior output) never exceeds it.
fn state_over_half(row_priced_state: Option<u64>, state_capacity: u64) -> bool {
    row_priced_state.is_some_and(|state| state > state_capacity / 2)
}

impl CoarsenReport {
    pub const fn total(self) -> usize {
        self.subsumed + self.fused
    }
}

/// Is this operation fully re-derivable from a storage scan, and therefore not
/// worth persisting? Repair is deliberately NOT here: its units stage output
/// before committing, so the durable record is what a resume works against.
pub const fn is_derived_operation(operation: Operation) -> bool {
    matches!(operation, Operation::HotPacking | Operation::SealedConsolidation)
}

/// Widths a unit can be SUBSUMED at, finest first — the mint width plus every
/// fusion width. Each divides the next.
pub const SUBSUME_WIDTHS: [i64; 4] = [NORMAL_SLICE_MICROS, 60 * 60 * 1_000_000, 6 * 60 * 60 * 1_000_000, DAY_MICROS];
pub const MIN_SLICE_MICROS: i64 = 60 * 1_000_000;
pub const DERIVED_SLICE_MICROS: i64 = 60 * 60 * 1_000_000;
pub const MAX_DECODED_BYTES: u64 = 512 * 1024 * 1024;

/// Frontier lag above which `claim_next` stops reserving a share for sealed
/// work. One `NORMAL_SLICE_MICROS` — a frontier a whole slice behind is not
/// keeping up.
pub const FRONTIER_LAG_BUDGET_SECS: u64 = 600;
/// Longest an idle claim answer is reused. Queue and dependency changes clear it
/// at once; this bounds only the inputs that do not pass through `mark_dirty`
/// (the reservation turn, the frontier lag).
const IDLE_CLAIM_MEMO_MICROS: i64 = 200_000;

/// The longest per-unit idle window any operation gets. `COORDINATOR_LOOP_TIMEOUT`
/// is derived from this so the outer guard cannot become the real deadline.
pub const MAX_OPERATION_DEADLINE_SECS: u64 = operation_deadline_secs(Operation::Repair);

/// Per-operation IDLE window (fires only after this long with no rows written);
/// also bounds retry backoff so oversized units cannot monopolize a worker.
/// Repair gets an hour because its blocking `ORDER BY` emits no row until the
/// whole input is downloaded, decoded and spilled.
pub const fn operation_deadline_secs(operation: Operation) -> u64 {
    match operation {
        Operation::Repair => 60 * 60,
        Operation::Dedup | Operation::HotPacking | Operation::SealedConsolidation | Operation::BaseRollup | Operation::DerivedRollup => 15 * 60,
    }
}

/// Whether a failure means "this did not fit" rather than "this went wrong".
/// Matched on the message, not the type: these errors arrive type-erased across
/// the delta-rs and `anyhow` boundaries.
pub fn is_capacity_failure(message: &str) -> bool {
    message == "resource_exhausted"
        || message.contains("Resources exhausted")
        || message.contains("Failed to allocate additional")
        || message.contains("Not enough memory to continue external sort")
        || message.contains("resource_admission")
}

/// Whether a failure is a DETERMINISTIC PLAN error — the SQL could not be built
/// at all, so every retry and every CHILD of a bisection fails identically.
/// Opposite verdict to [`is_capacity_failure`]: splitting cannot help, only
/// multiply the units failing.
pub fn is_schema_failure(message: &str) -> bool {
    message.contains("Schema error") || message.contains("SchemaError") || message.contains("No field named")
}
pub const FINALIZATION_DELAY_MICROS: i64 = 15 * 60 * 1_000_000;
/// Least time between two builds of one rollup slice over a date before today. Late
/// rows re-arm a sealed day on nearly every flush, and each re-arm rebuilt the whole
/// day slice (256 times for one 09-29 cell); reads cover the gap with a raw leg.
pub const SEALED_REBUILD_INTERVAL_MICROS: i64 = 60 * 60 * 1_000_000;
pub const INVALIDATION_DEADLINE_BUCKET_MICROS: i64 = 30 * 1_000_000;
/// A quiet deadline that only slides forward is written to the journal once per this step,
/// not per [`INVALIDATION_DEADLINE_BUCKET_MICROS`]: ingest re-touching a pending slice every
/// bucket rewrote the whole task each time (prod 11-19: 28k of 54k WAL records in 3 h, the
/// driver of compaction frequency). A recovered deadline is then less than one step early,
/// so a restart can only build a slice that much sooner, never later.
const DEADLINE_PERSIST_STEP_MICROS: i64 = 5 * 60 * 1_000_000;
/// The longest re-invalidation may defer an ended slice past when it first went dirty. Each
/// touch restarts the quiet period, so without a cap a slice touched more often than every
/// `FINALIZATION_DELAY` never comes due: prod held a task 21 h while today's and yesterday's
/// rollup coverage stayed stale and 24 h dashboards read raw.
pub const MAX_QUIET_WAIT_MICROS: i64 = 2 * FINALIZATION_DELAY_MICROS;
pub const LIVE_FRONTIER_WINDOW_MICROS: i64 = DAY_MICROS;
const PRIORITY_BUCKET_MICROS: i64 = 60 * 1_000_000;
/// File-count band for hygiene benefit ranking. Coarse ON PURPOSE: `claim_next`
/// matches the winning rank tuple EXACTLY, so a continuous key would make one
/// cell the sole winner of every claim and defeat the per-project rotation in
/// `fair_cursors`.
const BENEFIT_BUCKET_FILES: u32 = 32;
pub const TAG_SOURCE: &str = "timefusion.source";
pub const TAG_PROJECT: &str = "timefusion.project";
pub const TAG_SLICE_START: &str = "timefusion.slice_start_micros";
pub const TAG_SLICE_END: &str = "timefusion.slice_end_micros";
pub const TAG_SOURCE_FINGERPRINT: &str = "timefusion.source_fingerprint";
/// The INPUT FILE SET this cell was aggregated from, deletion vectors included —
/// the no-op-rebuild proof. Unlike [`TAG_SOURCE_FINGERPRINT`], which hashes
/// paths alone, it sees a deletion vector superseding an `Add` under the same
/// path. Absent on older cells, which declines the skip.
pub const TAG_CONTENT_FINGERPRINT: &str = "timefusion.content_fingerprint";
/// How many rows the SOURCE DATE PARTITION held when this slice was built.
/// Read coverage is refused unless every slice covering a date still agrees
/// with the partition's present count. A row count, not a fingerprint, because
/// row counts survive compaction.
pub const TAG_SOURCE_ROWS: &str = "timefusion.source_rows";

/// The same count taken BELOW the slice's own end, so rows arriving past the
/// build's bound cannot perturb it.
///
/// `TAG_SOURCE_ROWS` is the whole partition's `num_records`, which any ingest
/// anywhere in the day moves — and 96.8% of measured rollup staleness is exactly
/// that (`rollup_stale_grew` 3,769,781 vs `rollup_stale_shrank` 124,695 over 12h).
/// `partition_stats_bounded` excludes any file whose `max_ts` reaches the bound, so
/// a file written past it is absent from BOTH this witness and the live count and
/// the two still agree.
///
/// WRITTEN ONLY. Nothing reads it yet: it exists so the data accrues before the
/// read side is flipped, and so a slice built now is verifiable under the new rule
/// when it is. A witness is only ever comparable to one recorded the same way, so
/// this is a separate tag rather than a redefinition of the old one.
pub const TAG_SOURCE_ROWS_BELOW: &str = "timefusion.source_rows_below";
pub const TAG_GENERATION: &str = "timefusion.generation";
/// Total aggregate rows in this publication, repeated on every output file.
/// Unlike a count of surviving files, this survives task retirement and file splitting.
pub const TAG_OUTPUT_ROWS: &str = "timefusion.output_rows";
/// Which declared measures this slice's files actually MATERIALIZED, comma
/// separated — NOT what the spec declares. A measure added after a slice was
/// written null-fills on scan and merges skip the nulls, so the read path
/// refuses a cell that cannot prove the measure a query needs.
pub const TAG_MEASURES: &str = "timefusion.measures";
const JOURNAL_VERSION: u32 = 1;
const ROLLUP_POLICY_VERSION: u32 = 2;
const JOURNAL_COMPACT_BYTES: u64 = 64 * 1024 * 1024;
static THROUGHPUT_SAMPLE: std::sync::OnceLock<Mutex<(i64, u64)>> = std::sync::OnceLock::new();

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Deserialize, Serialize, strum::EnumCount, strum::IntoStaticStr)]
#[serde(rename_all = "snake_case")]
pub enum Operation {
    Dedup,
    BaseRollup,
    DerivedRollup,
    HotPacking,
    SealedConsolidation,
    Repair,
}

/// The operation mix a maintenance worker rotates through, shared by the server
/// loop and the journal-replay simulator so the two cannot drift apart.
/// BALANCED interleaves dependent publication with dedup; COVERAGE_SHORT gives
/// the rollup chain the slots while contiguity is below goal. Every operation
/// must keep at least one slot.
pub const CYCLE_BALANCED: [Operation; 10] = [
    Operation::Dedup,
    Operation::BaseRollup,
    Operation::DerivedRollup,
    Operation::HotPacking,
    Operation::Dedup,
    Operation::BaseRollup,
    Operation::SealedConsolidation,
    Operation::Dedup,
    Operation::BaseRollup,
    Operation::Repair,
];
pub const CYCLE_COVERAGE_SHORT: [Operation; 10] = [
    Operation::BaseRollup,
    Operation::DerivedRollup,
    Operation::BaseRollup,
    Operation::Dedup,
    Operation::BaseRollup,
    Operation::DerivedRollup,
    Operation::HotPacking,
    Operation::BaseRollup,
    Operation::SealedConsolidation,
    Operation::Repair,
];

pub fn operation_cycle(coverage_short: bool) -> &'static [Operation; 10] {
    if coverage_short { &CYCLE_COVERAGE_SHORT } else { &CYCLE_BALANCED }
}

#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
pub struct TimeSlice {
    pub start_micros: i64,
    pub end_micros: i64,
}

impl TimeSlice {
    pub fn new(start_micros: i64, end_micros: i64) -> anyhow::Result<Self> {
        anyhow::ensure!(start_micros < end_micros, "maintenance slice must be non-empty");
        Ok(Self { start_micros, end_micros })
    }

    pub const fn width(self) -> i64 {
        self.end_micros - self.start_micros
    }

    /// Half-open intersection.
    pub const fn overlaps(self, start_micros: i64, end_micros: i64) -> bool {
        end_micros > self.start_micros && start_micros < self.end_micros
    }

    pub fn normal_units(start_micros: i64, end_micros: i64) -> anyhow::Result<Vec<Self>> {
        Self::fixed_units(start_micros, end_micros, NORMAL_SLICE_MICROS)
    }

    fn fixed_units(start_micros: i64, end_micros: i64, width_micros: i64) -> anyhow::Result<Vec<Self>> {
        let whole = Self::new(start_micros, end_micros)?;
        anyhow::ensure!(width_micros > 0, "maintenance slice width must be positive");
        Ok(std::iter::successors(Some(whole.start_micros), |start| Some(start.saturating_add(width_micros)).filter(|next| *next < whole.end_micros))
            .map(|start| Self { start_micros: start, end_micros: start.saturating_add(width_micros).min(whole.end_micros) })
            .collect())
    }
}

#[derive(Clone, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Deserialize, Serialize)]
pub struct TaskKey {
    pub physical_table: String,
    pub source: String,
    pub project_id: String,
    pub slice: TimeSlice,
    pub operation: Operation,
}

/// The narrowest slice a rollup unit may publish, and the boundary its cuts align to: the
/// tier's grain. A narrower unit stamps a PARTIAL bucket state under the bucket's
/// `(timestamp, id)`, which the tier read's keep-one dedup cannot combine.
pub(crate) fn rollup_unit_grain(source: &str, table: &str, operation: Operation) -> i64 {
    let declared = || crate::schema::get_schema(source)?.rollups.iter().find(|spec| spec.is_table(source, table))?.grain_micros();
    match operation {
        Operation::BaseRollup => declared().unwrap_or(MIN_SLICE_MICROS).max(MIN_SLICE_MICROS),
        Operation::DerivedRollup => declared().unwrap_or(DERIVED_SLICE_MICROS).max(MIN_SLICE_MICROS),
        _ => MIN_SLICE_MICROS,
    }
}

impl TaskKey {
    fn rollup_grain(&self) -> i64 {
        rollup_unit_grain(&self.source, &self.physical_table, self.operation)
    }

    /// Widened outward to whole grains of an hour-grain tier; minute tiers and every
    /// other operation are left as minted.
    fn grain_aligned(&self) -> Self {
        let grain = self.rollup_grain();
        let slice = match grain > MIN_SLICE_MICROS {
            true => TimeSlice {
                start_micros: self.slice.start_micros.div_euclid(grain) * grain,
                end_micros: self.slice.end_micros.saturating_add(grain - 1).div_euclid(grain) * grain,
            },
            false => self.slice,
        };
        Self { slice, ..self.clone() }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize, strum::IntoStaticStr)]
#[serde(rename_all = "snake_case")]
pub enum TaskState {
    Pending,
    Running,
    Retry,
    Complete,
    Superseded,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct MaintenanceTask {
    pub key: TaskKey,
    pub state: TaskState,
    pub deadline_micros: i64,
    pub estimated_decoded_bytes: u64,
    pub hash_shard: u32,
    pub hash_shards: u32,
    pub attempts: u32,
    pub created_unix_ms: u64,
    #[serde(default)]
    pub retry_reason: Option<String>,
    #[serde(default)]
    pub publication: Option<Publication>,
    /// The base tier this derived unit aggregates is ALREADY PRESENT, proven
    /// from real rollup coverage. Only ever set from positive coverage evidence,
    /// which is why it overrides rather than supplements the journal's
    /// requirement of COMPLETE `BaseRollup` tasks (which a historical day no
    /// longer has, leaving the unit unclaimable forever).
    #[serde(default)]
    pub base_tier_present: bool,
    /// What this unit's slice actually READS, measured when its estimate was taken.
    #[serde(default)]
    pub input: Option<InputFootprint>,
    /// What the parent MEASURED when it split into this unit, so the next
    /// preflight can tell whether halving the width actually bought anything.
    /// Children are priced by TIME SHARE, so a split always "fits" on paper;
    /// without this feedback a lineage bisects all the way to `MIN_SLICE_MICROS`.
    #[serde(default)]
    pub parent_measured_bytes: Option<u64>,
    /// Byte estimate from this claim's input preflight, before time-share modelling.
    #[serde(default)]
    pub preflight_decoded_bytes: Option<u64>,
    /// Scheduling weight inherited from the backfill unit this task was split
    /// out of; `None` means "weigh me by my own width". Sealed ordering ranks
    /// wide units first because width proxies backfill provenance, and splitting
    /// would otherwise break that proxy.
    #[serde(default)]
    pub backfill_priority_micros: Option<i64>,
    /// When a finished (Complete/Superseded) unit was last reopened as new debt; `None`
    /// means since creation. Persisted so the age gauge survives a restart. Only the gauge
    /// reads it: scheduling escalates on `created_unix_ms`.
    #[serde(default)]
    pub pended_unix_ms: Option<u64>,
    /// Source ranges whose invalidation armed this rollup unit since it last finished,
    /// merged. The rest of the slice is rebuilt only because the unit is wider. Empty means
    /// not invalidation-driven (census hole, backfill): the whole slice is required.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub dirty: Vec<(i64, i64)>,
    /// When this rollup unit last committed output, for [`SEALED_REBUILD_INTERVAL_MICROS`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub built_micros: Option<i64>,
    /// What this unit last committed. Survives re-queues so a restart re-adopts exactly
    /// that output while the rebuild waits; the read witness then judges it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub built: Option<BuiltOutput>,
    /// Memoised claim rank — see [`TaskJournal::rank`]. Runtime only.
    #[serde(skip)]
    pub(crate) rank_cache: RankCache,
    #[serde(skip)]
    pub(crate) refused_state_bytes: u64,
}

#[derive(Clone, Serialize)]
struct DueTaskDiagnostic {
    key: TaskKey,
    state: TaskState,
    deadline_micros: i64,
    built_micros: Option<i64>,
    rebuild_held_until_micros: Option<i64>,
    attempts: u32,
    retry_reason: Option<String>,
    required_parent_table: Option<String>,
    eligibility_refusal: Option<&'static str>,
}

#[derive(Clone, Serialize)]
struct DueTaskSnapshot {
    observed_at_micros: i64,
    due_nonquarantined: u64,
    oldest_due_unclaimed_age_seconds: u64,
    tasks: Vec<DueTaskDiagnostic>,
}

static DUE_TASK_SNAPSHOT: Mutex<Option<DueTaskSnapshot>> = Mutex::new(None);

/// Last published diagnostic, without taking the journal lock on a query thread.
/// `null` means no journal statistics have been published yet.
pub(crate) fn due_task_snapshot() -> serde_json::Value {
    serde_json::json!(*lock(&DUE_TASK_SNAPSHOT))
}

impl MaintenanceTask {
    /// Width for SCHEDULING only, never for planning or execution.
    pub fn scheduling_width(&self) -> i64 {
        self.backfill_priority_micros.unwrap_or_else(|| self.key.slice.width())
    }

    /// A freshly minted Pending unit with no history.
    pub(crate) fn pending(key: TaskKey, deadline_micros: i64, estimated_decoded_bytes: u64, created_unix_ms: u64) -> Self {
        Self {
            key,
            state: TaskState::Pending,
            deadline_micros,
            estimated_decoded_bytes,
            hash_shard: 0,
            hash_shards: 1,
            attempts: 0,
            created_unix_ms,
            retry_reason: None,
            publication: None,
            base_tier_present: false,
            input: None,
            parent_measured_bytes: None,
            preflight_decoded_bytes: None,
            backfill_priority_micros: None,
            pended_unix_ms: None,
            dirty: Vec::new(),
            built_micros: None,
            built: None,
            rank_cache: RankCache::default(),
            refused_state_bytes: 0,
        }
    }

    /// What this unit must rebuild: its dirt, or the whole slice when it has none.
    fn required(&self) -> Vec<(i64, i64)> {
        if self.dirty.is_empty() { vec![(self.key.slice.start_micros, self.key.slice.end_micros)] } else { self.dirty.clone() }
    }

    /// Merge `ranges`, clipped to the slice, into `dirty`; `true` when it grew.
    fn add_dirty(&mut self, ranges: impl IntoIterator<Item = (i64, i64)>) -> bool {
        let slice = self.key.slice;
        let clipped = ranges.into_iter().map(|(start, end)| (start.max(slice.start_micros), end.min(slice.end_micros))).filter(|(start, end)| start < end);
        let merged = crate::write::mem_buffer::merge_ranges(self.dirty.iter().copied().chain(clipped).collect());
        std::mem::replace(&mut self.dirty, merged) != self.dirty
    }

    /// Move to `state`, stamping `pended_unix_ms` only when this REOPENS a finished unit.
    /// Failures and restart requeues keep the stamp, so a unit stuck in them keeps aging.
    fn set_state(&mut self, state: TaskState) {
        if state.is_active() && !self.state.is_active() {
            self.pended_unix_ms = Some(u64::try_from(crate::support::now_micros().div_euclid(1_000)).unwrap_or_default());
        }
        self.state = state;
    }
}

/// The file set behind a unit's byte estimate, so a fusion group can be priced
/// by DISTINCT file set instead of by summing prorated members. Prorating is
/// right for ONE unit and wrong the moment `coarsen_to_width` sums siblings:
/// pruning is row-group granular, so children reading the same files are one
/// scan. Partial overlap counts twice — the safe direction.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct InputFootprint {
    /// Hash of the live file paths the slice overlaps.
    pub fp: u64,
    /// Decoded, projected bytes of that whole set — one scan, unprorated.
    pub whole_file_bytes: u64,
    /// How many files. For file hygiene this IS the benefit: a consolidation
    /// removes them and leaves one. Zero means "unknown", which orders last.
    #[serde(default)]
    pub files: u32,
}

impl InputFootprint {
    /// Fingerprint a selected file set. Order-independent, since a snapshot's
    /// file order is not stable.
    ///
    /// FROZEN HASH: persisted in the task journal, so changing it makes every
    /// in-flight unit's footprint stop matching its own journal entry.
    pub fn new<I: IntoIterator<Item = S>, S: AsRef<str>>(paths: I, whole_file_bytes: u64) -> Self {
        use std::hash::{Hash, Hasher};
        let (fp, files) = paths.into_iter().fold((0u64, 0u32), |(acc, count), path| {
            let mut hasher = std::collections::hash_map::DefaultHasher::new();
            path.as_ref().hash(&mut hasher);
            (acc ^ hasher.finish(), count.saturating_add(1))
        });
        Self { fp, whole_file_bytes, files }
    }
}

/// A rollup unit's last committed output: its publication and the exact tier files it added.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct BuiltOutput {
    pub publication: Publication,
    pub paths: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct PublicationEvidence {
    pub content_fp: u64,
    pub measures: Vec<String>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
pub struct Publication {
    pub source_fingerprint: u64,
    pub generation: String,
    pub rows: u64,
    /// The source DATE partition's `num_records` sum when this slice was built,
    /// mirroring [`TAG_SOURCE_ROWS`]. `None` cannot be verified by the read
    /// path, so such slices read raw until the coordinator republishes.
    #[serde(default)]
    pub source_rows: Option<u64>,
    /// Mirrors [`TAG_SOURCE_ROWS_BELOW`]: the same count over only the files
    /// wholly below the slice's end. `default` so journals written before the
    /// field deserialize as `None` and fall back to the whole-partition compare.
    #[serde(default)]
    pub source_rows_below: Option<u64>,
    /// Also recorded for zero-row output, where no Add tags can carry the proof.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence: Option<PublicationEvidence>,
}

/// What one fusion bucket would cost to scan, accumulated member by member.
/// Members naming the same [`InputFootprint`] are charged ONCE — they re-read
/// the same row groups; members with no footprint keep the summed price.
#[derive(Default)]
struct GroupPrice {
    /// Distinct footprints, each charged its unprorated whole-file cost.
    distinct: HashMap<u64, InputFootprint>,
    /// Members with nothing better to say than their prorated share.
    unpriced_bytes: u64,
    unpriced_members: usize,
    /// Every member's own estimate, summed — reported so a pass can tell whether
    /// footprint pricing changed anything.
    summed_bytes: u64,
    /// How many units this bucket holds, which is what `over_budget` reports.
    members: usize,
    /// The OLDEST member's creation time; the fused unit inherits its members'
    /// work and must inherit their age with it. `Option`, not a bare `u64`: a
    /// `Default` of 0 would min-fold to the epoch and make every fused unit
    /// permanently the oldest thing in the queue.
    oldest: Option<u64>,
    /// Every member's [`MaintenanceTask::required`] span.
    required: Vec<(i64, i64)>,
}

impl GroupPrice {
    fn add(&mut self, task: &MaintenanceTask) {
        self.summed_bytes = self.summed_bytes.saturating_add(task.estimated_decoded_bytes);
        self.members += 1;
        self.oldest = Some(self.oldest.unwrap_or(u64::MAX).min(task.created_unix_ms));
        self.required.extend(task.required());
        if let Some(input) = task.input {
            self.distinct.insert(input.fp, input);
        } else {
            self.unpriced_bytes = self.unpriced_bytes.saturating_add(task.estimated_decoded_bytes);
            self.unpriced_members += 1;
        }
    }

    /// Each distinct footprint charged its unprorated whole-file cost, once.
    fn priced(&self) -> u64 {
        self.distinct.values().fold(0, |total, input| total.saturating_add(input.whole_file_bytes))
    }

    fn bytes(&self) -> u64 {
        self.priced().saturating_add(self.unpriced_bytes)
    }

    /// Bound the price by what the partition can actually decode to. Applied to
    /// `unpriced_bytes` only — that is the term that double-counts, since
    /// footprint-priced members are already charged once each.
    fn cap_at(&mut self, ceiling: u64) {
        self.unpriced_bytes = self.unpriced_bytes.min(ceiling.saturating_sub(self.priced().min(ceiling)));
    }

    fn unanimous_input(&self) -> Option<InputFootprint> {
        self.distinct.values().exactly_one().ok().copied().filter(|_| self.unpriced_members == 0)
    }
}

/// A child must shed at least this much of what its parent measured for the
/// next bisection to be worth minting units for. Bisection halves the WIDTH, so
/// the model expects ~50%; anything above this is the row-group floor.
const SPLIT_MUST_SHED_NUMERATOR: u64 = 3;
const SPLIT_MUST_SHED_DENOMINATOR: u64 = 4;

/// Whether halving the width bought enough to justify halving it again. `None`
/// (no parent evidence) always splits. Two-sided on purpose: a child preflight
/// LARGER than its parent also splits, establishing a new baseline.
fn split_sheds_enough(parent_measured_bytes: Option<u64>, observed_bytes: u64) -> bool {
    split_sheds_enough_at(parent_measured_bytes, observed_bytes, SPLIT_MUST_SHED_NUMERATOR, SPLIT_MUST_SHED_DENOMINATOR)
}

/// The shed test at an arbitrary ratio, so the simulator's threshold sweep runs
/// this function rather than a copy of it.
pub fn split_sheds_enough_at(parent_measured_bytes: Option<u64>, observed_bytes: u64, numerator: u64, denominator: u64) -> bool {
    let Some(parent) = parent_measured_bytes else { return true };
    observed_bytes > parent || observed_bytes.saturating_mul(denominator) < parent.saturating_mul(numerator)
}

/// Split a unit that does not fit, **one level per call**. A unit already at the
/// bisection floor is divided by a stable hash of the complete dedup key;
/// callers must apply `hash(key) % hash_shards == hash_shard` before
/// deduplication. One level, not a subtree, so every width gets re-measured.
pub fn byte_bounded_units(task: &MaintenanceTask, observed_or_estimated_bytes: u64) -> Vec<MaintenanceTask> {
    if observed_or_estimated_bytes <= MAX_DECODED_BYTES {
        return vec![MaintenanceTask { estimated_decoded_bytes: observed_or_estimated_bytes, ..task.clone() }];
    }
    if let Some(children) = bisect_time_unit(task, observed_or_estimated_bytes) {
        return children.into();
    }

    let shards_u64 = observed_or_estimated_bytes.div_ceil(MAX_DECODED_BYTES).max(2);
    let shards = u32::try_from(shards_u64).unwrap_or(u32::MAX);
    let per_shard = observed_or_estimated_bytes.div_ceil(u64::from(shards));
    (0..shards).map(|hash_shard| MaintenanceTask { hash_shard, hash_shards: shards, estimated_decoded_bytes: per_shard, ..task.clone() }).collect()
}

/// Bisect time independently of whether a byte estimate exceeds the budget.
fn bisect_time_unit(task: &MaintenanceTask, observed_or_estimated_bytes: u64) -> Option<[MaintenanceTask; 2]> {
    // Bisection stops at the width where a slice stops shedding FILES. A dedup
    // unit's cost is its whole PARTITION, so halving time below a slice sheds
    // nothing; below the floor, shard by KEY instead.
    //
    // A rollup tier's rows are its grain's FINAL states under one (timestamp, id), and the
    // tier read keeps one per key, so a sub-grain child would publish a partial that
    // undercounts. Its floor and cut alignment are the grain; at the floor it runs whole.
    let (bisect_floor, align) = match task.key.operation {
        Operation::Dedup => (NORMAL_SLICE_MICROS, MIN_SLICE_MICROS),
        _ => (task.key.rollup_grain(), task.key.rollup_grain()),
    };
    let (start, end, width) = (task.key.slice.start_micros, task.key.slice.end_micros, task.key.slice.width());
    let midpoint = (start.saturating_add(width / 2) / align) * align;
    if width <= bisect_floor || midpoint <= start || midpoint >= end {
        return None;
    }
    let left_bytes = ((u128::from(observed_or_estimated_bytes) * u128::try_from(midpoint - start).unwrap_or(0)) / u128::try_from(width).unwrap_or(1)) as u64;
    let child = |slice, estimated_decoded_bytes| MaintenanceTask { key: TaskKey { slice, ..task.key.clone() }, estimated_decoded_bytes, ..task.clone() };
    Some([
        child(TimeSlice { start_micros: start, end_micros: midpoint }, left_bytes),
        child(TimeSlice { start_micros: midpoint, end_micros: end }, observed_or_estimated_bytes.saturating_sub(left_bytes)),
    ])
}

#[derive(Clone, Copy)]
enum SplitTrigger {
    Preflight(u64),
    /// Rollup aggregate state priced from a prior publication's rows: it halves with
    /// the width whether or not the input sheds files. Carries the input bytes.
    State(u64),
    RepeatedFailure,
}

/// Admission policy only: neither state certifies stored rollup output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum RollupBuildPolicy {
    Paused,
    ResumeFrom { start_micros: i64 },
}

/// Operator-visible local override. Parent policies still apply to every state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(tag = "state", content = "policy", rename_all = "snake_case")]
pub(crate) enum RollupPolicyStatus {
    NoOverride,
    Pending(RollupBuildPolicy),
    Durable(RollupBuildPolicy),
}

pub(crate) struct RollupPolicyView {
    pub table: String,
    pub parent: Option<String>,
    pub status: RollupPolicyStatus,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
struct Snapshot {
    version: u32,
    tasks: Vec<MaintenanceTask>,
    source_cursors: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    rollup_policies: BTreeMap<String, RollupBuildPolicy>,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum JournalRecord {
    // Boxed for variant-size parity: a task is ~330 bytes against a tombstone's
    // ~60, and every record in a checkpoint stream pays the larger. `Box<T>`
    // serializes transparently, so the wire format is unchanged.
    Task(Box<MaintenanceTask>),
    SourceCursor {
        source: String,
        delta_version: u64,
    },
    /// This task no longer exists. Without a tombstone the WAL is upsert-only,
    /// so a removal would be undone by the next restart.
    Removed(TaskKey),
    RollupPolicy {
        table: String,
        policy: RollupBuildPolicy,
    },
}

/// A snapshot cloned under the journal lock, written without it.
#[must_use = "a taken compaction must be finished, or the journal never compacts again"]
pub struct CompactJob {
    durable: Snapshot,
    path: PathBuf,
    /// The WAL length the snapshot covers; later records survive the rewrite.
    wal_len: u64,
}

impl CompactJob {
    /// Serialize and atomically replace the snapshot. Takes no journal lock.
    pub fn write(&self) -> anyhow::Result<()> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)?;
        }
        crate::support::without_blocking_the_worker(|| {
            let bytes = serde_json::to_vec(&self.durable)?;
            crate::write::wal::write_atomic_with(&self.path, true, |file| file.write_all(&bytes))?;
            Ok(())
        })
    }
}

/// Crash-safe task journal. `checkpoint` uses fsync + atomic rename, so a failed
/// completion checkpoint causes redundant work, never missing work.
#[derive(Debug)]
pub struct TaskJournal {
    path: PathBuf,
    wal_path: PathBuf,
    /// Start of a failed append, retained until retry removes its partial bytes.
    /// Complete records awaiting fsync do not need rollback.
    incomplete_append: Option<u64>,
    /// The WAL crossed [`JOURNAL_COMPACT_BYTES`]; the next [`Self::begin_compact`] owes a snapshot.
    compact_due: bool,
    /// A [`CompactJob`] is out, writing its snapshot without the lock. One at a time: the
    /// second would cut a WAL prefix the first already rewrote.
    compacting: bool,
    snapshot: Snapshot,
    /// Stable indices into `snapshot.tasks`. Tasks are never removed, so point
    /// updates and WAL replay stay O(1) even with a production-sized backlog.
    task_indices: HashMap<TaskKey, usize>,
    /// Unfinished keys and possible claim candidates, so checks do not walk the dead.
    /// Running base work must remain indexed until its dependency is complete.
    ///
    /// Prod 2026-09-20 held 93,326 Complete tasks against 857 Pending, and
    /// `claim_next` filtered all 94,349 of them on every pass — three passes, 219
    /// claims/sec, 4.7 ms each, the journal mutex busy 41% of wall-clock. The
    /// completed ones are retained on purpose (`dependencies_complete` proves base
    /// coverage from them) but they have no business in the CLAIM scan.
    ///
    /// Deliberately PERMISSIVE: an entry that is no longer claimable is filtered
    /// out as before and costs one lookup, whereas a MISSING entry would silently
    /// strand a unit forever. So every transition into a claimable state inserts,
    /// and removal is lazy. `reconcile_claimable` re-derives the set and counts
    /// divergence, so a missed insert is loud rather than invisible.
    /// Keyed by operation because a claim only ever wants one of them: a single
    /// set made every claim walk all six lanes' keys to use a sixth of them.
    claimable: std::collections::BTreeMap<Operation, std::collections::BTreeSet<TaskKey>>,
    /// Every `BaseRollup` slice per `(source, project_id, physical_table)`, with the
    /// widest seen, so a derived unit's dependency check reads only overlapping
    /// parents rather than the journal. Sound because every new key reaches
    /// `mark_dirty` and load rebuilds it; removal is lazy — a stale slice
    /// resolves to no task and is skipped.
    base_slices: HashMap<(String, String, String), (i64, std::collections::BTreeSet<TimeSlice>)>,
    /// Bumped when a BULK rank input changes (`tier_holes`, `untagged_cells`),
    /// invalidating every memoised [`Rank`] at once. Those sets are replaced
    /// WHOLESALE, so there is nothing finer to track, and a counter cannot be
    /// wrong the way a per-cell invalidation list can.
    rank_generation: u64,
    /// Separate from `rank_generation` — see [`TaskJournal::dedup_generation_for`].
    dedup_generation: u64,
    /// Reused across claims so the hot path allocates nothing. Holds indices,
    /// not references, so it can live on `self` while the walk borrows the tasks.
    claim_scratch: Vec<(Rank, usize, bool, bool)>,
    /// Writes mint BASE rollup units in whole hours (`timefusion_rollup_hour_units`).
    /// Bisection still floors at the grain, so an hour too big for one unit splits as before.
    pub(crate) base_hour_units: bool,
    dirty_tasks: HashSet<TaskKey>,
    /// Keys removed since the last write, pending a `Removed` tombstone.
    removed_tasks: HashSet<TaskKey>,
    dirty_cursors: HashSet<String>,
    dirty_rollup_policies: HashSet<String>,
    /// When the gauges were last recomputed, so `checkpoint` does not rescan the
    /// whole task list on every claim and completion.
    stats_published_at: Option<std::time::Instant>,
    fair_cursors: HashMap<Operation, String>,
    /// Required-parent coverage, reconstructed by the census rather than journalled.
    /// Ranges are merged on publication and narrowed by source invalidation.
    base_tier_ready: BaseTierCoverage,
    /// `(source, project_id, physical_table, date)` where the tier is MISSING.
    /// `scheduling_class` ranks a hole ahead of a re-derive; otherwise sealed
    /// rollup work is strictly newest-first and the claim never walks back far
    /// enough to reach an old hole. Runtime only.
    tier_holes: HashSet<(String, String, String, String)>,
    /// `(source, project, tier table, date)` for partitions still holding tier
    /// files with NO identity tags — ranked like `tier_holes`, because such a
    /// file cannot be certified or retired until something republishes the
    /// partition. Kept separate because the two are published by different
    /// passes and a wholesale replace by either would erase the other's evidence.
    untagged_cells: HashSet<(String, String, String, String)>,
    /// Rotates so a fixed share of claims is reserved for sealed work. Runtime only.
    claim_tick: u64,
    /// Last observed `eligible_watermark_lag_seconds`; read by `claim_next` to
    /// decide whether the sealed reservation can still be afforded. Atomic
    /// because `publish_statistics` takes `&self`; runtime only.
    frontier_lag_secs: AtomicU64,
    /// Boundary micros of COMPLETED Dedup slices, per project then source, so
    /// `rank` can prefer the pending slice that EXTENDS a completed run.
    /// Runtime only. Nested maps (not a tuple key) so the lookup in `rank`
    /// borrows `&str`.
    dedup_complete_edges: HashMap<String, HashMap<String, HashSet<i64>>>,
    /// `(operation, allow_quarantined)` whose last claim found nothing, until when.
    /// Every idle worker polls every lane each second under the journal mutex, and
    /// a walk that finds nothing finds nothing again until the queue or the clock
    /// moves or more CPU becomes available. Runtime only.
    idle_claims: HashMap<(Operation, bool), (i64, ClaimBudget)>,
}

/// Ensures a claimed task cannot remain stuck in `Running` when its worker
/// returns early through an unexpected error. Expected retry, split, and
/// completion paths change the state before this guard is dropped.
pub struct TaskLease {
    journal: Arc<Mutex<TaskJournal>>,
    key: TaskKey,
    /// Teardown signal. The unstarted release is scoped to SHUTDOWN and nothing
    /// else: a unit that errors through `?` also reaches `Drop` with no recorded
    /// failure, and refunding its attempt would retry it with no backoff at all.
    shutdown: tokio_util::sync::CancellationToken,
    started_micros: i64,
    /// Why the unit is about to fail, when the failing path knows. Errors leave
    /// a run function through `?` and reach [`Drop`] carrying nothing, so
    /// without this `abandon_running` would treat a deterministic plan error
    /// like a timeout and bisect it. Mutex, not `RefCell`, to stay `Send`.
    failure: Mutex<Option<String>>,
}

impl TaskLease {
    pub fn new(journal: Arc<Mutex<TaskJournal>>, key: TaskKey, shutdown: tokio_util::sync::CancellationToken) -> Self {
        Self { journal, key, shutdown, started_micros: crate::support::now_micros(), failure: Mutex::new(None) }
    }

    /// Annotate the error on its way out: `lease.note_failure(error)?`.
    pub fn note_failure<E: std::fmt::Display>(&self, error: E) -> E {
        *lock(&self.failure) = Some(error.to_string());
        error
    }
}

impl Drop for TaskLease {
    fn drop(&mut self) {
        let mut journal = crate::observability::Watched::new("journal_lease_hold", crate::support::lock_off_worker(&self.journal));
        // Emitted from the RAII lease rather than `complete()` so no early
        // return can skip it. `Running` here means the unit died without
        // recording anything and is abandoned below.
        let outcome = journal.state(&self.key);
        let ran_micros = crate::support::now_micros().saturating_sub(self.started_micros);
        let failure = self.failure.get_mut().unwrap_or_else(std::sync::PoisonError::into_inner).take();
        tracing::info!(
            operation = ?self.key.operation, table = %self.key.physical_table, project_id = %self.key.project_id,
            slice_start = self.key.slice.start_micros, slice_end = self.key.slice.end_micros,
            outcome = ?outcome, ran_secs = ran_micros / 1_000_000,
            // What the unit READ, not what it changed.
            input_files = journal.input_files(&self.key),
            // A unit that died through `?` is still Running; its noted failure is the reason.
            retry_reason = journal.task(&self.key).and_then(|task| task.retry_reason.as_deref()).or(failure.as_deref()),
            event = "maintenance_task_finished"
        );
        crate::observability::record_maintenance_lease(self.key.operation, outcome, (ran_micros / 1_000).max(0) as u64);
        if outcome == Some(TaskState::Running) {
            // A unit that never started is not a worker failure. `mark_running`
            // already charged it an attempt and `abandon_running` would charge a
            // `worker_error` and a backoff on top — then SPLIT it at two attempts
            // and quarantine it at `QUARANTINE_ATTEMPTS`. The database restarts a
            // couple of times a day, so without this a unit merely UNLUCKY with
            // deploys is punished as if it had repeatedly failed.
            // SHUTDOWN ONLY, and only with nothing written. A unit that errors
            // through `?` reaches here with no recorded failure too, so without the
            // teardown check this would refund its attempt and re-run it with no
            // backoff — a hot loop. `None` progress means we are outside a unit
            // scope, read as "it ran": never guess a unit into a free retry.
            let did_no_work = crate::database::maintain::current_unit_progress() == Some(0);
            let what = if failure.is_none() && did_no_work && self.shutdown.is_cancelled() {
                journal.release_unstarted(&self.key);
                "unstarted maintenance task release"
            } else {
                journal.abandon_running(&self.key, crate::support::now_micros(), failure.as_deref());
                "maintenance task lease recovery"
            };
            if let Err(error) = journal.checkpoint() {
                tracing::error!(error = %error, task = ?self.key, "failed to checkpoint {what}");
            }
        }
    }
}

pub struct Invalidation<'a> {
    pub source_table: &'a str,
    pub rollup_table: &'a str,
    pub source: &'a str,
    pub project_id: &'a str,
    pub start_micros: i64,
    pub end_micros: i64,
    pub observed_at_micros: i64,
    pub derived: bool,
    /// Mint once per source, never for a self-authored DV-only wave.
    pub mint_dedup: bool,
    /// DV-dedup masks only losers, so every rollup is unchanged.
    pub mint_rollup: bool,
}

#[cfg(test)]
thread_local! {
    /// Tasks `dependencies_complete` examined — pins its cost shape in tests.
    static DEPENDENCY_VISITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
    /// Claimable lists `claim_next` walked — pins that an idle claim is O(1).
    static CLAIM_WALKS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Insert or replace a task by key, keeping `indices` in step with `tasks`.
/// A free function so WAL replay in [`TaskJournal::load`], which runs before
/// there is a `Self`, shares one definition with every other insert site.
fn insert_task(tasks: &mut Vec<MaintenanceTask>, indices: &mut HashMap<TaskKey, usize>, task: MaintenanceTask) {
    match indices.get(&task.key).copied() {
        // A build stamp is history of the KEY, so a replacement (a fusion over a built
        // day) must not reset the sealed rebuild interval.
        Some(index) => tasks[index] = MaintenanceTask { built_micros: task.built_micros.or(tasks[index].built_micros), ..task },
        None => {
            indices.insert(task.key.clone(), tasks.len());
            tasks.push(task);
        }
    }
}

impl TaskJournal {
    // Markers are versioned: bump the suffix to re-run a one-shot migration.
    const BOOTSTRAP_BACKLOG_MIGRATION: &'static str = "__maintenance_bootstrap_backlog_v3";
    const BOOTSTRAP_BACKLOG_LIMIT: usize = 100_000;
    const COARSE_BACKFILL_MIGRATION: &'static str = "__maintenance_coarse_backfill_v2";
    const STALE_ESTIMATE_MIGRATION: &'static str = "__maintenance_stale_estimate_v2";
    /// Re-enqueue of a measured list of damaged (project, date) cells. Its
    /// cursor counts a CONSUMED PREFIX — a one-shot cursor would force the whole
    /// list into one planner pass, which truncates it and drops the tail
    /// permanently.
    pub const DAMAGE_REPAIR_MIGRATION: &'static str = "__maintenance_damage_repair_v2";
    /// See [`TaskJournal::reset_repair_attempts`].
    const REPAIR_SINGLE_PASS_MIGRATION: &'static str = "__maintenance_repair_single_pass_v1";
    /// See [`TaskJournal::retire_drain_backlog`].
    const DRAIN_INCIDENT_RETIRE_MIGRATION: &'static str = "__maintenance_drain_incident_retire_v1";
    /// See [`TaskJournal::retire_unfinished_fusions`].
    const UNFINISHED_FUSION_RETIRE_MIGRATION: &'static str = "__maintenance_unfinished_fusion_retire_v1";

    pub fn load(data_dir: &Path) -> anyhow::Result<Self> {
        let path = crate::write::wal::meta_path(data_dir, "maintenance_tasks.json");
        let wal_path = crate::write::wal::meta_path(data_dir, "maintenance_tasks.wal");
        let mut snapshot = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice::<Snapshot>(&bytes)?,
            Err(error) if error.kind() == ErrorKind::NotFound => Snapshot { version: JOURNAL_VERSION, ..Snapshot::default() },
            Err(error) => return Err(error.into()),
        };
        anyhow::ensure!(
            matches!(snapshot.version, JOURNAL_VERSION | ROLLUP_POLICY_VERSION),
            "unsupported maintenance task journal version {}",
            snapshot.version
        );
        // Every record ends in a newline. Discard only a torn final record; all
        // earlier records were fsynced before the caller acknowledged the
        // invalidation or publication that produced them.
        let mut task_indices = snapshot.tasks.iter().enumerate().map(|(index, task)| (task.key.clone(), index)).collect::<HashMap<_, _>>();
        let bytes = match fs::read(&wal_path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let valid_end = bytes.iter().rposition(|byte| *byte == b'\n').map_or(0, |index| index + 1);
        for line in bytes[..valid_end].split_inclusive(|byte| *byte == b'\n') {
            let record = serde_json::from_slice::<JournalRecord>(&line[..line.len() - 1])?;
            match record {
                JournalRecord::RollupPolicy { table, policy } => {
                    snapshot.rollup_policies.insert(table, policy);
                    snapshot.version = ROLLUP_POLICY_VERSION;
                }
                JournalRecord::Task(task) => insert_task(&mut snapshot.tasks, &mut task_indices, *task),
                JournalRecord::SourceCursor { source, delta_version } => {
                    snapshot.source_cursors.entry(source).and_modify(|cursor| *cursor = (*cursor).max(delta_version)).or_insert(delta_version);
                }
                // `swap_remove` keeps this O(1); snapshot ORDER carries no
                // meaning, since every consumer sorts or filters.
                JournalRecord::Removed(key) => {
                    if let Some(index) = task_indices.remove(&key) {
                        snapshot.tasks.swap_remove(index);
                        if let Some(moved) = snapshot.tasks.get(index) {
                            task_indices.insert(moved.key.clone(), index);
                        }
                    }
                }
            }
        }
        if valid_end < bytes.len() {
            // Only after the complete prefix validates: otherwise preserve the
            // corrupt evidence. Appending to this tail would corrupt the next record.
            let len = u64::try_from(valid_end)?;
            crate::support::without_blocking_the_worker(|| -> std::io::Result<()> {
                let wal = OpenOptions::new().write(true).open(&wal_path)?;
                wal.set_len(len)?;
                wal.sync_all()
            })?;
            tracing::warn!(
                discarded_bytes = bytes.len() - valid_end,
                path = %wal_path.display(),
                event = "maintenance_journal_torn_tail_discarded"
            );
        }
        let mut journal = Self {
            path,
            wal_path,
            incomplete_append: None,
            compact_due: false,
            compacting: false,
            snapshot,
            task_indices,
            dirty_tasks: HashSet::new(),
            removed_tasks: HashSet::new(),
            dirty_cursors: HashSet::new(),
            dirty_rollup_policies: HashSet::new(),
            stats_published_at: None,
            fair_cursors: HashMap::new(),
            base_tier_ready: HashMap::new(),
            tier_holes: HashSet::new(),
            untagged_cells: HashSet::new(),
            claimable: std::collections::BTreeMap::new(),
            base_slices: HashMap::new(),
            rank_generation: 0,
            dedup_generation: 0,
            claim_scratch: Vec::new(),
            base_hour_units: false,
            claim_tick: 0,
            frontier_lag_secs: AtomicU64::new(0),
            dedup_complete_edges: HashMap::new(),
            idle_claims: HashMap::new(),
        };
        journal.rebuild_dedup_edges();
        journal.rebuild_claimable();
        for task in &journal.snapshot.tasks {
            Self::index_base_slice(&mut journal.base_slices, &task.key);
        }
        Ok(journal)
    }

    /// Has this one-shot migration already consumed its cursor?
    fn migration_done(&self, marker: &str) -> bool {
        self.snapshot.source_cursors.get(marker).copied().unwrap_or_default() >= 1
    }

    /// Consume a one-shot migration's cursor.
    fn mark_migration_done(&mut self, marker: &str) {
        self.snapshot.source_cursors.insert(marker.to_owned(), 1);
        self.dirty_cursors.insert(marker.to_owned());
    }

    /// Run a one-shot migration whose cursor is unspent, consuming the cursor
    /// only after `migrate` has run. `None` from `migrate` leaves it UNSPENT.
    fn run_once(&mut self, marker: &str, migrate: impl FnOnce(&mut Self) -> Option<usize>) -> Option<usize> {
        if self.migration_done(marker) {
            return None;
        }
        let done = migrate(self)?;
        self.mark_migration_done(marker);
        Some(done)
    }

    /// Apply `edit` to every task `select` accepts, marking each dirty and
    /// returning how many changed.
    fn edit_tasks(&mut self, select: impl Fn(&MaintenanceTask) -> bool, mut edit: impl FnMut(&mut MaintenanceTask)) -> usize {
        self.idle_claims.clear();
        let edited: Vec<TaskKey> = self
            .snapshot
            .tasks
            .iter_mut()
            .filter(|task| select(task))
            .map(|task| {
                edit(task);
                task.key.clone()
            })
            .collect();
        let changed = edited.len();
        edited.into_iter().for_each(|key| self.mark_dirty(key));
        changed
    }

    /// Rebuild the completed-dedup boundary index from the snapshot. Called
    /// once at load; `note_dedup_edges` maintains it incrementally after that.
    fn rebuild_dedup_edges(&mut self) {
        self.dedup_generation = self.dedup_generation.wrapping_add(1);
        self.dedup_complete_edges.clear();
        let edges = &mut self.dedup_complete_edges;
        self.snapshot
            .tasks
            .iter()
            .filter(|task| task.key.operation == Operation::Dedup && task.state == TaskState::Complete)
            .for_each(|task| Self::insert_dedup_edges(edges, &task.key));
    }

    /// Record a completed Dedup slice's boundaries so `rank` can prefer the
    /// pending slice that EXTENDS a completed run. Insert-only and advisory: a
    /// stale edge is only an ordering preference, never a correctness input.
    fn note_dedup_edges(&mut self, key: &TaskKey) {
        if key.operation == Operation::Dedup {
            self.dedup_generation = self.dedup_generation.wrapping_add(1);
            Self::insert_dedup_edges(&mut self.dedup_complete_edges, key);
        }
    }

    fn insert_dedup_edges(map: &mut HashMap<String, HashMap<String, HashSet<i64>>>, key: &TaskKey) {
        let edges = map.entry(key.project_id.clone()).or_default().entry(key.source.clone()).or_default();
        edges.extend([key.slice.start_micros, key.slice.end_micros]);
    }

    /// Supersede unpublished rollup units that do not span whole grains (the sub-hour
    /// fragments of an hour tier) and replace them with the aligned units containing them.
    /// Completed publications are not rewritten.
    pub fn migrate_sub_grain_slices(&mut self) -> usize {
        let mut replacements: HashMap<TaskKey, (i64, u64, u64)> = HashMap::new();
        let migrated = self.edit_tasks(
            |task| {
                // A SPLIT CHILD is not a legacy fragment: collapsing one back to its
                // hour erases the bisection ladder and re-enqueues the parent key,
                // which `enqueue_inner` resurrects to Pending — an endless loop.
                // `parent_measured_bytes` is set only by `split_time_task`, so it is
                // the exact discriminator.
                task.key.grain_aligned() != task.key && task.parent_measured_bytes.is_none() && task.state.is_active()
            },
            |task| {
                let key = task.key.grain_aligned();
                replacements
                    .entry(key)
                    .and_modify(|(deadline, estimate, created)| {
                        *deadline = (*deadline).min(task.deadline_micros);
                        *estimate = estimate.saturating_add(task.estimated_decoded_bytes);
                        *created = (*created).min(task.created_unix_ms);
                    })
                    .or_insert((task.deadline_micros, task.estimated_decoded_bytes, task.created_unix_ms));
                task.state = TaskState::Superseded;
                task.retry_reason = Some("migrated_to_aligned_hour_slice".to_owned());
            },
        );
        for (key, (deadline, estimate, created)) in replacements {
            self.enqueue(key, deadline, estimate, created);
        }
        migrated
    }

    /// Remove the one-time global backlog produced by the original cursor
    /// bootstrap. Dropping unfinished entries is correctness-safe: those slices
    /// stay uncovered and reads fall back to raw data until a planner re-enqueues.
    pub fn migrate_bootstrap_backlog(&mut self) -> Option<usize> {
        self.migrate_bootstrap_backlog_with_limit(Self::BOOTSTRAP_BACKLOG_LIMIT)
    }

    fn migrate_bootstrap_backlog_with_limit(&mut self, limit: usize) -> Option<usize> {
        self.run_once(Self::BOOTSTRAP_BACKLOG_MIGRATION, |journal| {
            Some(if journal.snapshot.tasks.len() > limit { journal.retain_tasks(|task| task.state == TaskState::Complete) } else { 0 })
        })
    }

    /// One-shot: forget every stored byte estimate. Zero is what a freshly
    /// minted unit carries — the claim-time preflight computes the real estimate
    /// and splits if it must.
    pub fn clear_stale_estimates(&mut self) -> Option<usize> {
        self.run_once(Self::STALE_ESTIMATE_MIGRATION, |journal| {
            let cleared =
                journal.edit_tasks(|task| task.state != TaskState::Complete && task.estimated_decoded_bytes != 0, |task| task.estimated_decoded_bytes = 0);
            journal.dirty_tasks.clear();
            Some(cleared)
        })
    }

    /// One-shot: forget the attempt history of every Repair unit. `attempts >= 2`
    /// QUARANTINES a unit and floors its retry backoff at an hour, so stale
    /// history alone would stall the queue for a week.
    pub fn reset_repair_attempts(&mut self) -> Option<usize> {
        self.run_once(Self::REPAIR_SINGLE_PASS_MIGRATION, |journal| {
            let reset = journal.edit_tasks(
                |task| task.key.operation == Operation::Repair && task.state != TaskState::Complete,
                |task| {
                    task.attempts = 0;
                    task.retry_reason = None;
                    task.deadline_micros = 0;
                },
            );
            // A journal with no repair queue must not spend the one-shot cursor,
            // or a boot that merely preceded the queue consumes the migration.
            (reset > 0).then(|| {
                journal.dirty_tasks.clear();
                reset
            })
        })
    }

    /// Drop queued work and build policies for a rollup tier that is no longer
    /// DECLARED — otherwise tasks queued against a removed or renamed spec stay
    /// claimable forever, and its durable pause outlives it.
    ///
    /// Conservative on purpose, since a false positive deletes live work: only
    /// `_rollup_` table names, only non-Complete tasks, and NOTHING at all when
    /// `declared` is empty (an unloaded registry must not retire the queue).
    pub fn retire_undeclared_tiers(&mut self, declared: &HashSet<String>) -> usize {
        if declared.is_empty() {
            return 0;
        }
        let policies = self.snapshot.rollup_policies.len();
        self.snapshot.rollup_policies.retain(|table, _| declared.contains(table));
        policies - self.snapshot.rollup_policies.len()
            + self.retain_tasks(|task| {
                !(task.key.physical_table.contains("_rollup_") && task.state != TaskState::Complete && !declared.contains(&task.key.physical_table))
            })
    }

    /// How much of `migration`'s ordered repair list `source` has CONSUMED.
    /// A prefix index survives restarts and lets every pass force only what it
    /// can fit. See [`Self::DAMAGE_REPAIR_MIGRATION`].
    pub fn repair_cursor(&self, migration: &str, source: &str) -> usize {
        usize::try_from(self.snapshot.source_cursors.get(&format!("{migration}:{source}")).copied().unwrap_or_default()).unwrap_or(usize::MAX)
    }

    /// Record that `source` has consumed `consumed` entries of `migration`'s list.
    /// Monotonic: callers must only ever move the cursor forward, and must call
    /// this AFTER the enqueue's own checkpoint or work can be lost.
    pub fn advance_repair_cursor(&mut self, migration: &str, source: &str, consumed: usize) -> anyhow::Result<()> {
        let key = format!("{migration}:{source}");
        let consumed = u64::try_from(consumed).unwrap_or(u64::MAX);
        if self.snapshot.source_cursors.get(&key).copied().unwrap_or_default() >= consumed {
            return Ok(());
        }
        self.snapshot.source_cursors.insert(key.clone(), consumed);
        self.dirty_cursors.insert(key);
        self.checkpoint()
    }

    /// One-shot: retire the rollup backlog `3a44fbf3` minted before its revert.
    ///
    /// Those units are DURABLE, so reverting the planner does not stop them: ~2,000
    /// day-wide Dedup/rollup scans over sealed dates kept running on the reverted
    /// image, and their S3 traffic is what pushed fat flush commits past the
    /// watchdog — the 2026-09-22 ingest outage, twice. Retire is safe because the
    /// work is regenerable: when the planner change re-lands (throttled), the same
    /// coverage census re-mints exactly the cells that are still orphaned.
    ///
    /// Selection is by AGE of the DATA, not by mint time: a mint-window test would
    /// also catch frontier units minted by ordinary ingest during the incident,
    /// and those must live. Anything Pending/Retry whose slice ended more than two
    /// days ago is backfill by definition — the frontier re-mints itself within
    /// minutes from live writes, sealed backfill does not.
    pub fn retire_drain_backlog(&mut self, now_micros: i64) -> Option<usize> {
        const SEALED_AGE_MICROS: i64 = 2 * DAY_MICROS;
        self.run_once(Self::DRAIN_INCIDENT_RETIRE_MIGRATION, |journal| {
            Some(journal.retain_tasks(|task| {
                !task.state.is_waiting()
                    || !matches!(task.key.operation, Operation::Dedup | Operation::BaseRollup | Operation::DerivedRollup)
                    || now_micros.saturating_sub(task.key.slice.end_micros) <= SEALED_AGE_MICROS
            }))
        })
    }

    /// Drop the wide Dedup/BaseRollup units fused from not-yet-started cells (see
    /// [`is_sealed`]): each spans a day still being written, retries until it ends,
    /// and blocks every derived hour it overlaps. Writes re-arm the cells they touch,
    /// so nothing is lost.
    pub fn retire_unfinished_fusions(&mut self, now_micros: i64) -> Option<usize> {
        self.run_once(Self::UNFINISHED_FUSION_RETIRE_MIGRATION, |journal| {
            Some(journal.retain_tasks(|task| {
                !task.state.is_waiting()
                    || !matches!(task.key.operation, Operation::Dedup | Operation::BaseRollup)
                    || task.key.slice.width() <= NORMAL_SLICE_MICROS
                    || task.key.slice.end_micros <= now_micros
            }))
        })
    }

    pub fn migrate_fine_grained_backfill(&mut self, now_micros: i64) -> Option<usize> {
        self.run_once(Self::COARSE_BACKFILL_MIGRATION, |journal| {
            Some(journal.retain_tasks(|task| {
                task.state == TaskState::Complete
                    || !matches!(task.key.operation, Operation::Dedup | Operation::BaseRollup | Operation::DerivedRollup | Operation::HotPacking)
                    || !is_sealed(task.key.slice, now_micros)
                    // A day-sized unit is what replaces these; anything already that
                    // wide came from the coarse planner and must survive.
                    || task.key.slice.width() >= DAY_MICROS
            }))
        })
    }

    /// Collapse a sealed day's leftover ten-minute units into one day unit, as a
    /// cascade over `COARSEN_WIDTHS`: a span lands at the widest width whose
    /// estimate fits the decode budget.
    ///
    /// Anti-loop guard: a span already covered by a non-complete unit at least
    /// that wide is skipped, otherwise a split parent's children would fuse back
    /// into a unit that splits again forever. The guard is per-width.
    pub fn coarsen_sealed_slices(&mut self, now_micros: i64) -> usize {
        self.coarsen_sealed_slices_reporting(now_micros).total()
    }

    /// `coarsen_sealed_slices`, with the per-stage breakdown of why a pass was
    /// small (blocked vs over-budget vs few candidates).
    pub fn coarsen_sealed_slices_reporting(&mut self, now_micros: i64) -> CoarsenReport {
        self.coarsen_sealed_slices_capped(now_micros, &|_, _, _| None)
    }

    /// `coarsen_sealed_slices_reporting`, with a ceiling on what a partition can
    /// possibly decode to.
    ///
    /// The fit test sums children's WHOLE-FILE `estimated_decoded_bytes`, which
    /// double-count when children re-read one file set. `partition_bytes(project,
    /// source, date)` caps the fused estimate at what the partition actually
    /// holds; `None` keeps the plain summed behaviour, for callers without
    /// storage access.
    pub fn coarsen_sealed_slices_capped(&mut self, now_micros: i64, partition_bytes: &dyn Fn(&str, &str, &str) -> Option<u64>) -> CoarsenReport {
        self.coarsen_sealed_slices_priced(now_micros, partition_bytes, (&|_| None, u64::MAX))
    }

    /// `coarsen_sealed_slices_capped`, also refusing a rollup fusion that its
    /// priced state would split again.
    pub fn coarsen_sealed_slices_priced(
        &mut self, now_micros: i64, partition_bytes: &dyn Fn(&str, &str, &str) -> Option<u64>, state: StatePricing<'_>,
    ) -> CoarsenReport {
        // SUBSUME before fusing: fusion cannot touch a bucket a wider pending
        // unit already covers, so on its own it leaves exactly the redundancy it
        // exists to remove.
        let subsumed = self.subsume_covered_units(now_micros);
        COARSEN_WIDTHS.iter().fold(CoarsenReport { subsumed, ..Default::default() }, |report, &width| {
            report + self.coarsen_to_width_reporting(width, now_micros, partition_bytes, state)
        })
    }

    /// Drop sealed units wholly covered by a WIDER non-complete unit for the
    /// same (table, source, project, operation) — a rollup or dedup unit rebuilds
    /// its entire slice, so the narrow units are the same work listed twice.
    ///
    /// Only NON-COMPLETE covering units subsume: a narrower unit inside a
    /// completed span is a later invalidation that must run.
    fn subsume_covered_units(&mut self, now_micros: i64) -> usize {
        type Group = (String, String, String, Operation);
        let group_of =
            |task: &MaintenanceTask| -> Group { (task.key.physical_table.clone(), task.key.source.clone(), task.key.project_id.clone(), task.key.operation) };
        // For each subsume width, the buckets wholly inside some non-complete
        // unit STRICTLY wider than it.
        let mut covered: [HashSet<(Group, i64)>; SUBSUME_WIDTHS.len()] = Default::default();
        // Pending/Retry/Running only. Excluding Superseded is load-bearing:
        // `split_time_task` supersedes an oversized unit and replaces it with
        // children tiling its range, so a superseded parent subsuming its own
        // children would delete exactly the work the split just created.
        for task in self.snapshot.tasks.iter().filter(|task| task.state.is_active()) {
            let group = group_of(task);
            let (start, end) = (task.key.slice.start_micros, task.key.slice.end_micros);
            for (index, &width) in SUBSUME_WIDTHS.iter().enumerate().filter(|&(_, &width)| task.key.slice.width() > width) {
                let buckets = std::iter::successors(Some(start.div_euclid(width) * width), |bucket| Some(bucket.saturating_add(width)))
                    .take_while(|bucket| bucket.saturating_add(width) <= end)
                    .filter(|bucket| *bucket >= start);
                covered[index].extend(buckets.map(|bucket| (group.clone(), bucket)));
            }
        }
        // Damage repairs are exempt, as in fusion: the unit is sized to one
        // file's uncovered span and a wider unit does NOT replace it.
        let damaged = self.untagged_cells.clone();
        let is_damage = |task: &MaintenanceTask| Self::cell_of(task).is_some_and(|cell| damaged.contains(&cell));
        self.retain_tasks(|task| {
            // A covering task does not carry this retry's failure history or deadline.
            if task.state != TaskState::Pending || !is_sealed(task.key.slice, now_micros) || is_damage(task) {
                return true;
            }
            // The NARROWEST ladder width this unit fits inside, so every unit
            // recorded against it is strictly wider. Taking the widest that fits
            // lets an unaligned unit find the entry its OWN expansion wrote and
            // subsume itself, leaving the cell with nothing queued.
            let Some(index) = SUBSUME_WIDTHS.iter().position(|&width| width >= task.key.slice.width()) else { return true };
            let width = SUBSUME_WIDTHS[index];
            let bucket = task.key.slice.start_micros.div_euclid(width) * width;
            // An unaligned unit can straddle two buckets; one bucket covering it
            // is the claim being made, so check it rather than assume alignment.
            if bucket > task.key.slice.start_micros || task.key.slice.end_micros > bucket.saturating_add(width) {
                return true;
            }
            !covered[index].contains(&(group_of(task), bucket))
        })
    }

    /// One pass of `coarsen_sealed_slices` at a single width: fuses every
    /// strictly-narrower sealed unit in a bucket into one unit of `width`, when
    /// the bucket's estimate fits `MAX_DECODED_BYTES` and nothing at least that
    /// wide already covers it.
    fn coarsen_to_width_reporting(
        &mut self, width: i64, now_micros: i64, partition_bytes: &dyn Fn(&str, &str, &str) -> Option<u64>, (state_price, state_capacity): StatePricing<'_>,
    ) -> CoarsenReport {
        let bucket_of = |start: i64| start.div_euclid(width) * width;
        // DAMAGE REPAIR IS NEVER COARSENED: a repair unit is sized to one file's
        // uncovered span, so fusing it destroys the only work that can close
        // that hole. Cloned, not borrowed: this pass mutates `self` further down.
        let untagged_cells = self.untagged_cells.clone();
        let coarsenable = |task: &MaintenanceTask| {
            matches!(task.key.operation, Operation::Dedup | Operation::BaseRollup | Operation::DerivedRollup | Operation::HotPacking)
                && task.state == TaskState::Pending
                && is_sealed(task.key.slice, now_micros)
                && task.key.slice.width() < width
                && !Self::cell_of(task).is_some_and(|cell| untagged_cells.contains(&cell))
        };
        // Running and Retry units block every overlapping bucket: a retry owns a
        // deadline and failure history that fusing would reset. Pending units
        // block buckets already covered at this width or wider.
        let group_of = |task: &MaintenanceTask, bucket: i64| {
            (task.key.physical_table.clone(), task.key.source.clone(), task.key.project_id.clone(), task.key.operation, bucket)
        };
        let own_group = |task: &MaintenanceTask| group_of(task, bucket_of(task.key.slice.start_micros));
        let blocks_bucket = |task: &MaintenanceTask| match task.state {
            TaskState::Running | TaskState::Retry => true,
            TaskState::Pending => task.key.slice.width() >= width,
            // Superseded must NOT block, or superseded ancestors would block
            // every fusion width while none may subsume, stranding their
            // descendants forever. The budget test below is the anti-loop guard.
            TaskState::Superseded | TaskState::Complete => false,
        };
        let blocked: HashSet<_> = self
            .snapshot
            .tasks
            .iter()
            .filter(|task| blocks_bucket(task))
            .flat_map(|task| {
                std::iter::successors(Some(bucket_of(task.key.slice.start_micros)), |bucket| Some(bucket.saturating_add(width)))
                    .take_while(|bucket| *bucket < task.key.slice.end_micros)
                    .map(move |bucket| group_of(task, bucket))
            })
            .collect();

        let mut report = CoarsenReport::default();
        let mut groups: HashMap<(String, String, String, Operation, i64), GroupPrice> = HashMap::new();
        for task in self.snapshot.tasks.iter().filter(|task| coarsenable(task)) {
            report.candidates += 1;
            let group = own_group(task);
            if blocked.contains(&group) {
                report.blocked += 1;
                continue;
            }
            groups.entry(group).or_default().add(task);
        }
        // Only fuse a span that will actually FIT: a unit that cannot finish
        // inside its deadline is strictly worse than the slices it replaced.
        // Then bound the price by what the partition can hold, which only ever
        // removes double-counting from members priced by a plain sum.
        let priced_by_partition: HashSet<_> = groups
            .iter_mut()
            .filter_map(|(group, price)| {
                let (_, source, project_id, op, bucket) = group;
                let date = chrono::DateTime::from_timestamp_micros(*bucket)?.date_naive().to_string();
                price.cap_at(partition_bytes(project_id, source, &date)?);
                // Dedup ONLY: a fused over-budget unit is safe only where the
                // runner honours `hash_shard`, which the rollup lanes do not.
                (*op == Operation::Dedup).then(|| group.clone())
            })
            .collect();
        groups.retain(|group, price| {
            // A group priced against its PARTITION may exceed the decode budget
            // and still be worth fusing: its members each pay that cost anyway.
            // The budget is then enforced at claim time, where the preflight
            // measures the fused unit and `byte_bounded_units` shards it BY KEY.
            let fits = price.bytes() <= MAX_DECODED_BYTES || priced_by_partition.contains(group);
            report.priced_by_footprint += usize::from(fits && price.summed_bytes > MAX_DECODED_BYTES);
            if !fits {
                report.over_budget += price.members;
                return false;
            }
            let (physical_table, source, project_id, operation, bucket) = group.clone();
            let over_state = matches!(operation, Operation::BaseRollup | Operation::DerivedRollup)
                && TimeSlice::new(bucket, bucket.saturating_add(width))
                    .is_ok_and(|slice| state_over_half(state_price(&TaskKey { physical_table, source, project_id, slice, operation }), state_capacity));
            report.over_state += if over_state { price.members } else { 0 };
            !over_state
        });
        if groups.is_empty() {
            return report;
        }
        report.fused = self.retain_tasks(|task| !coarsenable(task) || !groups.contains_key(&own_group(task)));
        for ((physical_table, source, project_id, operation, bucket), price) in groups {
            let Ok(slice) = TimeSlice::new(bucket, bucket.saturating_add(width)) else { continue };
            let oldest_member = price.oldest.unwrap_or_else(|| u64::try_from(now_micros.div_euclid(1_000)).unwrap_or_default());
            self.upsert(MaintenanceTask {
                // Only when every member agreed: a fused unit over several file
                // sets reads their union, which no scalar here can state.
                input: price.unanimous_input(),
                // The members' union: whatever the fused width adds is escalation.
                dirty: if matches!(operation, Operation::BaseRollup | Operation::DerivedRollup) {
                    crate::write::mem_buffer::merge_ranges(price.required.clone())
                } else {
                    Vec::new()
                },
                // Inherit the OLDEST member's age, not `now` — `scheduling_class`
                // escalates on wait time, so a fresh stamp would keep the fused
                // unit permanently outranked.
                ..MaintenanceTask::pending(TaskKey { physical_table, source, project_id, slice, operation }, now_micros, price.bytes(), oldest_member)
            });
        }
        report
    }

    /// Work of `operation` still waiting to run — every state `claim_next` can
    /// select from.
    fn queued(&self, operation: Operation) -> impl Iterator<Item = &MaintenanceTask> {
        self.snapshot.tasks.iter().filter(move |task| task.key.operation == operation && task.state.is_waiting() && self.rollup_build_allowed(&task.key))
    }

    /// Why queued work for `operation` is not being claimed: `(pending, sealed,
    /// unproven, quarantined, not_yet_due)`. `unproven` counts missing cached
    /// proof, not full dependency eligibility: active repairs can veto proof.
    /// It excludes completed-task searches to avoid O(n^2) under the journal lock.
    pub fn claimability_census(&self, operation: Operation, now_micros: i64) -> (usize, usize, usize, usize, usize) {
        self.queued(operation).fold((0, 0, 0, 0, 0), |(pending, sealed, unproven, quarantined, not_due), task| {
            (
                pending + 1,
                sealed + usize::from(!is_frontier_task(task, now_micros)),
                unproven + usize::from(!self.cached_base_tier_proven(task)),
                quarantined + usize::from(Self::is_quarantined(task)),
                not_due + usize::from(task.deadline_micros > now_micros),
            )
        })
    }

    /// The full claim order for one task: `(class, damaged, starved, hole,
    /// width, benefit, recency)`. Smaller wins.
    ///
    /// `hole_rank` orders WITHIN a class: a cell whose tier output is missing
    /// outranks one merely being re-derived, because newest-first is right for
    /// freshness and wrong for contiguity. DAMAGE leads its class, ahead of
    /// `starved`, and orders by NEITHER width nor recency — damage units all
    /// tie, so the per-project cursor in `claim_next` rotates across damaged
    /// cells instead of draining one to exhaustion.
    ///
    /// Memoised. `rank` IS the claim: prod measured 2.94 ms against ~1,300
    /// candidates, and folding two ranking passes into one moved it 4.66 -> 2.94
    /// ms — almost exactly the 3:2 the evaluation count changed by. So the lever
    /// is evaluations per candidate, not candidates scanned.
    ///
    /// The entry is trusted only while all four of its witnesses hold: the time
    /// boundary, the two bulk generations, and the task's own mutable inputs.
    fn rank(&self, task: &MaintenanceTask, now_micros: i64) -> Rank {
        let dedup_generation = self.dedup_generation_for(task);
        let inputs = RankInputs::of(task);
        if let Some(cached) = task.rank_cache.0.get()
            && now_micros < cached.valid_until
            && cached.generation == self.rank_generation
            && cached.dedup_generation == dedup_generation
            && cached.inputs == inputs
        {
            return cached.rank;
        }
        crate::observability::maintenance_stats().maintenance_rank_computations.fetch_add(1, Relaxed);
        let (rank, valid_until) = self.rank_uncached(task, now_micros);
        task.rank_cache.0.set(Some(CachedRank { rank, valid_until, generation: self.rank_generation, dedup_generation, inputs }));
        rank
    }

    /// `dedup_complete_edges` enters only a Dedup unit's rank and changes on
    /// EVERY dedup completion — folding it into `rank_generation` would flush all
    /// ~1,300 entries a few times a second for nothing.
    fn dedup_generation_for(&self, task: &MaintenanceTask) -> u64 {
        if task.key.operation == Operation::Dedup { self.dedup_generation } else { 0 }
    }

    /// [`Self::rank`] with the memo bypassed, plus the rank's time validity.
    /// The oracle the cache is tested against, and the only place rank is
    /// actually computed.
    fn rank_uncached(&self, task: &MaintenanceTask, now_micros: i64) -> (Rank, i64) {
        let ((class, starved, width, benefit, order), valid_until) = scheduling_class_until(task, now_micros);
        let hole = self.hole_rank(task);
        let (width, order) = if hole == 0 { (0, 0) } else { (width, order) };
        // Dedup contiguity: a slice adjacent to a COMPLETED dedup slice ranks ahead of one
        // seeding a new island. Must stay AFTER `starved` and out of `hole`, which outranks it.
        let adjacent = class != 0
            && task.key.operation == Operation::Dedup
            && crate::config::try_config().is_none_or(|cfg| cfg.maintenance.timefusion_dedup_contiguity_rank)
            && self
                .dedup_complete_edges
                .get(&task.key.project_id)
                .and_then(|by_source| by_source.get(&task.key.source))
                .is_some_and(|edges| edges.contains(&task.key.slice.start_micros) || edges.contains(&task.key.slice.end_micros));
        let rank = Rank { class, hole_present: u8::from(hole > 0), starved, hole, not_adjacent: u8::from(!adjacent), width, benefit, order };
        (rank, valid_until)
    }

    /// File-count spread of an operation's claimable cells, and how many of them the
    /// `benefit` term cannot tell apart. `None` when nothing is claimable.
    pub fn hygiene_debt_spread(&self, operation: Operation, now_micros: i64) -> Option<String> {
        let files = self
            .queued(operation)
            .filter(|task| task.deadline_micros <= now_micros && !Self::is_quarantined(task))
            .map(|task| task.input.map_or(0, |input| input.files))
            .sorted_unstable()
            .collect_vec();
        if files.is_empty() {
            return None;
        }
        let at = |q: f64| files[((files.len() - 1) as f64 * q) as usize];
        let tied = files.iter().filter(|f| **f < BENEFIT_BUCKET_FILES).count();
        // Sorted, so equal buckets are adjacent and `dedup` counts the distinct ones.
        let buckets = files.iter().map(|f| f / BENEFIT_BUCKET_FILES).dedup().count();
        let (cells, p50, p90, max) = (files.len(), at(0.5), at(0.9), at(1.0));
        Some(format!("cells={cells} files_p50={p50} files_p90={p90} files_max={max} tied_at_zero={tied} distinct_buckets={buckets}"))
    }

    /// The queued unit holding the most DEBT (`input.files`) that is not being claimed, and
    /// why — including which unit outranks it. `None` when it already wins its own claims.
    pub fn most_indebted_unclaimed(&self, operation: Operation, now_micros: i64) -> Option<String> {
        let eligible = || self.queued(operation);
        let date_of = |task: &MaintenanceTask| task_date(task).unwrap_or_else(|| "?".to_owned());
        let worst = eligible().max_by_key(|task| task.input.map_or(0, |input| input.files))?;
        let files = worst.input.map_or(0, |input| input.files);
        // The reasons that live on the task itself; anything else means ordering.
        let reason = match self.refusal_reason(worst, now_micros) {
            Some(reason) => reason.to_owned(),
            None => {
                let winner = eligible().filter(|task| self.refusal_reason(task, now_micros).is_none()).min_by_key(|task| self.rank(task, now_micros))?;
                if winner.key == worst.key {
                    return None;
                }
                format!("outranked_by:{:.8}:{}", winner.key.project_id, date_of(winner))
            }
        };
        Some(format!("{reason}:{:.8}:{}:files={files}", worst.key.project_id, date_of(worst)))
    }

    /// The first SEALED task of `operation` that `claim_next` would refuse, and why — as
    /// `(project, date, reason)`. Bounded to `LIMIT` because `dependencies_complete` is a scan.
    pub fn first_refused_sealed(&self, operation: Operation, now_micros: i64) -> Option<(String, String, &'static str)> {
        const LIMIT: usize = 64;
        // A claimable one means eligibility is fine and the refusal is in ordering.
        self.queued(operation)
            .filter(|task| !is_frontier_task(task, now_micros))
            .take(LIMIT)
            .find_or_first(|task| self.refusal_reason(task, now_micros).is_none())
            .map(|task| {
                let why = self.refusal_reason(task, now_micros).unwrap_or("CLAIMABLE");
                (task.key.project_id.clone(), task_date(task).unwrap_or_else(|| "?".to_owned()), why)
            })
    }

    /// Replace required-parent evidence without widening holes between proven ranges.
    pub(crate) fn set_base_tier_ready(&mut self, ready: BaseTierCoverage) {
        self.idle_claims.clear();
        self.base_tier_ready = ready.into_iter().map(|(cell, ranges)| (cell, crate::write::mem_buffer::merge_ranges(ranges))).collect();
    }

    pub fn base_tier_ready_len(&self) -> usize {
        self.base_tier_ready.len()
    }

    /// Which sources contributed to the published coverage and holes.
    pub fn tier_hole_sources(&self) -> HashSet<String> {
        self.tier_holes.iter().map(|(source, ..)| source.clone()).collect()
    }

    /// Publish which `(source, project, tier table, date)` are MISSING, so `claim_next` can
    /// rank holes ahead of re-derives. Replaced wholesale, like `base_tier_ready`.
    pub fn set_tier_holes(&mut self, holes: HashSet<(String, String, String, String)>) {
        self.tier_holes = holes;
        self.invalidate_ranks();
    }

    /// Replace the untagged set for ONE `(source, tier table)`, leaving every
    /// other producer's cells alone — see the field.
    pub fn set_untagged_cells(&mut self, source: &str, table: &str, cells: impl IntoIterator<Item = (String, String)>) {
        self.untagged_cells.retain(|(cell_source, _, cell_table, _)| cell_source != source || cell_table != table);
        self.untagged_cells.extend(cells.into_iter().map(|(project, date)| (source.to_owned(), project, table.to_owned(), date)));
        self.invalidate_ranks();
    }

    pub fn untagged_cells_len(&self) -> usize {
        self.untagged_cells.len()
    }

    /// Seed the set from the sidecar at boot so the damage rank is live from the first claim.
    /// Additive, and safe if stale: a stale entry costs one mis-ranked claim, never correctness.
    pub fn restore_untagged_cells(&mut self, cells: impl IntoIterator<Item = (String, String, String, String)>) {
        self.untagged_cells.extend(cells);
        self.invalidate_ranks();
    }

    /// Every cell currently ranked as damaged, for persisting.
    pub fn untagged_cells(&self) -> impl Iterator<Item = &(String, String, String, String)> {
        self.untagged_cells.iter()
    }

    /// Forget one cell, for a publish that has just left the partition clean. The only other
    /// producer runs once at startup, so without this a converged cell out-ranks real work
    /// until the next restart.
    pub fn clear_untagged_cell(&mut self, source: &str, table: &str, project: &str, date: &str) -> bool {
        self.invalidate_ranks();
        self.untagged_cells.remove(&(source.to_owned(), project.to_owned(), table.to_owned(), date.to_owned()))
    }

    /// How badly this cell needs the work: 0 repairs DAMAGE, 1 fills a missing day, 2
    /// re-derives a day that already has output. Smaller runs first — damage leads because a
    /// repair unit is narrow by construction and the width tiebreak would otherwise bury it.
    fn hole_rank(&self, task: &MaintenanceTask) -> u8 {
        let cell = matches!(task.key.operation, Operation::BaseRollup | Operation::DerivedRollup).then(|| Self::cell_of(task)).flatten();
        cell.map_or(2, |cell| {
            if self.untagged_cells.contains(&cell) {
                0
            } else if self.tier_holes.contains(&cell) {
                1
            } else {
                2
            }
        })
    }

    /// Two units' identity apart from their time slices.
    fn same_cell(a: &TaskKey, b: &TaskKey) -> bool {
        a.physical_table == b.physical_table && a.source == b.source && a.project_id == b.project_id && a.operation == b.operation
    }

    /// The cell a unit sits in, keyed exactly as `untagged_cells` and `tier_holes` key theirs.
    fn cell_of(task: &MaintenanceTask) -> Option<(String, String, String, String)> {
        task_date(task).map(|date| (task.key.source.clone(), task.key.project_id.clone(), task.key.physical_table.clone(), date))
    }

    /// Why `claim_next` would refuse this task, in the order it applies the reasons that live
    /// on the task itself. `None` means the refusal is upstream — ordering, not eligibility.
    fn refusal_reason(&self, task: &MaintenanceTask, now_micros: i64) -> Option<&'static str> {
        (task.deadline_micros > now_micros)
            .then_some("not_due")
            .or_else(|| self.rebuild_held_until(task, now_micros).map(|_| "rebuild_held"))
            .or_else(|| Self::is_quarantined(task).then_some("quarantined"))
            .or_else(|| (!self.dependencies_complete(task)).then_some("dependencies"))
    }

    /// Re-derive the claimable set from scratch. Cheap relative to a claim and
    /// the only thing that bounds the permissive set's growth.
    fn rebuild_claimable(&mut self) {
        self.claimable.clear();
        self.idle_claims.clear();
        for task in self.snapshot.tasks.iter().filter(|task| task.state.is_active()) {
            if self.rollup_build_allowed(&task.key) {
                self.claimable.entry(task.key.operation).or_default().insert(task.key.clone());
            }
        }
    }

    /// Whether the claim index currently lists `key`. Tests only — the index is
    /// permissive, so this asserts presence, never absence of stale entries.
    #[cfg(test)]
    fn is_indexed_claimable(&self, key: &TaskKey) -> bool {
        self.claimable.get(&key.operation).is_some_and(|keys| keys.contains(key))
    }

    fn claimable_len(&self) -> usize {
        self.claimable.values().map(std::collections::BTreeSet::len).sum()
    }

    /// Tasks of `operation` worth considering for a claim.
    ///
    /// Walks the claimable INDEX, not the whole journal. Prod held 93,326
    /// Complete tasks against 857 Pending, and filtering all of them on three
    /// passes per claim cost 4.7 ms at 219 claims/sec — the journal mutex busy
    /// 41% of wall-clock, with a worst single claim of 3.3 s.
    fn claim_candidates(&self, operation: Operation) -> impl Iterator<Item = (usize, &MaintenanceTask)> {
        self.claimable
            .get(&operation)
            .into_iter()
            .flatten()
            .filter_map(move |key| self.task_indices.get(key).copied())
            .filter_map(move |index| Some((index, self.snapshot.tasks.get(index)?)))
    }

    /// Record that `key` changed: it needs persisting, and it MIGHT now be
    /// claimable.
    ///
    /// Every state transition already passed through `dirty_tasks`, so routing
    /// both through one call is what makes the claimable set a sound superset —
    /// a task cannot become claimable without being mutated, and a mutation
    /// cannot skip this. Entries that are not (or no longer) claimable are
    /// filtered on the way past and pruned lazily, so the set errs toward
    /// holding too much rather than too little.
    fn mark_dirty(&mut self, key: TaskKey) {
        self.idle_claims.clear();
        if self.rollup_build_allowed(&key) && self.task(&key).is_some_and(|task| task.state.is_active()) {
            self.claimable.entry(key.operation).or_default().insert(key.clone());
        }
        Self::index_base_slice(&mut self.base_slices, &key);
        self.dirty_tasks.insert(key);
    }

    fn index_base_slice(index: &mut HashMap<(String, String, String), (i64, std::collections::BTreeSet<TimeSlice>)>, key: &TaskKey) {
        if key.operation == Operation::BaseRollup {
            let (widest, slices) = index.entry((key.source.clone(), key.project_id.clone(), key.physical_table.clone())).or_default();
            *widest = (*widest).max(key.slice.width());
            slices.insert(key.slice);
        }
    }

    /// Everything memoised from `tier_holes` / `untagged_cells` is now suspect.
    fn invalidate_ranks(&mut self) {
        self.rank_generation = self.rank_generation.wrapping_add(1);
    }

    /// The task `key` names, if the journal still holds it.
    pub(crate) fn task(&self, key: &TaskKey) -> Option<&MaintenanceTask> {
        self.snapshot.tasks.get(*self.task_indices.get(key)?)
    }

    /// Mutable form of [`Self::task`]. Callers own their own `dirty_tasks` bookkeeping.
    fn task_mut(&mut self, key: &TaskKey) -> Option<&mut MaintenanceTask> {
        let index = *self.task_indices.get(key)?;
        self.snapshot.tasks.get_mut(index)
    }

    /// Remember what a unit reads, measured by the claim-time preflight. Must be recorded on
    /// EVERY claim, not only when the preflight splits: `abandon_running` bisects from a key
    /// alone, so without a footprint on the parent the children carry none.
    pub fn record_input(&mut self, key: &TaskKey, input: InputFootprint) -> bool {
        let Some(task) = self.task_mut(key) else { return false };
        if task.input == Some(input) {
            return false;
        }
        task.input = Some(input);
        task.preflight_decoded_bytes = None;
        self.mark_dirty(key.clone());
        true
    }

    /// Retain the current input estimate even when the unit fits and is dispatched.
    pub fn record_preflight(&mut self, key: &TaskKey, input: Option<InputFootprint>, decoded_bytes: u64) -> bool {
        let input_changed = input.is_some_and(|input| self.record_input(key, input));
        let Some(task) = self.task_mut(key) else { return false };
        if task.preflight_decoded_bytes == Some(decoded_bytes) {
            return input_changed;
        }
        task.preflight_decoded_bytes = Some(decoded_bytes);
        self.mark_dirty(key.clone());
        true
    }

    pub fn upsert(&mut self, mut task: MaintenanceTask) {
        // A replacement (a fusion over a built day) keeps the key's build proof. Not in
        // `insert_task`: replay must not resurrect a proof a later record cleared.
        if task.built.is_none() {
            task.built = self.task(&task.key).and_then(|old| old.built.clone());
        }
        if !self.rollup_build_allowed(&task.key) && !self.task_indices.contains_key(&task.key) && task.state != TaskState::Complete {
            return;
        }
        // A key removed earlier in this write window and re-created now must drop its tombstone.
        self.removed_tasks.remove(&task.key);
        let key = task.key.clone();
        if task.state == TaskState::Complete {
            self.note_dedup_edges(&task.key);
        }
        insert_task(&mut self.snapshot.tasks, &mut self.task_indices, task);
        // AFTER the insert: `mark_dirty` reads the task's state to decide whether it
        // belongs in the claim index, and before the insert there is nothing to read.
        self.mark_dirty(key);
    }

    pub fn enqueue(&mut self, key: TaskKey, deadline_micros: i64, estimated_decoded_bytes: u64, created_unix_ms: u64) {
        self.enqueue_with_base_tier(key, deadline_micros, estimated_decoded_bytes, created_unix_ms, false);
    }

    /// `base_tier_present` records that the tier this unit aggregates already exists; only
    /// `plan_rollup_backfill` can prove it. Returns whether the queue accepted the unit —
    /// `false` means one of the two structural vetoes in `enqueue_inner` fired.
    pub fn enqueue_with_base_tier(
        &mut self, key: TaskKey, deadline_micros: i64, estimated_decoded_bytes: u64, created_unix_ms: u64, base_tier_present: bool,
    ) -> bool {
        self.enqueue_inner(key, deadline_micros, estimated_decoded_bytes, created_unix_ms, base_tier_present, None)
    }

    /// Queue a unit the planner has already MEASURED, carrying its footprint so
    /// `scheduling_class` can rank a never-claimed hygiene unit by `input.files`.
    ///
    /// Deliberately NOT `upsert`: that resets `state`/`attempts` and bypasses the
    /// Superseded/live-descendant veto below, resurrecting a parent beside its children.
    pub fn enqueue_planned(&mut self, task: &MaintenanceTask) {
        self.enqueue_inner(task.key.clone(), task.deadline_micros, task.estimated_decoded_bytes, task.created_unix_ms, task.base_tier_present, task.input);
    }

    /// Footprint precedence: `None` NEVER erases an existing one (that would break the bisect
    /// ladder); the claim-time measurement wins while Running or quarantined; between claims
    /// the PLANNER's is the fresher observation.
    ///
    /// Returns `true` when the unit is queued afterwards; only the two structural vetoes
    /// below return `false`.
    fn enqueue_inner(
        &mut self, key: TaskKey, deadline_micros: i64, estimated_decoded_bytes: u64, created_unix_ms: u64, base_tier_present: bool,
        input: Option<InputFootprint>,
    ) -> bool {
        // Every minting path lands here (census holes, untagged rebuilds, migrations), and a
        // hole's edge need not fall on the grain.
        let key = key.grain_aligned();
        if !self.rollup_build_allowed(&key) {
            return false;
        }
        // Same rule as `upsert`: a key removed earlier in this write window and enqueued
        // again is CREATED, not removed (`coarsen_to_width` does both in one pass).
        self.removed_tasks.remove(&key);
        // Re-pend an existing entry. `attempts` restarts only for a superseded parent, which
        // is fresh debt rather than a retry of the same unit.
        let repend = |task: &mut MaintenanceTask, deadline: i64, reset_attempts: bool| {
            task.set_state(TaskState::Pending);
            task.deadline_micros = deadline;
            task.estimated_decoded_bytes = estimated_decoded_bytes;
            task.attempts = if reset_attempts { 0 } else { task.attempts };
            task.retry_reason = None;
            task.publication = None;
            task.base_tier_present |= base_tier_present;
            task.input = input.or(task.input);
        };
        if let Some(index) = self.task_indices.get(&key).copied() {
            // A superseded parent must not be resurrected beside its children — its wider
            // slice would outrank them forever. Only with no live descendant is this fresh
            // debt, and then it is a NEW unit: attempts start over.
            if self.snapshot.tasks[index].state == TaskState::Superseded {
                if self.active_children(&key).next().is_some() {
                    return false;
                }
                repend(&mut self.snapshot.tasks[index], deadline_micros, true);
                self.mark_dirty(key);
                return true;
            }
            // `abandon_running`'s verdict must outlive a planner tick: re-minting would clear
            // both the deadline floor and the quarantine-routing reason every tick.
            if self.snapshot.tasks[index].state == TaskState::Retry
                && matches!(self.snapshot.tasks[index].retry_reason.as_deref(), Some(Self::WORKER_FAILURE_REASON | Self::SCHEMA_FAILURE_REASON))
            {
                return false;
            }
            let task = &mut self.snapshot.tasks[index];
            // File hygiene is re-planned from the SAME debt every tick, which is no new
            // information: re-pending at the planner's `now` would erase the backoff the
            // last attempt earned (the 600 s disagreement guard, a refused rewrite).
            // Rollups are exempt: an invalidation or flush must re-mint them at once.
            if task.state == TaskState::Retry
                && matches!(key.operation, Operation::HotPacking | Operation::SealedConsolidation | Operation::Repair)
                && task.deadline_micros > deadline_micros
            {
                return true;
            }
            if task.state != TaskState::Running {
                // Earliest wins only while the debt is still owed; a finished unit's old
                // deadline would reopen it days overdue, ahead of work that really is.
                let new_deadline = if task.state.is_active() { task.deadline_micros.min(deadline_micros) } else { deadline_micros };
                let changed = task.state != TaskState::Pending
                    || task.deadline_micros != new_deadline
                    || task.estimated_decoded_bytes != estimated_decoded_bytes
                    || task.retry_reason.is_some()
                    || task.publication.is_some()
                    // Latching, never clearing: an enqueue that cannot prove presence is
                    // silence, not evidence of absence.
                    || (base_tier_present && !task.base_tier_present)
                    || (input.is_some() && input != task.input);
                if changed {
                    repend(task, new_deadline, false);
                    self.mark_dirty(key);
                }
            }
            return true;
        }
        let enqueued = key.clone();
        insert_task(
            &mut self.snapshot.tasks,
            &mut self.task_indices,
            MaintenanceTask { base_tier_present, input, ..MaintenanceTask::pending(key, deadline_micros, estimated_decoded_bytes, created_unix_ms) },
        );
        // AFTER the insert, as in `upsert`: `mark_dirty` reads state to decide
        // whether the key belongs in the claim index, and there is nothing to read
        // until the task exists.
        self.mark_dirty(enqueued);
        true
    }

    /// Drop every task the predicate rejects, recording a tombstone for each. THE way to
    /// remove tasks — a bare `snapshot.tasks.retain` records no tombstone, so the removal
    /// lives only in memory and comes back on the next journal load.
    fn retain_tasks(&mut self, mut keep: impl FnMut(&MaintenanceTask) -> bool) -> usize {
        let before = self.snapshot.tasks.len();
        let removed = &mut self.removed_tasks;
        let dirty = &mut self.dirty_tasks;
        self.snapshot.tasks.retain(|task| {
            if keep(task) {
                return true;
            }
            // A key that was pending a write and is now gone must not also be upserted.
            dirty.remove(&task.key);
            removed.insert(task.key.clone());
            false
        });
        let dropped = before - self.snapshot.tasks.len();
        if dropped != 0 {
            self.task_indices = self.snapshot.tasks.iter().enumerate().map(|(index, task)| (task.key.clone(), index)).collect();
        }
        dropped
    }

    /// Record all maintenance consequences of a source mutation. Repeated
    /// invalidations are idempotent by `TaskKey`; an already-complete slice is
    /// made pending again and its quiet-period deadline moves forward.
    pub fn invalidate(&mut self, invalidation: Invalidation<'_>) -> anyhow::Result<()> {
        let touched = [(invalidation.start_micros, invalidation.end_micros)];
        self.invalidate_touched(invalidation, &touched)
    }

    /// [`Self::invalidate`] where only `touched` ranges actually changed. A slice ending at or
    /// before the first touched instant keeps its state and deadline (created if absent): its
    /// rows and its rows-below witness are unchanged. Every other untouched slice still reopens,
    /// because the witness counts from midnight, but is not due before its own end. Re-arming a
    /// whole hour on every write held its six cells until the hour went quiet, and re-pended
    /// closed cells the write never reached.
    pub fn invalidate_touched(&mut self, invalidation: Invalidation<'_>, touched: &[(i64, i64)]) -> anyhow::Result<()> {
        let Invalidation { source, rollup_table, start_micros, end_micros, derived, .. } = invalidation;
        let normal_slices = TimeSlice::normal_units(start_micros, end_micros)?;
        let grain = rollup_unit_grain(source, rollup_table, if derived { Operation::DerivedRollup } else { Operation::BaseRollup });
        // Today only: hot packing is fenced only on today, and older dates keep the
        // 10-minute mints that widen to whole-day units.
        let today = invalidation.observed_at_micros.div_euclid(DAY_MICROS) * DAY_MICROS;
        let grain = if self.base_hour_units && !derived && start_micros >= today { grain.max(DERIVED_SLICE_MICROS) } else { grain };
        let rollup_slices = if grain > NORMAL_SLICE_MICROS {
            let aligned_start = start_micros.div_euclid(grain) * grain;
            let aligned_end = end_micros.saturating_add(grain - 1).div_euclid(grain) * grain;
            TimeSlice::fixed_units(aligned_start, aligned_end, grain)?
        } else {
            normal_slices.clone()
        };
        self.invalidate_slices(invalidation, &normal_slices, &rollup_slices, touched)
    }

    /// A history gap has no trustworthy per-hour change bounds. Requeue the
    /// complete range as coarse work; ordinary capacity splitting still applies.
    pub(crate) fn invalidate_coarse(&mut self, invalidation: Invalidation<'_>) -> anyhow::Result<()> {
        let slice = TimeSlice::new(invalidation.start_micros, invalidation.end_micros)?;
        self.invalidate_slices(invalidation, &[slice], &[slice], &[(slice.start_micros, slice.end_micros)])
    }

    fn invalidate_slices(
        &mut self, invalidation: Invalidation<'_>, normal_slices: &[TimeSlice], rollup_slices: &[TimeSlice], touched: &[(i64, i64)],
    ) -> anyhow::Result<()> {
        let Invalidation { source_table, rollup_table, source, project_id, start_micros, end_micros, observed_at_micros, derived, mint_dedup, mint_rollup } =
            invalidation;
        if derived && mint_rollup {
            if let Some(days) = crate::database::window_hour_masks(start_micros, end_micros) {
                for (date, _) in days {
                    let cell = (source.to_owned(), project_id.to_owned(), rollup_table.to_owned(), date);
                    if let Some(ranges) = self.base_tier_ready.get_mut(&cell) {
                        *ranges = ranges.iter().flat_map(|&(start, end)| crate::rollup::uncovered(start, end, vec![(start_micros, end_micros)])).collect();
                        if ranges.is_empty() {
                            self.base_tier_ready.remove(&cell);
                        }
                    }
                }
            } else {
                self.base_tier_ready.retain(|(held_source, project, table, _), _| held_source != source || project != project_id || table != rollup_table);
            }
        }
        // Round up, never down: a bucket may delay eligibility but must never publish before
        // the full quiet period.
        let quiet_after = |observed: i64| {
            observed
                .saturating_add(FINALIZATION_DELAY_MICROS)
                .saturating_add(INVALIDATION_DEADLINE_BUCKET_MICROS - 1)
                .div_euclid(INVALIDATION_DEADLINE_BUCKET_MICROS)
                .saturating_mul(INVALIDATION_DEADLINE_BUCKET_MICROS)
        };
        let deadline_micros = quiet_after(observed_at_micros);
        let first_touch = touched.iter().map(|&(start, _)| start).min().unwrap_or(i64::MIN);
        let created_unix_ms = u64::try_from(observed_at_micros.div_euclid(1_000)).unwrap_or_default();
        // HotPacking is deliberately NOT minted here: file hygiene is planned by DEBT, not by
        // the calendar — see `plan_compaction_debt`.
        for (operation, slices) in [(Operation::Dedup, normal_slices), (if derived { Operation::DerivedRollup } else { Operation::BaseRollup }, rollup_slices)]
        {
            if operation == Operation::Dedup && !mint_dedup {
                if !mint_rollup {
                    crate::observability::maintenance_stats().dedup_remint_skipped.fetch_add(slices.len() as u64, Relaxed);
                }
                continue;
            }
            if matches!(operation, Operation::BaseRollup | Operation::DerivedRollup) && !mint_rollup {
                crate::observability::maintenance_stats().rollup_remint_skipped.fetch_add(slices.len() as u64, Relaxed);
                continue;
            }
            for &slice in slices {
                let key = TaskKey {
                    physical_table: match operation {
                        Operation::Dedup | Operation::HotPacking => source_table,
                        _ => rollup_table,
                    }
                    .to_owned(),
                    source: source.to_owned(),
                    project_id: project_id.to_owned(),
                    slice,
                    operation,
                };
                if !self.rollup_build_allowed(&key) && !self.task_indices.contains_key(&key) {
                    continue;
                }
                let untouched = !touched.iter().any(|&(start, end)| slice.overlaps(start, end));
                let deadline_micros = if untouched { quiet_after(observed_at_micros.max(slice.end_micros)) } else { deadline_micros };
                if untouched && slice.end_micros <= first_touch && self.task_indices.contains_key(&key) {
                    continue;
                }
                let dirt = if untouched || operation == Operation::Dedup { &[][..] } else { touched };
                if let Some(index) = self.task_indices.get(&key).copied() {
                    let task = &mut self.snapshot.tasks[index];
                    // Debounce with a max wait: an ended rollup slice still waiting is capped at
                    // first-dirty + MAX_QUIET_WAIT, since reads route only to fresh coverage.
                    // Not dedup (a rewrite per cap would add write amplification), a reopened
                    // unit, or an open slice.
                    let waiting = matches!(operation, Operation::BaseRollup | Operation::DerivedRollup)
                        && task.state.is_waiting()
                        && slice.end_micros <= observed_at_micros;
                    let first_dirty = i64::try_from(task.pended_unix_ms.unwrap_or(task.created_unix_ms)).unwrap_or(i64::MAX / 1_000).saturating_mul(1_000);
                    let deadline_micros = if waiting { deadline_micros.min(first_dirty.saturating_add(MAX_QUIET_WAIT_MICROS)) } else { deadline_micros };
                    let new_deadline = task.deadline_micros.max(deadline_micros);
                    let changed = task.add_dirty(dirt.iter().copied())
                        || task.state != TaskState::Pending
                        || new_deadline.div_euclid(DEADLINE_PERSIST_STEP_MICROS) != task.deadline_micros.div_euclid(DEADLINE_PERSIST_STEP_MICROS)
                        || task.retry_reason.is_some()
                        || task.publication.is_some()
                        || task.base_tier_present;
                    // Within one step the later deadline is kept in memory only.
                    task.deadline_micros = new_deadline;
                    if changed {
                        task.set_state(TaskState::Pending);
                        task.deadline_micros = new_deadline;
                        task.retry_reason = None;
                        task.publication = None;
                        task.base_tier_present = false;
                        self.mark_dirty(key);
                    }
                } else {
                    let mut task = MaintenanceTask::pending(key.clone(), deadline_micros, 0, created_unix_ms);
                    task.add_dirty(dirt.iter().copied());
                    insert_task(&mut self.snapshot.tasks, &mut self.task_indices, task);
                    self.mark_dirty(key);
                }
            }
        }
        Ok(())
    }

    pub fn mark_running(&mut self, key: &TaskKey) -> bool {
        if !self.rollup_build_allowed(key) {
            return false;
        }
        let Some(task) = self.task_mut(key) else { return false };
        if !task.state.is_waiting() {
            return false;
        }
        task.state = TaskState::Running;
        task.refused_state_bytes = 0;
        task.preflight_decoded_bytes = None;
        task.attempts = task.attempts.saturating_add(1);
        if key.operation == Operation::BaseRollup {
            self.supersede_contained_base_units(key);
        }
        true
    }

    fn active_overlaps<'a>(&'a self, key: &'a TaskKey) -> impl Iterator<Item = &'a MaintenanceTask> {
        // Within each operation TaskKey sorts by table, source, project and then slice.
        let first = TaskKey { slice: TimeSlice { start_micros: i64::MIN, end_micros: i64::MIN + 1 }, ..key.clone() };
        self.claimable
            .get(&key.operation)
            .into_iter()
            .flat_map(move |keys| keys.range(&first..))
            .take_while(move |k| Self::same_cell(k, key) && k.slice.start_micros < key.slice.end_micros)
            .filter(move |k| *k != key && k.slice.end_micros > key.slice.start_micros)
            .filter_map(|k| self.task(k))
            .filter(|t| t.state.is_active())
    }

    fn active_children<'a>(&'a self, key: &'a TaskKey) -> impl Iterator<Item = &'a MaintenanceTask> {
        self.active_overlaps(key).filter(move |t| key.slice.start_micros <= t.key.slice.start_micros && t.key.slice.end_micros <= key.slice.end_micros)
    }

    /// A base unit reads all current source for its slice, so queued base units strictly inside
    /// it are redundant; left queued they block derived claims over work already being done. If
    /// the covering unit fails it retries (or splits) as the superset, and dirt landing after the
    /// claim re-pends through invalidation.
    fn supersede_contained_base_units(&mut self, key: &TaskKey) {
        let mut absorbed = Vec::new();
        let children: Vec<_> = self.active_children(key).filter(|t| t.state.is_waiting()).map(|t| t.key.clone()).collect();
        for child in children {
            let Some(task) = self.task_mut(&child) else { continue };
            absorbed.extend(task.required());
            task.dirty.clear();
            task.state = TaskState::Superseded;
            task.retry_reason = Some("covered_by_running_base_unit".to_owned());
            self.mark_dirty(child);
        }
        // Only a covering unit that knows its own dirt: an empty one already requires all of it.
        if let Some(task) = self.task_mut(key).filter(|task| !task.dirty.is_empty())
            && task.add_dirty(absorbed)
        {
            self.mark_dirty(key.clone());
        }
    }

    /// Attempts after which a unit has PROVEN it does not fit its deadline: one timeout is a
    /// blip, two is the slice itself.
    pub const QUARANTINE_ATTEMPTS: u32 = 2;

    /// The `retry_reason` `abandon_running` writes when a WORKER gave a unit back.
    pub const WORKER_FAILURE_REASON: &'static str = "worker_error";

    /// The `retry_reason` a unit parked on a DETERMINISTIC plan error carries — a state
    /// token, never the error text, because three places match it exactly.
    pub const SCHEMA_FAILURE_REASON: &'static str = "schema_error";
    /// How long a schema-parked unit waits: what fixes it is a rebuild or a deploy, not
    /// another attempt.
    const SCHEMA_PARK_MICROS: i64 = 3_600 * 1_000_000;

    /// Park a unit whose SQL cannot be planned. Never bisected: the children would name the
    /// same missing column and fail identically.
    fn park_schema_failure(&mut self, key: &TaskKey, now_micros: i64, error: &str) {
        crate::observability::maintenance_stats().maintenance_schema_parked.fetch_add(1, Relaxed);
        tracing::warn!(?key, %error, event = "maintenance_task_schema_parked", "parked a maintenance unit on a deterministic plan error instead of bisecting it");
        self.retry(key, Self::SCHEMA_FAILURE_REASON.to_owned(), now_micros.saturating_add(Self::SCHEMA_PARK_MICROS));
    }

    /// Has this unit PROVEN it cannot fit its deadline?
    ///
    /// Attempts alone are NOT proof — an attempt is counted before cost is known — so the
    /// worker's own verdict is required too. A schema-parked unit qualifies immediately.
    pub fn is_quarantined(task: &MaintenanceTask) -> bool {
        task.retry_reason.as_deref() == Some(Self::SCHEMA_FAILURE_REASON)
            || (task.attempts >= Self::QUARANTINE_ATTEMPTS && task.retry_reason.as_deref() == Some(Self::WORKER_FAILURE_REASON))
    }

    /// Claim one unit. `allow_quarantined` admits units that have already timed out
    /// [`Self::QUARANTINE_ATTEMPTS`] times; the caller must gate it on a small occupancy
    /// permit so proven-unfittable work cannot hold the whole pool.
    pub fn claim_next(&mut self, operation: Operation, now_micros: i64, allow_quarantined: bool) -> Option<MaintenanceTask> {
        self.claim_next_with_budget(operation, now_micros, allow_quarantined, ClaimBudget::cpu(u32::MAX))
    }

    pub(crate) fn claim_next_with_budget(
        &mut self, operation: Operation, now_micros: i64, allow_quarantined: bool, budget: ClaimBudget,
    ) -> Option<MaintenanceTask> {
        let started = std::time::Instant::now();
        let claimed = self.claim_next_timed(operation, now_micros, allow_quarantined, budget);
        crate::observability::record_maintenance_claim(operation, u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX));
        claimed
    }

    fn claim_next_timed(&mut self, operation: Operation, now_micros: i64, allow_quarantined: bool, budget: ClaimBudget) -> Option<MaintenanceTask> {
        if self
            .idle_claims
            .get(&(operation, allow_quarantined))
            .is_some_and(|&(until, old)| now_micros < until && budget.cpu <= old.cpu && budget.frontier <= old.frontier && budget.sealed <= old.sealed)
        {
            return None;
        }
        #[cfg(test)]
        CLAIM_WALKS.set(CLAIM_WALKS.get() + 1);
        self.claim_tick = self.claim_tick.wrapping_add(1);
        // Class is strict priority and ingest regenerates frontier work continuously, so one
        // claim in two is RESERVED for sealed work — one in four while the frontier is behind
        // its lag budget. DerivedRollup always takes the sealed turn.
        let sealed_turn = operation == Operation::DerivedRollup
            || if self.frontier_lag_secs.load(Relaxed) > FRONTIER_LAG_BUDGET_SECS {
                self.claim_tick.is_multiple_of(4)
            } else {
                self.claim_tick.is_multiple_of(2)
            };
        // One claim in four is RESERVED for work inside the window dashboards read, chosen
        // WITHOUT reference to `starved` (any starved task outranks any non-starved one).
        // Residue 3 is load-bearing: ODD, so it never collides with a sealed turn (multiples
        // of 2 or 4), and it does not fire on a fresh journal's first claim.
        let window_turn = self.claim_tick % 4 == 3;
        let rank = |journal: &Self, task: &MaintenanceTask| -> Rank { journal.rank(task, now_micros) };
        // One claim in eight for the band NOTHING else serves: older than the query window,
        // younger than the starvation horizon. Residue 5 is odd (never a sealed turn) and
        // `5 % 4 == 1` (never a window turn).
        let horizon_turn = self.claim_tick % 8 == 5;
        /// `(sealed_only, window_only, horizon_only)` — one reservation's filter.
        type Reservation = (bool, bool, bool);
        const NORMAL: Reservation = (false, false, false);
        let (primary, fallback_reservation): (Reservation, Reservation) = if window_turn {
            ((false, true, false), (sealed_turn, false, false))
        } else if horizon_turn {
            ((true, false, true), NORMAL)
        } else if sealed_turn {
            ((true, false, false), NORMAL)
        } else {
            (NORMAL, NORMAL)
        };

        // RANK ONCE per candidate, then reuse. `rank` is the claim's cost (see
        // its doc comment), so the lever is evaluations, not candidates.
        //
        // The scratch buffer is reused across claims — at 167 claims/sec a fresh
        // `Vec` here is ~16 MB/s of pure allocation churn. It holds INDICES so it
        // can live on `self` while the walk borrows `self.snapshot.tasks`.
        let mut ranked = std::mem::take(&mut self.claim_scratch);
        ranked.clear();
        let mut idle_until = now_micros.saturating_add(IDLE_CLAIM_MEMO_MICROS);
        // Only compaction admits on the queued estimate. Dedup reprices after preflight.
        let compaction = matches!(operation, Operation::HotPacking | Operation::SealedConsolidation | Operation::Repair);
        for (index, task) in self.claim_candidates(operation) {
            if task.refused_state_bytes > budget.sealed
                && (task.refused_state_bytes > budget.frontier || !is_live_frontier(task.key.slice, now_micros))
                && task.state == TaskState::Retry
                && now_micros.saturating_sub(task.deadline_micros) < STATE_WAITER_STALE_MICROS / 2
            {
                continue;
            }
            if compaction && Resources::rewrite(task.estimated_decoded_bytes).cpu > budget.cpu {
                continue;
            }
            if !self.task_can_be_claimed(task, now_micros, allow_quarantined) {
                if task.deadline_micros > now_micros {
                    idle_until = idle_until.min(task.deadline_micros);
                }
                continue;
            }
            if let Some(until) = self.rebuild_held_until(task, now_micros) {
                idle_until = idle_until.min(until);
                continue;
            }
            let waited = now_micros.saturating_sub(task.key.slice.end_micros);
            let admits = |(sealed_only, window_only, horizon_only): Reservation| {
                !(sealed_only && is_frontier_task(task, now_micros))
                    && !(window_only && waited > QUERY_WINDOW_MICROS)
                    && (!horizon_only || (QUERY_WINDOW_MICROS..=STARVATION_HORIZON_MICROS).contains(&waited))
            };
            let (in_primary, in_fallback) = (admits(primary), admits(fallback_reservation));
            if in_primary || in_fallback {
                ranked.push((rank(self, task), index, in_primary, in_fallback));
            }
        }

        let selected = self.select_claim(&ranked, operation);
        ranked.clear();
        self.claim_scratch = ranked;
        let Some(key) = selected else {
            self.idle_claims.insert((operation, allow_quarantined), (idle_until, budget));
            return None;
        };
        self.fair_cursors.insert(operation, key.project_id.clone());
        self.mark_running(&key);
        self.task(&key).cloned()
    }

    /// Pick the winner out of one claim's already-ranked candidates: best
    /// reservation-admissible class, then the fair-cursor rotation within it.
    ///
    /// Split out so `claim_next` can hold the scratch buffer by value across it
    /// — the borrow checker will not let one `&self` walk read a `Vec` the same
    /// `self` owns.
    fn select_claim(&self, ranked: &[(Rank, usize, bool, bool)], operation: Operation) -> Option<TaskKey> {
        let task_at = |index: usize| &self.snapshot.tasks[index];
        // The reservation always falls back to the normal order, so a quiet lane
        // never idles a worker. Both minima come from the one ranking above.
        let (mut best_primary, mut best_fallback): (Option<Rank>, Option<Rank>) = (None, None);
        for (candidate, index, in_primary, in_fallback) in ranked {
            let improves_primary = *in_primary && best_primary.is_none_or(|best| *candidate < best);
            let improves_fallback = *in_fallback && best_fallback.is_none_or(|best| *candidate < best);
            // The dependency scan is paid only when this task would actually win.
            if (improves_primary || improves_fallback) && self.dependencies_complete(task_at(*index)) {
                if improves_primary {
                    best_primary = Some(*candidate);
                }
                if improves_fallback {
                    best_fallback = Some(*candidate);
                }
            }
        }
        let class = best_primary.or(best_fallback)?;

        let cursor = self.fair_cursors.get(&operation).map(String::as_str).unwrap_or("");
        let beats = |task: &MaintenanceTask, current: Option<&MaintenanceTask>| {
            current.is_none_or(|current| {
                (&task.key.project_id, task.deadline_micros, &task.key) < (&current.key.project_id, current.deadline_micros, &current.key)
            })
        };
        let (mut fallback, mut next): (Option<&MaintenanceTask>, Option<&MaintenanceTask>) = (None, None);
        for task in ranked.iter().filter(|(candidate, ..)| *candidate == class).map(|(_, index, ..)| task_at(*index)) {
            let slot = if task.key.project_id.as_str() > cursor {
                &mut next
            } else if next.is_none() {
                &mut fallback
            } else {
                continue;
            };
            if beats(task, *slot) && self.dependencies_complete(task) {
                *slot = Some(task);
            }
        }
        Some(next.or(fallback)?.key.clone())
    }

    /// Claim exactly the requested task without changing unrelated queue entries.
    /// Manual selection changes ordering, not eligibility or dependency proofs.
    pub fn claim_exact(&mut self, key: &TaskKey, now_micros: i64, allow_quarantined: bool) -> Option<MaintenanceTask> {
        let task = self.task(key)?;
        if !self.task_can_be_claimed(task, now_micros, allow_quarantined) || !self.dependencies_complete(task) {
            return None;
        }
        self.mark_running(key);
        self.task(key).cloned()
    }

    fn task_can_be_claimed(&self, task: &MaintenanceTask, now_micros: i64, allow_quarantined: bool) -> bool {
        self.rollup_build_allowed(&task.key)
            && task.state.is_waiting()
            && task.deadline_micros <= now_micros
            && (allow_quarantined || !Self::is_quarantined(task))
    }

    fn cached_base_tier_proven(&self, task: &MaintenanceTask) -> bool {
        task.base_tier_present
            || Self::cell_of(task)
                .and_then(|cell| self.base_tier_ready.get(&cell))
                .is_some_and(|ranges| ranges.iter().any(|&(start, end)| start <= task.key.slice.start_micros && end >= task.key.slice.end_micros))
    }

    fn required_parent_table(task: &MaintenanceTask) -> Option<String> {
        if task.key.operation != Operation::DerivedRollup {
            return None;
        }
        crate::schema::get_schema(&task.key.source).and_then(|schema| {
            let parent = schema.rollups.iter().find(|spec| spec.is_table(&task.key.source, &task.key.physical_table))?.derive_from.as_deref()?;
            schema.rollups.iter().find(|spec| spec.name.as_deref() == Some(parent)).map(|spec| spec.table_name(&task.key.source))
        })
    }

    fn dependencies_complete(&self, task: &MaintenanceTask) -> bool {
        if task.key.operation != Operation::DerivedRollup {
            return true;
        }
        // An hour and its enclosing day would race to replace the same tier files.
        if self.active_overlaps(&task.key).any(|t| t.state == TaskState::Running) {
            return false;
        }
        let base_table = Self::required_parent_table(task);
        // Historical coverage need not have retained completed build tasks.
        let proven = |coverage: bool| {
            self.cached_base_tier_proven(task) || {
                crate::observability::record_dependency_fallback();
                coverage
            }
        };
        let Some(physical_table) = base_table else { return proven(false) };
        let (slice, stream) = (task.key.slice, (task.key.source.clone(), task.key.project_id.clone(), physical_table));
        let Some((widest, slices)) = self.base_slices.get(&stream) else { return proven(false) };
        let (source, project_id, physical_table) = stream;
        let mut parent = TaskKey { physical_table, source, project_id, slice, operation: Operation::BaseRollup };
        let claimable = self.claimable.get(&Operation::BaseRollup);
        // Slices sort by start, so every overlap starts within `widest` before this one ends.
        let window = (
            std::ops::Bound::Excluded(TimeSlice { start_micros: slice.start_micros.saturating_sub(*widest), end_micros: i64::MAX }),
            std::ops::Bound::Excluded(TimeSlice { start_micros: slice.end_micros, end_micros: i64::MIN }),
        );
        let mut complete = Vec::new();
        for &candidate in slices.range(window) {
            #[cfg(test)]
            DEPENDENCY_VISITS.set(DEPENDENCY_VISITS.get() + 1);
            if !slice.overlaps(candidate.start_micros, candidate.end_micros) {
                continue;
            }
            parent.slice = candidate;
            match self.task(&parent).map(|parent| parent.state) {
                Some(TaskState::Pending | TaskState::Retry | TaskState::Running) if claimable.is_some_and(|keys| keys.contains(&parent)) => return false,
                Some(TaskState::Complete) => complete.push(candidate),
                _ => {}
            }
        }
        // Contiguous coverage of the slice by COMPLETE units of the required operation: the
        // `scan` walks start-sorted intervals and stops dead at the first gap.
        proven(
            complete
                .into_iter()
                .scan(slice.start_micros, |covered, interval| {
                    (interval.start_micros <= *covered).then(|| {
                        *covered = (*covered).max(interval.end_micros);
                        *covered
                    })
                })
                .any(|covered| covered >= slice.end_micros),
        )
    }

    pub fn attempts(&self, key: &TaskKey) -> u32 {
        self.task(key).map_or(0, |task| task.attempts)
    }

    pub(crate) fn note_state_refusal(&mut self, key: &TaskKey, bytes: u64) {
        if let Some(task) = self.task_mut(key) {
            task.refused_state_bytes = bytes;
        }
    }

    pub fn retry(&mut self, key: &TaskKey, reason: String, not_before_micros: i64) -> bool {
        let Some(task) = self.task_mut(key) else { return false };
        task.state = TaskState::Retry;
        tracing::debug!(?key, %reason, attempts = task.attempts, not_before_micros, "maintenance task retry");
        crate::observability::set_maintenance_retry_reason(&reason);
        crate::observability::count_maintenance_retry(&format!("{:?}", key.operation), &reason);
        task.retry_reason = Some(reason);
        task.deadline_micros = not_before_micros;
        self.mark_dirty(key.clone());
        true
    }

    /// Count a rebuild of `key` as escalated when its slice is wider than the dirt that armed
    /// it. Rows and bytes outside the dirt are ESTIMATED as the input's time share: the
    /// input is time-prorated per file, not measured per range.
    pub fn note_escalation(&self, key: &TaskKey, input_rows: u64, input_bytes: u64) {
        let Some(task) = self.task(key).filter(|task| !task.dirty.is_empty()) else { return };
        let (start, end) = (key.slice.start_micros, key.slice.end_micros);
        let outside: i64 = crate::rollup::uncovered(start, end, task.dirty.clone()).iter().map(|(lo, hi)| hi - lo).sum();
        if outside <= 0 {
            return;
        }
        let share = |total: u64| (u128::from(total) * outside as u128 / (end - start) as u128) as u64;
        let stats = crate::observability::maintenance_stats();
        stats.rollup_escalations.fetch_add(1, Relaxed);
        stats.rollup_escalated_rows.fetch_add(share(input_rows), Relaxed);
        stats.rollup_escalated_bytes.fetch_add(share(input_bytes), Relaxed);
    }

    pub fn complete(&mut self, key: &TaskKey) -> bool {
        self.finish(key, None)
    }

    pub fn publish(&mut self, key: &TaskKey, publication: Publication) -> bool {
        self.finish(key, Some(publication))
    }

    /// [`Self::publish`] for a unit that committed output at `now_micros`, which starts its
    /// sealed rebuild interval. A no-op completion rebuilt nothing and must not.
    pub fn publish_built(&mut self, key: &TaskKey, publication: Publication, paths: Vec<String>, now_micros: i64) -> bool {
        if let Some(task) = self.task_mut(key) {
            task.built_micros = Some(now_micros);
            task.built = (!paths.is_empty()).then(|| BuiltOutput { publication: Publication { evidence: None, ..publication.clone() }, paths });
        }
        self.finish(key, Some(publication))
    }

    /// Until when a re-mint of an already-built rollup slice over a date before today
    /// waits, so late rows batch into one rebuild per interval. Today's cells, never-built
    /// slices, and damage cells are never held. `tier_holes` is not an exemption: the late
    /// row's invalidation drops the day's coverage, so every held cell reads as a hole.
    fn rebuild_held_until(&self, task: &MaintenanceTask, now_micros: i64) -> Option<i64> {
        let until = task.built_micros?.saturating_add(SEALED_REBUILD_INTERVAL_MICROS);
        (until > now_micros
            && matches!(task.key.operation, Operation::BaseRollup | Operation::DerivedRollup)
            && task.key.slice.end_micros <= now_micros.div_euclid(DAY_MICROS) * DAY_MICROS
            && self.hole_rank(task) != 0)
            .then_some(until)
    }

    /// Mark a unit Complete. `None` leaves any existing publication untouched.
    fn finish(&mut self, key: &TaskKey, publication: Option<Publication>) -> bool {
        let Some(task) = self.task_mut(key) else { return false };
        task.state = TaskState::Complete;
        task.retry_reason = None;
        task.dirty.clear();
        if let Some(publication) = publication {
            task.publication = Some(publication);
        }
        self.mark_dirty(key.clone());
        self.note_dedup_edges(key);
        true
    }

    /// Give a claimed unit back WITHOUT charging it an attempt.
    ///
    /// `mark_running` increments `attempts` at claim time, so a unit released
    /// before doing any work must give that increment back or a restart looks
    /// exactly like a failed run. Returns false when the unit is not Running,
    /// which is the racy-but-harmless case of a concurrent state change.
    pub fn release_unstarted(&mut self, key: &TaskKey) -> bool {
        let Some(task) = self.task_mut(key) else { return false };
        if task.state != TaskState::Running {
            return false;
        }
        task.state = TaskState::Pending;
        task.attempts = task.attempts.saturating_sub(1);
        task.retry_reason = None;
        self.mark_dirty(key.clone());
        crate::observability::maintenance_stats().maintenance_unstarted_releases.fetch_add(1, Relaxed);
        true
    }

    /// A worker gave the task back without finishing it — an error, or a deadline it could
    /// not meet. Once is a blip: back off and retry whole. Twice means the slice does not fit
    /// its deadline, so bisect TIME (byte splitting does not cover this). Only positive
    /// evidence of a DETERMINISTIC plan error in `failure` suppresses the bisect.
    pub fn abandon_running(&mut self, key: &TaskKey, now_micros: i64, failure: Option<&str>) {
        if let Some(error) = failure.filter(|failure| is_schema_failure(failure)) {
            self.park_schema_failure(key, now_micros, error);
            return;
        }
        let attempts = self.task(key).map_or(1, |task| task.attempts);
        if failure.is_some_and(is_capacity_failure) {
            // Shared-pool contention says nothing about this task's health. Keep
            // it out of `worker_error` quarantine; repeated failures may still
            // split an intrinsically large unit through the ordinary capacity
            // path. Prod 2026-09-20 otherwise quarantined 113 rollups after one
            // over-admitted startup burst and left most workers idle for hours.
            self.retry_or_split(key, "resource_exhausted".to_owned(), now_micros.saturating_add(30_000_000), attempts);
            return;
        }
        if attempts >= 2 && self.split_task(key, SplitTrigger::RepeatedFailure, None, &[]) {
            return;
        }
        // Floored at this operation's OWN deadline, otherwise an unsplittable unit burns the
        // full deadline, waits out a backoff capped at 256s, and burns it again forever.
        let backoff_micros = exponential_backoff_micros(attempts);
        // Only after a REPEAT: the FairSpillPool can squeeze out a correctly sized unit that
        // would succeed untouched next pass.
        let delay_micros = if attempts >= 2 {
            let floor_micros = i64::try_from(operation_deadline_secs(key.operation).saturating_mul(1_000_000)).unwrap_or(i64::MAX);
            backoff_micros.max(floor_micros)
        } else {
            backoff_micros
        };
        self.retry(key, Self::WORKER_FAILURE_REASON.to_owned(), now_micros.saturating_add(delay_micros));
    }

    /// Retry, or split when the input did not FIT — here what overran is BYTES, which is what
    /// `byte_bounded_units` divides. One failure is tolerated (the pool is a FairSpillPool,
    /// so unrelated work can squeeze a unit out); only a repeat says it is too big.
    pub fn retry_or_split(&mut self, key: &TaskKey, reason: String, when_micros: i64, attempts: u32) {
        // A missing field is the opposite verdict: unplannable at any width.
        if is_schema_failure(&reason) {
            self.park_schema_failure(key, crate::support::now_micros(), &reason);
            return;
        }
        let repeated_capacity = attempts >= 2 && is_capacity_failure(&reason);
        if repeated_capacity && self.split_task(key, SplitTrigger::RepeatedFailure, None, &[]) {
            return;
        }
        // Split refused on a REPEATED capacity failure: the caller's delay is tuned for
        // transient contention, so use the exponential backoff instead of hot-looping.
        let escalated = crate::support::now_micros().saturating_add(exponential_backoff_micros(attempts));
        self.retry(key, reason, if repeated_capacity { when_micros.max(escalated) } else { when_micros });
    }

    /// `live` are the target's live slice ranges: a child boundary strictly inside one
    /// would leave that file uncontained by every child, so no publish could retire it.
    pub fn split_time_task(&mut self, key: &TaskKey, observed_bytes: u64, input: Option<InputFootprint>, live: &[(i64, i64)]) -> bool {
        self.split_task(key, SplitTrigger::Preflight(observed_bytes), input, live)
    }

    /// Bisect a rollup unit whose row-priced state is over half the state pool, so at
    /// least two such units co-run instead of each clamping to the pool alone. An
    /// input-priced unit (no prior rows) never splits here: that proxy over-prices
    /// sparse tiers several-fold, and big inputs already split on decode.
    pub fn split_state_task(
        &mut self, key: &TaskKey, row_priced_state: Option<u64>, state_capacity: u64, input_bytes: u64, input: Option<InputFootprint>, live: &[(i64, i64)],
    ) -> bool {
        state_over_half(row_priced_state, state_capacity) && self.split_task(key, SplitTrigger::State(input_bytes), input, live)
    }

    fn split_task(&mut self, key: &TaskKey, trigger: SplitTrigger, input: Option<InputFootprint>, live: &[(i64, i64)]) -> bool {
        // A Repair unit's cost is the FILE it rewrites; time-bisection cannot shrink a file
        // set, so every child would fight over the same file.
        if key.operation == Operation::Repair {
            crate::observability::maintenance_stats().split_declined_at_floor.fetch_add(1, Relaxed);
            return false;
        }
        let Some(index) = self.task_indices.get(key).copied() else { return false };
        let mut parent = self.snapshot.tasks[index].clone();
        // Children of a split read ALL of the parent's files, and `coarsen_to_width` needs
        // the stamp to refuse them later.
        parent.input = input.or(parent.input);
        // Bisecting halves BYTES only while the slice is wide enough to drop whole files;
        // below that the modelled cost keeps falling while the real one does not, so splits
        // "fit" on paper forever. Decline once a child costs most of its parent and let it
        // RUN — the runner hash-shards internally at any width.
        let observed_bytes = match trigger {
            SplitTrigger::Preflight(bytes) | SplitTrigger::State(bytes) => Some(bytes),
            SplitTrigger::RepeatedFailure => parent.preflight_decoded_bytes,
        };
        // A state split sheds by construction; the input shed test would hold it at
        // the file floor, where the state is still too big.
        if !matches!(trigger, SplitTrigger::State(_)) && observed_bytes.is_some_and(|bytes| !split_sheds_enough(parent.parent_measured_bytes, bytes)) {
            crate::observability::maintenance_stats().split_declined_at_floor.fetch_add(1, Relaxed);
            return false;
        }
        let cost = observed_bytes.unwrap_or(parent.estimated_decoded_bytes);
        let children = match trigger {
            SplitTrigger::Preflight(_) => byte_bounded_units(&parent, cost),
            SplitTrigger::State(_) | SplitTrigger::RepeatedFailure => bisect_time_unit(&parent, cost).map(Vec::from).unwrap_or_default(),
        };
        if children.len() <= 1 || children.iter().any(|child| child.hash_shards > 1) {
            crate::observability::maintenance_stats().split_declined_no_width.fetch_add(1, Relaxed);
            return false;
        }
        let crosses_live = |child: &MaintenanceTask| {
            let boundary = child.key.slice.end_micros;
            boundary < key.slice.end_micros && live.iter().any(|&(start, end)| start < boundary && boundary < end)
        };
        if children.iter().any(crosses_live) {
            return false;
        }
        let task = &mut self.snapshot.tasks[index];
        task.state = TaskState::Superseded;
        task.retry_reason = Some("split_into_smaller_slices".to_owned());
        self.mark_dirty(key.clone());
        for mut child in children {
            // What the PARENT measured; the child's modelled share is not trustworthy.
            child.parent_measured_bytes = observed_bytes;
            child.preflight_decoded_bytes = None;
            child.state = TaskState::Pending;
            child.attempts = 0;
            child.retry_reason = None;
            child.publication = None;
            child.built = None;
            // A split narrows the WORK, not the priority: without this the children rank by
            // their own narrow width and fall behind every day-wide unit.
            child.backfill_priority_micros = Some(parent.scheduling_width());
            self.upsert(child);
        }
        true
    }

    /// A process may die after selecting work. Running is not a durable lease;
    /// requeue it at boot so recovery produces redundant work, never a hole.
    pub fn requeue_running(&mut self, now_micros: i64) -> usize {
        self.edit_tasks(
            |task| task.state == TaskState::Running,
            |task| {
                task.state = TaskState::Retry;
                task.deadline_micros = now_micros;
                task.retry_reason = Some("coordinator_restart".to_owned());
            },
        )
    }

    pub fn tasks(&self) -> impl Iterator<Item = &MaintenanceTask> {
        self.snapshot.tasks.iter()
    }

    pub fn state(&self, key: &TaskKey) -> Option<TaskState> {
        self.task(key).map(|task| task.state)
    }

    /// Files this unit's footprint says it reads. `None` for a unit that has never been
    /// claimed, since `record_input` writes the footprint at claim time.
    pub fn input_files(&self, key: &TaskKey) -> Option<u32> {
        self.task(key).and_then(|task| task.input).map(|input| input.files)
    }

    pub fn rollup_slice_complete(&self, source: &str, project_id: &str, target: &str, slice: TimeSlice) -> bool {
        [Operation::BaseRollup, Operation::DerivedRollup].into_iter().any(|operation| {
            let key = TaskKey { physical_table: target.to_owned(), source: source.to_owned(), project_id: project_id.to_owned(), slice, operation };
            self.task(&key).is_some_and(|task| task.state == TaskState::Complete)
        })
    }

    pub fn published_rollups(&self, source: &str, target: &str) -> Vec<(TaskKey, Publication)> {
        self.snapshot
            .tasks
            .iter()
            .filter(|task| task.state == TaskState::Complete && task.key.source == source && task.key.physical_table == target)
            .filter_map(|task| task.publication.clone().map(|publication| (task.key.clone(), publication)))
            .collect()
    }

    /// Rows this project has PUBLISHED into `target` over slices overlapping `[start, end)`.
    /// Use instead of day-level `source_rows`, which is keyed on (project, date) and so reads
    /// a genuinely empty hour of a busy day as non-empty.
    pub fn published_rows_overlapping(&self, project_id: &str, target: &str, start: i64, end: i64) -> u64 {
        self.snapshot
            .tasks
            .iter()
            .filter(|task| task.key.project_id == project_id && task.key.physical_table == target && task.key.slice.overlaps(start, end))
            .filter_map(|task| task.publication.as_ref().map(|publication| publication.rows))
            .sum()
    }

    /// Reopen the COMPLETE derived cells built over a base range that has just been
    /// republished, returning how many. A derived cell's witness is the RAW partition, so a
    /// rebuilt base otherwise leaves it serving an aggregate of a base that no longer exists.
    ///
    /// Deliberately NOT `invalidate`: that would mint `Dedup` work, which a rollup rebuild
    /// says nothing about. Mints no task, so it cannot loop.
    pub fn reopen_derived_over(&mut self, project_id: &str, rollup_table: &str, start_micros: i64, end_micros: i64) -> usize {
        self.edit_tasks(
            |task| {
                task.state == TaskState::Complete
                    && task.key.operation == Operation::DerivedRollup
                    && task.key.project_id == project_id
                    && task.key.physical_table == rollup_table
                    && task.key.slice.overlaps(start_micros, end_micros)
            },
            |task| {
                task.set_state(TaskState::Pending);
                task.retry_reason = None;
                // `Publication` is what coverage is recovered from at boot; leaving it would
                // have the next process re-adopt the cell being replaced.
                task.publication = None;
                task.built = None;
            },
        )
    }

    /// Drop the built proofs of `project_id`'s rollup units over `source` overlapping
    /// `window` (all when `None`). For changes the row witness cannot see (DML rewrites,
    /// deletion vectors), whose output must not be re-adopted at boot.
    pub fn forget_built(&mut self, project_id: &str, source: &str, window: Option<(i64, i64)>, stale: impl Fn(&TaskKey) -> bool) -> usize {
        self.edit_tasks(
            |task| {
                task.built.is_some()
                    && task.key.project_id == project_id
                    && task.key.source == source
                    && window.is_none_or(|(start, end)| task.key.slice.overlaps(start, end))
                    && stale(&task.key)
            },
            |task| task.built = None,
        )
    }

    /// Built proofs of rollup units into `target` that are queued again rather than Complete.
    pub fn requeued_built(&self, source: &str, target: &str) -> Vec<(TaskKey, BuiltOutput)> {
        self.snapshot
            .tasks
            .iter()
            .filter(|task| task.state.is_active() && task.key.source == source && task.key.physical_table == target)
            .filter_map(|task| task.built.clone().map(|built| (task.key.clone(), built)))
            .collect()
    }

    pub(crate) fn rollup_policy_status(&self, table: &str) -> RollupPolicyStatus {
        match self.snapshot.rollup_policies.get(table).copied() {
            None => RollupPolicyStatus::NoOverride,
            Some(policy) if self.dirty_rollup_policies.contains(table) => RollupPolicyStatus::Pending(policy),
            Some(policy) => RollupPolicyStatus::Durable(policy),
        }
    }

    /// Persist an explicit policy change. Old binaries reject its record or v2 snapshot.
    pub fn set_rollup_build_policy(&mut self, source: &str, table: &str, policy: RollupBuildPolicy) -> anyhow::Result<()> {
        let schema = crate::schema::get_schema(source).ok_or_else(|| anyhow::anyhow!("unknown rollup source {source}"))?;
        let spec = schema.rollups.iter().find(|spec| spec.is_table(source, table)).ok_or_else(|| anyhow::anyhow!("unknown rollup tier {table}"))?;
        if let RollupBuildPolicy::ResumeFrom { start_micros } = policy {
            let grain = spec.grain_micros().filter(|grain| *grain > 0).ok_or_else(|| anyhow::anyhow!("invalid rollup grain for {table}"))?;
            anyhow::ensure!(start_micros.rem_euclid(grain) == 0, "resume boundary must align to the rollup grain");
        }
        if self.snapshot.rollup_policies.get(table) != Some(&policy) {
            self.snapshot.rollup_policies.insert(table.to_owned(), policy);
            self.snapshot.version = ROLLUP_POLICY_VERSION;
            self.dirty_rollup_policies.insert(table.to_owned());
            self.rebuild_claimable();
        }
        self.checkpoint()
    }

    /// A paused parent also suspends derived builds; no policy means legacy admission.
    pub fn rollup_build_allowed(&self, key: &TaskKey) -> bool {
        !matches!(key.operation, Operation::BaseRollup | Operation::DerivedRollup)
            || self.rollup_build_window(&key.source, &key.physical_table, key.slice) == Some(key.slice)
    }

    /// Narrow planning to the permitted interval. Existing claims must fit it completely.
    pub(crate) fn rollup_build_window(&self, source: &str, target: &str, mut range: TimeSlice) -> Option<TimeSlice> {
        if self.snapshot.rollup_policies.is_empty() {
            return Some(range);
        }
        let schema = crate::schema::get_schema(source);
        let grain = schema.and_then(|schema| schema.rollups.iter().find(|spec| spec.is_table(source, target))).and_then(|spec| spec.grain_micros());
        let mut table = target.to_owned();
        // A schema cycle must fail closed rather than loop in the scheduler.
        for _ in 0..=schema.as_ref().map_or(0, |schema| schema.rollups.len()) {
            // A failed policy write must not make an unpersisted resume executable.
            if self.dirty_rollup_policies.contains(&table) {
                return None;
            }
            match self.snapshot.rollup_policies.get(&table) {
                Some(RollupBuildPolicy::Paused) => return None,
                Some(RollupBuildPolicy::ResumeFrom { start_micros }) if range.start_micros < *start_micros => {
                    let grain = grain.filter(|grain| *grain > 0)?;
                    let remainder = start_micros.rem_euclid(grain);
                    // A finer parent boundary cannot authorize a partial child bucket.
                    range.start_micros = if remainder == 0 { *start_micros } else { start_micros.checked_add(grain - remainder)? };
                    if range.start_micros >= range.end_micros {
                        return None;
                    }
                }
                Some(RollupBuildPolicy::ResumeFrom { .. }) | None => {}
            }
            let Some(schema) = &schema else { return Some(range) };
            let Some(parent) = schema.rollups.iter().find(|spec| spec.is_table(source, &table)).and_then(|spec| spec.derive_from.as_deref()) else {
                return Some(range);
            };
            let parent = schema.rollups.iter().find(|spec| spec.name.as_deref() == Some(parent))?;
            table = parent.table_name(source);
        }
        None
    }

    pub fn source_cursor(&self, source: &str) -> Option<u64> {
        self.snapshot.source_cursors.get(source).copied()
    }

    pub fn set_source_cursor(&mut self, source: String, delta_version: u64) {
        let cursor = self.snapshot.source_cursors.entry(source.clone()).or_default();
        if delta_version > *cursor {
            *cursor = delta_version;
            self.dirty_cursors.insert(source);
        }
    }

    /// Append the pending journal records and fsync them. Called synchronously from tasks on
    /// the shared runtime, so the blocking `fsync` must go through
    /// `without_blocking_the_worker`; the mutex stays held across it for durability ordering.
    pub fn checkpoint(&mut self) -> anyhow::Result<()> {
        if self.append_dirty()? >= JOURNAL_COMPACT_BYTES {
            self.compact_due = true;
        }
        let _stats = crate::observability::BlockWatch::new("journal_stats_publish");
        self.publish_statistics_throttled();
        Ok(())
    }

    /// Append every dirty record and fsync it, returning the WAL's length.
    fn append_dirty(&mut self) -> anyhow::Result<u64> {
        let policies_changed = !self.dirty_rollup_policies.is_empty();
        if let Some(parent) = self.wal_path.parent() {
            fs::create_dir_all(parent)?;
        }
        let wal_len = if policies_changed || !self.dirty_tasks.is_empty() || !self.dirty_cursors.is_empty() || !self.removed_tasks.is_empty() {
            let Self { wal_path, incomplete_append, dirty_tasks, dirty_cursors, removed_tasks, dirty_rollup_policies, task_indices, snapshot, .. } = self;
            let (task_indices, snapshot) = (&*task_indices, &*snapshot);
            let mut wal = OpenOptions::new().create(true).append(true).open(&*wal_path)?;
            let durable = |key: &TaskKey| !is_derived_operation(key.operation);
            let serialize = crate::observability::BlockWatch::new("journal_checkpoint_serialize");
            let records = dirty_tasks
                .iter()
                .filter(|key| durable(key))
                .filter_map(|key| task_indices.get(key).map(|&index| JournalRecord::Task(Box::new(snapshot.tasks[index].clone()))))
                .chain(dirty_cursors.iter().filter_map(|source| {
                    (snapshot.source_cursors.get(source).copied()).map(|delta_version| JournalRecord::SourceCursor { source: source.clone(), delta_version })
                }))
                // AFTER the upserts, so a key removed and re-created in the same window keeps
                // the re-creation.
                .chain(removed_tasks.iter().filter(|key| durable(key)).cloned().map(JournalRecord::Removed))
                .chain(
                    dirty_rollup_policies
                        .iter()
                        .filter_map(|table| snapshot.rollup_policies.get(table).map(|&policy| JournalRecord::RollupPolicy { table: table.clone(), policy })),
                )
                .try_fold(Vec::new(), |mut records, record| {
                    serde_json::to_writer(&mut records, &record)?;
                    records.push(b'\n');
                    anyhow::Ok(records)
                })?;
            drop(serialize);
            let record_bytes = u64::try_from(records.len())?;
            let len = crate::support::without_blocking_the_worker(|| -> std::io::Result<u64> {
                let len = wal.metadata()?.len();
                let start = incomplete_append.unwrap_or(len);
                if start > len {
                    return Err(std::io::Error::new(ErrorKind::InvalidData, "maintenance journal shrank after a failed append"));
                }
                if start < len {
                    wal.set_len(start)?;
                    tracing::warn!(
                        discarded_bytes = len - start,
                        path = %wal_path.display(),
                        event = "maintenance_journal_failed_append_repaired"
                    );
                }
                *incomplete_append = Some(start);
                let _fsync = crate::observability::BlockWatch::new("journal_checkpoint_fsync");
                wal.write_all(&records)?;
                *incomplete_append = None;
                wal.sync_all()?;
                Ok(start.saturating_add(record_bytes))
            })?;
            dirty_tasks.clear();
            dirty_cursors.clear();
            dirty_rollup_policies.clear();
            removed_tasks.clear();
            len
        } else {
            fs::metadata(&self.wal_path).map_or(0, |metadata| metadata.len())
        };
        if policies_changed {
            self.rebuild_claimable();
        }
        Ok(wal_len)
    }

    /// How often `checkpoint` may recompute the maintenance gauges.
    ///
    /// Prod 2026-11-19: once a second this scan was ~7% of the journal lock's time, with
    /// 200 ms spikes every ingest ack queued behind.
    const STATS_PUBLISH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

    /// `publish_statistics`, but at most once per [`Self::STATS_PUBLISH_INTERVAL`] — it is a
    /// full scan of `snapshot.tasks` under the global journal mutex, costed by journal
    /// HISTORY rather than load. Call `publish_statistics` directly for an exact read now.
    fn publish_statistics_throttled(&mut self) {
        let now = std::time::Instant::now();
        if self.stats_published_at.is_some_and(|last| now.duration_since(last) < Self::STATS_PUBLISH_INTERVAL) {
            return;
        }
        self.stats_published_at = Some(now);
        self.publish_statistics();
    }

    /// Drop FINISHED tasks whose slice is past the abandonment horizon, which otherwise
    /// accumulate forever and are re-serialized by every `compact`. Pending work past the
    /// horizon stays — `beyond_horizon_tasks` is how the abandoned debt is sized.
    ///
    /// Goes through `retain_tasks` so each drop leaves a tombstone and survives a restart.
    pub fn prune_retired_history(&mut self, now_micros: i64, horizon_days: u16) -> usize {
        // The claimable set is permissive — it keeps whatever was mutated — so it
        // is re-derived on this same minute-scale sweep. Without it the set drifts
        // toward the journal's full size and the claim scan slowly gets its cost
        // back.
        self.rebuild_claimable();
        crate::observability::maintenance_stats().claimable_tasks.store(self.claimable_len() as u64, Relaxed);
        // The census's own edge: an instant or differently-sized cutoff drops the edge day's
        // early Complete slices while the census still enumerates the day, and the coverage
        // replay needs those records to prove them.
        let cutoff = backfill_horizon_start_micros(now_micros, horizon_days);
        // A derived unit past the horizon can never prove its base (the census no longer
        // builds it), so it would stay queued forever; pending BASE work stays as the debt gauge.
        let dropped = self.retain_tasks(|task| {
            task.key.slice.end_micros > cutoff || (task.state.is_active() && !(task.key.operation == Operation::DerivedRollup && task.state.is_waiting()))
        });
        if dropped != 0 {
            crate::observability::maintenance_stats().journal_retired_tasks_pruned.fetch_add(dropped as u64, Relaxed);
        }
        dropped
    }

    /// Compact now, holding the caller's lock throughout. Boot migrations and tests only:
    /// the live path is [`Self::take_due_compaction`], which writes without the lock.
    pub fn compact(&mut self) -> anyhow::Result<()> {
        let job = self.begin_compact()?;
        let written = job.write();
        self.finish_compact(job, written)
    }

    /// The due compaction, if one is owed and none is out.
    pub fn take_due_compaction(&mut self) -> anyhow::Result<Option<CompactJob>> {
        if !self.compact_due || self.compacting {
            return Ok(None);
        }
        self.begin_compact().map(Some)
    }

    /// Under the lock: make the WAL hold every durable state, then clone it. Recovery
    /// replays the whole WAL over the snapshot in order, so once each key's last WAL
    /// record equals its snapshot state, a crash before [`Self::finish_compact`]
    /// replays to the same journal. Clearing dirt WITHOUT appending it broke that: the
    /// stale WAL record would replay over the newer snapshot state.
    fn begin_compact(&mut self) -> anyhow::Result<CompactJob> {
        anyhow::ensure!(!self.compacting, "a maintenance journal compaction is already in flight");
        let wal_len = self.append_dirty()?;
        // Derived work is left out of the authoritative snapshot: a reload starts with none
        // of it and `plan_compaction_debt` re-derives it.
        let durable = Snapshot {
            version: self.snapshot.version,
            tasks: self.snapshot.tasks.iter().filter(|task| !is_derived_operation(task.key.operation)).cloned().collect(),
            source_cursors: self.snapshot.source_cursors.clone(),
            rollup_policies: self.snapshot.rollup_policies.clone(),
        };
        self.compacting = true;
        self.compact_due = false;
        Ok(CompactJob { durable, path: self.path.clone(), wal_len })
    }

    /// Under the lock again: drop the WAL prefix the written snapshot covers, keeping
    /// records appended while it was written. A failed write leaves the WAL whole and
    /// the compaction due again.
    pub fn finish_compact(&mut self, job: CompactJob, written: anyhow::Result<()>) -> anyhow::Result<()> {
        self.compacting = false;
        if let Err(error) = written {
            self.compact_due = true;
            return Err(error);
        }
        crate::support::without_blocking_the_worker(|| -> anyhow::Result<()> {
            let bytes = match fs::read(&self.wal_path) {
                Ok(bytes) => bytes,
                Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
                Err(error) => return Err(error.into()),
            };
            // A failed append's partial bytes are dropped here; its dirt is still queued.
            let end = self.incomplete_append.map_or(bytes.len(), |start| usize::try_from(start).unwrap_or(usize::MAX)).min(bytes.len());
            let start = usize::try_from(job.wal_len)?.min(end);
            crate::write::wal::write_atomic_with(&self.wal_path, true, |file| file.write_all(&bytes[start..end]))?;
            self.incomplete_append = None;
            Ok(())
        })
    }

    pub fn publish_statistics(&self) {
        let stats = crate::observability::maintenance_stats();
        stats.journal_stats_publishes.fetch_add(1, Relaxed);
        let mut counts = [0u64; 5];
        let mut backlog_bytes = 0u64;
        let mut sealed_debt_bytes = 0u64;
        let mut oldest_pended = u64::MAX;
        let mut oldest_due_tasks: Vec<&MaintenanceTask> = Vec::with_capacity(5);
        let mut beyond_horizon = 0u64;
        let mut latest_frontier_rollup: HashMap<(&str, &str, &str), &MaintenanceTask> = HashMap::new();
        let mut per_operation = [0u64; <Operation as strum::EnumCount>::COUNT];
        let (mut eligible_base_rollup, mut eligible_sealed) = (0u64, 0u64);
        let (mut quarantined, mut due_nonquarantined) = (0u64, 0u64);
        let now_micros = crate::support::now_micros();
        // One imperative pass: this walks the whole journal under its mutex.
        for task in &self.snapshot.tasks {
            let scheduled = task.state == TaskState::Running || self.rollup_build_allowed(&task.key);
            counts[task.state as usize] = counts[task.state as usize].saturating_add(1);
            if task.state.is_active() {
                backlog_bytes = backlog_bytes.saturating_add(task.estimated_decoded_bytes);
                // The age gauge covers only work the scheduler still intends to do; past the
                // horizon a task is abandoned and counted separately.
                if now_micros.saturating_sub(task.key.slice.end_micros) > STARVATION_HORIZON_MICROS {
                    beyond_horizon = beyond_horizon.saturating_add(1);
                } else if scheduled {
                    oldest_pended = oldest_pended.min(task.pended_unix_ms.unwrap_or(task.created_unix_ms));
                }
                if task.key.operation == Operation::SealedConsolidation {
                    sealed_debt_bytes = sealed_debt_bytes.saturating_add(task.estimated_decoded_bytes);
                }
                // Per-operation split, plus what is claimable now: when coverage stalls, is
                // the work absent, ineligible, or out-competed?
                per_operation[task.key.operation as usize] = per_operation[task.key.operation as usize].saturating_add(1);
                if task.state.is_waiting() && Self::is_quarantined(task) {
                    quarantined = quarantined.saturating_add(1);
                }
                if scheduled && task.state.is_waiting() && task.deadline_micros <= now_micros {
                    if !Self::is_quarantined(task) {
                        due_nonquarantined = due_nonquarantined.saturating_add(1);
                        let at = oldest_due_tasks.partition_point(|old| (old.deadline_micros, &old.key) < (task.deadline_micros, &task.key));
                        if at < 5 {
                            oldest_due_tasks.insert(at, task);
                            oldest_due_tasks.truncate(5);
                        }
                    }
                    if task.key.operation == Operation::BaseRollup {
                        eligible_base_rollup = eligible_base_rollup.saturating_add(1);
                    }
                    if !is_frontier_task(task, now_micros) {
                        eligible_sealed = eligible_sealed.saturating_add(1);
                    }
                }
            }
            if scheduled {
                track_latest_frontier_rollup(&mut latest_frontier_rollup, task, now_micros);
            }
        }
        stats.pending_dedup.store(per_operation[Operation::Dedup as usize], Relaxed);
        stats.pending_base_rollup.store(per_operation[Operation::BaseRollup as usize], Relaxed);
        stats.pending_derived_rollup.store(per_operation[Operation::DerivedRollup as usize], Relaxed);
        stats.pending_hot_packing.store(per_operation[Operation::HotPacking as usize], Relaxed);
        stats.pending_sealed_consolidation.store(per_operation[Operation::SealedConsolidation as usize], Relaxed);
        stats.pending_repair.store(per_operation[Operation::Repair as usize], Relaxed);
        stats.eligible_base_rollup.store(eligible_base_rollup, Relaxed);
        stats.eligible_sealed_total.store(eligible_sealed, Relaxed);
        stats.maintenance_tasks_pending.store(counts[TaskState::Pending as usize], Relaxed);
        stats.maintenance_tasks_running.store(counts[TaskState::Running as usize], Relaxed);
        stats.maintenance_tasks_retry.store(counts[TaskState::Retry as usize], Relaxed);
        stats.maintenance_tasks_quarantined.store(quarantined, Relaxed);
        stats.maintenance_tasks_due_nonquarantined.store(due_nonquarantined, Relaxed);
        stats.maintenance_tasks_complete.store(counts[TaskState::Complete as usize].saturating_add(counts[TaskState::Superseded as usize]), Relaxed);
        stats.maintenance_backlog_bytes.store(backlog_bytes, Relaxed);
        stats.sealed_compaction_debt_bytes.store(sealed_debt_bytes, Relaxed);
        // An idle lane is a fresh one: with no sealed work queued there is nothing to commit,
        // and letting the gauge age through idleness pages on a healthy lane.
        if per_operation[Operation::SealedConsolidation as usize] == 0 {
            stats.last_sealed_commit_unix.store(u64::try_from(now_micros.div_euclid(1_000_000)).unwrap_or_default(), Relaxed);
        }
        let eligible_lag_secs = frontier_lag_secs(latest_frontier_rollup.values().copied(), now_micros);
        stats.maintenance_eligible_watermark_lag_secs.store(eligible_lag_secs, Relaxed);
        self.frontier_lag_secs.store(eligible_lag_secs, Relaxed);
        stats
            .maintenance_raw_tail_duration_secs
            .store(u64::try_from(FINALIZATION_DELAY_MICROS / 1_000_000).unwrap_or_default().saturating_add(eligible_lag_secs), Relaxed);
        let processed = stats.maintenance_processed_bytes.load(Relaxed);
        let mut sample = lock(THROUGHPUT_SAMPLE.get_or_init(|| Mutex::new((now_micros, processed))));
        let elapsed = now_micros.saturating_sub(sample.0);
        if elapsed >= 1_000_000 {
            let rate = processed.saturating_sub(sample.1).saturating_mul(1_000_000) / u64::try_from(elapsed).unwrap_or(u64::MAX).max(1);
            stats.maintenance_processed_bytes_per_sec.store(rate, Relaxed);
            *sample = (now_micros, processed);
        }
        let now = u64::try_from(now_micros.div_euclid(1_000)).unwrap_or_default();
        let oldest_age_secs = if oldest_pended != u64::MAX { now.saturating_sub(oldest_pended) / 1_000 } else { 0 };
        stats.maintenance_oldest_task_age_secs.store(oldest_age_secs, Relaxed);
        // Sorted by deadline, so the head is the oldest due task.
        let oldest_due_secs =
            oldest_due_tasks.first().map_or(0, |task| u64::try_from(now_micros.saturating_sub(task.deadline_micros) / 1_000_000).unwrap_or_default());
        stats.maintenance_oldest_due_unclaimed_age_secs.store(oldest_due_secs, Relaxed);
        let tasks = oldest_due_tasks
            .into_iter()
            .map(|task| DueTaskDiagnostic {
                key: task.key.clone(),
                state: task.state,
                deadline_micros: task.deadline_micros,
                built_micros: task.built_micros,
                rebuild_held_until_micros: self.rebuild_held_until(task, now_micros),
                attempts: task.attempts,
                retry_reason: task.retry_reason.clone(),
                required_parent_table: Self::required_parent_table(task),
                eligibility_refusal: self.refusal_reason(task, now_micros),
            })
            .collect();
        *lock(&DUE_TASK_SNAPSHOT) =
            Some(DueTaskSnapshot { observed_at_micros: now_micros, due_nonquarantined, oldest_due_unclaimed_age_seconds: oldest_due_secs, tasks });
        stats.maintenance_beyond_horizon_tasks.store(beyond_horizon, Relaxed);
    }
}

impl TaskState {
    /// Work the scheduler still intends to do. `Superseded` is terminal too: it is
    /// what a split leaves on a parent, and it is never claimable.
    pub(crate) fn is_active(self) -> bool {
        !matches!(self, Self::Complete | Self::Superseded)
    }

    /// Queued and eligible to be claimed or retried, as opposed to running, settled, or
    /// quarantined (quarantine is tracked separately, via `is_quarantined`, not as a state).
    pub(crate) fn is_waiting(self) -> bool {
        matches!(self, Self::Pending | Self::Retry)
    }
}

/// The claim-order key `claim_next` minimises: see `TaskJournal::rank`.
///
/// A struct rather than a tuple because the FIELD ORDER IS THE POLICY — derived
/// `Ord` compares in declaration order, so moving a line here silently changes
/// what the fleet runs first.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct Rank {
    class: u8,
    hole_present: u8,
    starved: u8,
    hole: u8,
    not_adjacent: u8,
    width: i64,
    benefit: i64,
    order: i64,
}

/// The mutable task fields [`TaskJournal::rank`] reads.
///
/// Compared instead of hooking every mutation: `snapshot.tasks[index]` is
/// written in eight places that bypass `task_mut`, and a missed hook would
/// mis-order claims SILENTLY. Two field reads cost far less than `rank` and
/// cannot be forgotten. Everything else `rank` touches is either the key (fixed
/// for a slot) or a bulk set covered by a generation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RankInputs {
    width: i64,
    files: u32,
}

impl RankInputs {
    fn of(task: &MaintenanceTask) -> Self {
        Self { width: task.scheduling_width(), files: task.input.map_or(0, |input| input.files) }
    }
}

/// A memoised [`Rank`] with everything needed to prove it still holds.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CachedRank {
    rank: Rank,
    /// First `now_micros` at which `rank` could differ. `rank` depends on time
    /// only through STEP functions of `now - slice.end` — the frontier interval,
    /// the starvation floor (which also flips the recency sign), and the graded
    /// term's day steps — so the next boundary is EXACT and the cache needs no
    /// expiry guess. See `scheduling_class_until`.
    valid_until: i64,
    generation: u64,
    dedup_generation: u64,
    inputs: RankInputs,
}

/// Interior-mutable [`CachedRank`] slot, so the claim walk memoises through
/// `&MaintenanceTask` without `&mut` plumbing. `Cell`, not `RefCell`, because
/// `CachedRank: Copy` — no borrow flag, no runtime cost.
///
/// Equality is unconditional and `Clone` yields an EMPTY slot. A cache must not
/// make two equal tasks compare unequal, and a clone that escapes the journal
/// (every `claim_next` returns one) must not carry a rank the journal will later
/// invalidate without it knowing — which also makes `insert_task` safe for free.
#[derive(Debug, Default)]
pub(crate) struct RankCache(std::cell::Cell<Option<CachedRank>>);

impl Clone for RankCache {
    fn clone(&self) -> Self {
        Self::default()
    }
}

impl PartialEq for RankCache {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}

impl Eq for RankCache {}

// How long past SEALING a partition may carry debt before it is overdue. Raising this does
// NOT protect the query window — `starved` beats non-starved outright, so a higher threshold
// evicts the window from the privileged lane. Bound the claim share instead (see `claim_next`).
const STARVATION_MICROS: i64 = 3 * DAY_MICROS;
/// The window dashboards read, and therefore the window maintenance has to keep clean.
const QUERY_WINDOW_MICROS: i64 = 14 * DAY_MICROS;
/// Upper bound on starvation escalation: without it every sealed partition older than a day
/// qualifies, and a flag everything sets sorts nothing. Beyond it a task gains one step per
/// further day (the graded term in `scheduling_class`) rather than hitting a hard cut-off,
/// which would make the far tail unreachable.
pub(crate) const STARVATION_HORIZON_MICROS: i64 = 31 * DAY_MICROS;

/// Midnight `days` whole days before today: the edge of the rollup backfill horizon. The
/// census and the journal prune both use it, so a finished slice's proof outlives the day
/// the census still enumerates. `0` (backfill off) falls back to the starvation horizon.
pub(crate) fn backfill_horizon_start_micros(now_micros: i64, days: u16) -> i64 {
    let horizon = if days == 0 { STARVATION_HORIZON_MICROS } else { i64::from(days) * DAY_MICROS };
    now_micros.div_euclid(DAY_MICROS).saturating_mul(DAY_MICROS).saturating_sub(horizon)
}

#[cfg(test)]
fn scheduling_class(task: &MaintenanceTask, now_micros: i64) -> (u8, u8, i64, i64, i64) {
    scheduling_class_until(task, now_micros).0
}

/// [`scheduling_class`], plus the first `now_micros` at which it could CHANGE.
///
/// Every time dependence below is a STEP function, so the boundary is exact
/// rather than a guess: the frontier interval `[slice.start, slice.end + 24 h]`,
/// the starvation floor at `slice.end + 3 d` (which also flips the recency
/// sign), and the graded term's day steps past `slice.end + 31 d`. The returned
/// value is always strictly greater than `now_micros`, which is what stops
/// `rank`'s memo from recomputing on every call.
///
/// It is a bound, not a promise of change: recomputing one claim early costs a
/// rank, recomputing one late would mis-order a claim.
fn scheduling_class_until(task: &MaintenanceTask, now_micros: i64) -> ((u8, u8, i64, i64, i64), i64) {
    let end = task.key.slice.end_micros;
    let frontier_until = if task.key.operation == Operation::SealedConsolidation {
        i64::MAX
    } else if now_micros < task.key.slice.start_micros {
        task.key.slice.start_micros
    } else if now_micros <= end.saturating_add(LIVE_FRONTIER_WINDOW_MICROS) {
        end.saturating_add(LIVE_FRONTIER_WINDOW_MICROS).saturating_add(1)
    } else {
        i64::MAX
    };
    if is_frontier_task(task, now_micros) {
        // Smaller tuples run first, so negating makes the newest minute the most urgent while
        // keeping all projects in that minute deadline-equivalent.
        ((0, 0, 0, 0, -end.div_euclid(PRIORITY_BUCKET_MICROS)), frontier_until)
    } else {
        // Newest slice first, but WIDTH outranks recency: a day-sized unit is the only kind
        // that advances the horizon, and a freshly sealed day carries ~144 ten-minute units
        // per project per tier.
        //
        // A SEALED task's age is how long its DATA has been sealed, NOT how long its record
        // has existed — records are re-created constantly, so a record birthday makes the
        // threshold unreachable and starves coarsened output.
        let waited = now_micros.saturating_sub(end);
        // Below the floor the only pending change is reaching it; past it, the
        // graded term steps once per day, so the next step is the next boundary.
        let starve_until = if waited < STARVATION_MICROS {
            end.saturating_add(STARVATION_MICROS)
        } else {
            let steps = waited.saturating_sub(STARVATION_HORIZON_MICROS).max(0) / DAY_MICROS;
            end.saturating_add(STARVATION_HORIZON_MICROS).saturating_add(steps.saturating_add(1).saturating_mul(DAY_MICROS))
        };
        // The horizon is a SLOPE, not a cliff: below the floor is worst, the whole
        // [floor, horizon] band ties, and each further DAY past it is one step better.
        // Graded in DAYS because `claim_next` matches the winning tuple EXACTLY — a
        // continuous key would make one unit the sole winner and defeat `fair_cursors`.
        let age_score = if waited < STARVATION_MICROS {
            u8::MAX
        } else {
            (u8::MAX - 1).saturating_sub(u8::try_from(waited.saturating_sub(STARVATION_HORIZON_MICROS).max(0) / DAY_MICROS).unwrap_or(u8::MAX))
        };
        // Starved work drains OLDEST-first; fresh work stays newest-first. Both halves are
        // needed: escalating a task but still ordering it by recency changes nothing.
        let recency = task.key.slice.end_micros.div_euclid(PRIORITY_BUCKET_MICROS);
        // File hygiene ranks by BENEFIT, not date: every hygiene unit is day-wide, so
        // `-width` is constant among them. Zero files orders LAST — "benefit unknown".
        let benefit_bucket = match task.key.operation {
            // Bucketed for the same reason recency is: an exact tuple match plus a raw file
            // count would make one cell the sole winner of every claim.
            Operation::SealedConsolidation | Operation::HotPacking | Operation::Repair => task.input.map_or(0, |input| input.files) / BENEFIT_BUCKET_FILES,
            _ => 0,
        };
        let benefit = -i64::from(benefit_bucket);
        // Hygiene is cost/benefit work: a newly sealed 400-file cell must not sit
        // behind a three-file cell merely because the latter crossed a three-day
        // threshold. Fold file-count benefit into the age score rather than
        // putting it after age as a powerless tiebreak. The score remains u8 and
        // age keeps improving one step per day past the horizon, so small old
        // cells still become strictly best instead of starving forever.
        let starved = age_score.saturating_sub(u8::try_from(benefit_bucket).unwrap_or(u8::MAX));
        // Keyed on the AGE, not on `starved`: the graded term is 254 in-band, not 0, so
        // testing the rank value here would flip the whole backlog to newest-first. Width
        // goes through `scheduling_width` so splitting does not demote a unit's children.
        ((1, starved, -task.scheduling_width(), benefit, if waited >= STARVATION_MICROS { recency } else { -recency }), frontier_until.min(starve_until))
    }
}

/// Does this task make its (project, date, tier) cell ineligible for re-planning?
///
/// Only work that will actually RUN may veto: `Superseded` is never claimable, so letting it
/// block would mark every split day "already queued" permanently. Only the operations a
/// backfill enqueues count — unrelated file debt must not veto.
pub fn blocks_rollup_backfill(task: &MaintenanceTask) -> bool {
    matches!(task.key.operation, Operation::Dedup | Operation::BaseRollup | Operation::DerivedRollup) && task.state.is_active()
}

/// The 2^attempts-seconds backoff both failure paths must agree on, capped at 256s.
fn exponential_backoff_micros(attempts: u32) -> i64 {
    i64::try_from((1u64 << attempts.min(8)).saturating_mul(1_000_000)).unwrap_or(i64::MAX)
}

fn is_live_frontier(slice: TimeSlice, now_micros: i64) -> bool {
    slice.end_micros >= now_micros.saturating_sub(LIVE_FRONTIER_WINDOW_MICROS) && slice.start_micros <= now_micros
}

/// Past the frontier window, so the slice can no longer gain rows. NOT `!is_live_frontier`:
/// that also holds for a slice that has not STARTED, and fusing the future cells a write
/// minted produced a day-wide unit that retries until the day ends and blocks every
/// derived hour inside it.
fn is_sealed(slice: TimeSlice, now_micros: i64) -> bool {
    slice.end_micros < now_micros.saturating_sub(LIVE_FRONTIER_WINDOW_MICROS)
}

/// Whether a TASK is live-frontier work — not the same question as whether its slice is
/// inside the frontier window. `SealedConsolidation` never is, whatever its slice says, since
/// `is_live_frontier` stays true for 24 h after a slice ENDS and class is STRICT priority.
fn is_frontier_task(task: &MaintenanceTask, now_micros: i64) -> bool {
    task.key.operation != Operation::SealedConsolidation && is_live_frontier(task.key.slice, now_micros)
}

/// A task's slice as a calendar date, `None` if the start timestamp is out of `chrono`'s range.
fn task_date(task: &MaintenanceTask) -> Option<String> {
    chrono::DateTime::from_timestamp_micros(task.key.slice.start_micros).map(|time| time.date_naive().to_string())
}

fn track_latest_frontier_rollup<'a>(latest: &mut HashMap<(&'a str, &'a str, &'a str), &'a MaintenanceTask>, task: &'a MaintenanceTask, now_micros: i64) {
    if task.key.operation != Operation::BaseRollup || !is_live_frontier(task.key.slice, now_micros) {
        return;
    }
    let stream = (task.key.source.as_str(), task.key.project_id.as_str(), task.key.physical_table.as_str());
    let rank = |task: &MaintenanceTask| (task.key.slice.end_micros, task.state.is_active(), task.deadline_micros);
    if latest.get(&stream).is_none_or(|current| rank(task) > rank(current)) {
        latest.insert(stream, task);
    }
}

fn frontier_lag_secs<'a>(tasks: impl IntoIterator<Item = &'a MaintenanceTask>, now_micros: i64) -> u64 {
    tasks
        .into_iter()
        .filter(|task| task.state.is_active() && task.deadline_micros <= now_micros)
        .map(|task| u64::try_from(now_micros.saturating_sub(task.deadline_micros).div_euclid(1_000_000)).unwrap_or_default())
        .max()
        .unwrap_or_default()
}

/// Frontier lag over the latest base-rollup task of each stream.
#[cfg(test)]
fn live_frontier_lag_secs<'a>(tasks: impl IntoIterator<Item = &'a MaintenanceTask>, now_micros: i64) -> u64 {
    let mut latest: HashMap<(&str, &str, &str), &MaintenanceTask> = HashMap::new();
    for task in tasks {
        track_latest_frontier_rollup(&mut latest, task, now_micros);
    }
    frontier_lag_secs(latest.values().copied(), now_micros)
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Resources {
    pub cpu: u32,
    pub decoded_bytes: u64,
    /// Rollup aggregate state: heap the unit allocates OUTSIDE every pool, so
    /// `decoded_bytes` cannot see it. Priced by [`rollup_state_bytes`].
    pub state_bytes: u64,
    pub object_reads: u32,
    pub object_writes: u32,
}

impl Resources {
    pub(crate) fn rewrite(decoded_bytes: u64) -> Self {
        let decoded_bytes = decoded_bytes.clamp(1, MAX_DECODED_BYTES);
        Self { cpu: crate::database::Database::admission_cpu_cost(decoded_bytes), decoded_bytes, object_reads: 1, object_writes: 1, ..Self::default() }
    }
}

/// Measured prod 2026-09-27, `metrics_1m_v2` (one t-digest): 43.5 GB for a 1.06M-row
/// unit run alone, ~30 GB for three co-running units totalling 720k rows, 4.2 GB
/// for six totalling 89k — 43-50 KB per output row across slice widths and shard
/// counts. Shards do NOT divide it: every shard holds ~every group.
pub const ROLLUP_STATE_BYTES_PER_ROW_SKETCH: u64 = 48 << 10;
/// A sketch-less tier's group row: keys plus a few scalar accumulators. Measured prod
/// 2026-11-20: an hour of the demo project's `series_5m_v1` (~1.08M rows) held 190-250 MB
/// of the coordinator pool, ~230 B/row. Priced as one sketch it was 52 GB, clamped to the
/// whole pool, and every such hour ran alone with the rollup lane queued behind it.
pub const ROLLUP_STATE_BYTES_PER_PLAIN_ROW: u64 = 2 << 10;
/// With no prior publication to count: the same units' peak was 24-31x their
/// decoded input. Over-prices sparse tiers several-fold, which only serializes them.
pub const ROLLUP_STATE_PER_INPUT_BYTE: u64 = 32;

/// Heap a rollup unit's aggregate state will reach, from the rows its slice
/// published last time (scaled to this slice by [`prior_output_rows`]), else from
/// its decoded input. Linear in `sketches` (t-digest/HLL measures) — inferred:
/// only single-sketch tiers have a clean measurement.
pub fn rollup_state_bytes(sketches: usize, prior_output_rows: Option<u64>, input_decoded_bytes: u64) -> u64 {
    let per_row = (sketches as u64).saturating_mul(ROLLUP_STATE_BYTES_PER_ROW_SKETCH).max(ROLLUP_STATE_BYTES_PER_PLAIN_ROW);
    // The input multiple was measured on a one-sketch tier; a sketch-less tier's groups cost
    // `PLAIN_ROW / ROW_SKETCH` of that. Prod 11-20: the new gen_ai_1m tier's first builds
    // priced 32x input, clamped to the whole pool and ran alone while using ~1 MB.
    prior_output_rows.map_or_else(
        || {
            input_decoded_bytes.saturating_mul(ROLLUP_STATE_PER_INPUT_BYTE).saturating_mul(per_row.min(ROLLUP_STATE_BYTES_PER_ROW_SKETCH))
                / ROLLUP_STATE_BYTES_PER_ROW_SKETCH
        },
        |rows| rows.saturating_mul(per_row),
    )
}

/// Rows a unit over `slice` will publish, extrapolated from the published
/// `((start, end), rows)` slices it overlaps at their row density. Each file of a
/// slice carries the slice's total, hence the dedupe by range.
pub fn prior_output_rows(published: impl IntoIterator<Item = ((i64, i64), u64)>, slice: TimeSlice) -> Option<u64> {
    let ranges: HashMap<(i64, i64), u64> = published.into_iter().filter(|((start, end), _)| start < end).collect();
    let (rows, covered) = ranges.into_iter().fold((0f64, 0i64), |(rows, covered), ((start, end), count)| {
        let overlap = end.min(slice.end_micros) - start.max(slice.start_micros);
        if overlap <= 0 { (rows, covered) } else { (rows + count as f64 * overlap as f64 / (end - start) as f64, covered + overlap) }
    });
    (covered > 0).then(|| (rows * slice.width() as f64 / covered as f64).ceil() as u64)
}

/// Apply one integer method fieldwise; the field list lives here, not in every op.
macro_rules! resources_zip {
    ($op:ident, $a:expr, $b:expr) => {{
        let (a, b) = ($a, $b);
        Resources {
            cpu: a.cpu.$op(b.cpu),
            decoded_bytes: a.decoded_bytes.$op(b.decoded_bytes),
            state_bytes: a.state_bytes.$op(b.state_bytes),
            object_reads: a.object_reads.$op(b.object_reads),
            object_writes: a.object_writes.$op(b.object_writes),
        }
    }};
}

#[derive(Debug)]
struct AdmissionState {
    capacity: Resources,
    /// Tracked as USED rather than available on purpose. The decoded-bytes
    /// ceiling is recomputed from live memory on every admission, and a ceiling
    /// that can move cannot be the basis of a running `available` — shrinking it
    /// would retroactively un-reserve bytes that in-flight units are still
    /// holding. Usage is a fact; the ceiling is a decision made against it.
    used: Resources,
    /// The static reservation the adaptive ceiling falls back to under load.
    cpu_base: u32,
    /// The part of `used.state_bytes` held by frontier units, which alone may use the reserve.
    frontier_state: u64,
    waiter: Option<StateWaiter>,
}

/// A rollup unit refused state, holding a claim on the pool as it drains: small
/// units always fit in what is left, so without one a whale is admitted only when
/// the pool happens to empty (prod: a 24h slice retried ~19 times, never ran).
#[derive(Clone, Copy, Debug)]
struct StateWaiter {
    id: u64,
    state_bytes: u64,
    last_seen_micros: i64,
}

/// A waiter that stopped retrying (completed elsewhere, cancelled, restarted) lapses
/// after this; live ones retry every few seconds via `admission_backoff_for`.
pub const STATE_WAITER_STALE_MICROS: i64 = 120 * 1_000_000;

/// Share of the state pool (1/N) only frontier units may use, so a waiting or running
/// whale never stalls dashboard freshness. A tenth of prod's ~26 GiB is ~3.7 of the
/// ~0.7 GiB ten-minute cells measured 2026-09-27.
const FRONTIER_STATE_RESERVE_DIVISOR: u64 = 10;

#[derive(Clone, Copy, Debug)]
pub(crate) struct ClaimBudget {
    pub(crate) cpu: u32,
    frontier: u64,
    sealed: u64,
}

impl ClaimBudget {
    pub(crate) fn cpu(cpu: u32) -> Self {
        Self { cpu, frontier: u64::MAX, sealed: u64::MAX }
    }
}

/// Who is asking for rollup state: an identity to hold the waiter reservation, and
/// whether it is live-frontier work entitled to the reserve.
#[derive(Clone, Copy, Debug)]
pub struct StateRequester {
    pub id: u64,
    pub frontier: bool,
}

impl StateRequester {
    pub fn for_task(key: &TaskKey, now_micros: i64) -> Self {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
        Self { id: BuildHasherDefault::<DefaultHasher>::default().hash_one(key), frontier: is_live_frontier(key.slice, now_micros) }
    }
}

/// The dimensions that refused an admission, for the `admission_busy:<dims>` retry reason.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Refused(u8);

impl Refused {
    const NAMES: [&str; 7] = ["cpu", "decoded", "state", "state_waiter", "reads", "writes", "memory"];
    pub const CPU: Self = Self(1);
    pub const DECODED: Self = Self(1 << 1);
    pub const STATE: Self = Self(1 << 2);
    pub const STATE_WAITER: Self = Self(1 << 3);
    pub const READS: Self = Self(1 << 4);
    pub const WRITES: Self = Self(1 << 5);
    pub const MEMORY: Self = Self(1 << 6);

    pub(crate) fn state_limited(self) -> bool {
        self.0 & Self::STATE.0 != 0
    }

    fn add(&mut self, dim: Self, stat: Option<&AtomicU64>) {
        self.0 |= dim.0;
        if let Some(stat) = stat {
            stat.fetch_add(1, Relaxed);
        }
    }
}

impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&Self::NAMES.iter().enumerate().filter(|(bit, _)| self.0 & (1 << bit) != 0).map(|(_, name)| name).join("+"))
    }
}

impl AdmissionState {
    fn cpu_limit(&self, lane: AdmissionLane) -> u32 {
        let stats = crate::observability::maintenance_stats();
        // Scale the CPU dimension by measured starvation, and hold back a slice
        // so rollups cannot be crowded out by continuous compaction work. Every
        // resource remains independently binding; publish refusals below so a
        // smaller I/O or memory capacity cannot masquerade as CPU saturation.
        // A `FLAG SET` capacity takes effect at the next admission; permits already
        // held keep their tokens, and usage above a lowered ceiling only refuses.
        let cpu_capacity = crate::config::RuntimeFlag::TimefusionMaintenanceCpuTokens.override_value().unwrap_or(self.capacity.cpu);
        let publish = |gauge: &AtomicU64, value: u32| {
            if gauge.load(Relaxed) != u64::from(value) {
                gauge.store(u64::from(value), Relaxed);
            }
        };
        publish(&stats.maintenance_cpu_tokens_capacity, cpu_capacity);
        let global_ceiling = lag_scaled_cpu_ceiling(self.cpu_base.min(cpu_capacity), cpu_capacity);
        let reserved = rollup_reserved_cpu(global_ceiling);
        publish(&stats.maintenance_cpu_tokens_limit, global_ceiling);
        publish(&stats.maintenance_rollup_reserved_cpu_tokens, reserved);
        match lane {
            AdmissionLane::Rollup => global_ceiling,
            AdmissionLane::Other => global_ceiling.saturating_sub(reserved).max(1),
        }
    }

    fn state_limit(&self) -> u64 {
        self.capacity.state_bytes - self.capacity.state_bytes / FRONTIER_STATE_RESERVE_DIVISOR
    }

    fn state_room(&self, frontier: bool) -> u64 {
        let free = self.capacity.state_bytes.saturating_sub(self.used.state_bytes);
        if frontier { free } else { free.min(self.state_limit().saturating_sub(self.used.state_bytes - self.frontier_state)) }
    }

    fn available(&self) -> Resources {
        resources_zip!(saturating_sub, self.capacity, self.used)
    }
}

/// Non-queuing multi-resource admission. Workers that cannot reserve every
/// resource return to the durable queue instead of sleeping on a semaphore.
#[derive(Clone, Debug)]
pub struct AdmissionController(Arc<Mutex<AdmissionState>>);

/// The largest single unit a pool at this occupancy will admit: the size cap
/// scales linearly with the free fraction, so a busy pool admits only small work.
fn occupancy_scaled_ceiling(available: u64, capacity: u64) -> u64 {
    /// A busy pool must still admit work this small, or hygiene starves.
    const FLOOR: u64 = MAX_DECODED_BYTES / 16;
    /// Free fraction at which the FULL cap is granted, as a divisor: 2 = half
    /// free. It must not be 1: no working pool is ever fully free, so a unit
    /// priced at exactly `MAX_DECODED_BYTES` — which is what the splitter
    /// produces — would then be refused forever.
    const FULL_CAP_AT_FREE_FRACTION: u128 = 2;
    let scaled = (u128::from(MAX_DECODED_BYTES) * FULL_CAP_AT_FREE_FRACTION * u128::from(available) / u128::from(capacity.max(1))) as u64;
    scaled.clamp(FLOOR, MAX_DECODED_BYTES)
}

/// Which lane is asking. Rollups get a reserved share because they lose every
/// race otherwise: compaction and dedup arrive continuously while rollups queue
/// behind them, and prod 2026-09-19 ran 1,690 eligible base-rollup units with
/// `rollup_hits_full_total` at ZERO — not one query served from a full rollup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmissionLane {
    Rollup,
    Other,
}

/// CPU slots reserved for rollups, which no other lane may take.
///
/// Measured on prod 2026-09-20, hours after the reservation shipped at 2: base
/// rollups ran 6 units per 5 min while `pending_base_rollup` sat at 2198 and
/// GREW (1690 -> 2198). Compaction arrives continuously and saturates the rest
/// of the ceiling, so "reserved" was also the ceiling rollups ever got — 72
/// units/hour, a 30-HOUR drain, slower than new dirty partitions appear.
///
/// Eight leaves other lanes 16 of the 24-slot ceiling, still well above the 10
/// they shared in total before any of this, and takes the drain to ~7 hours.
pub(crate) const ROLLUP_RESERVED_CPU_MAX: u32 = 8;

/// The reservation is a THIRD of the ceiling, capped at `ROLLUP_RESERVED_CPU_MAX`.
/// A flat 8 would leave a small box (ceiling 4) just one slot for every other
/// lane — the reservation has to scale with what there is to reserve from.
pub(crate) fn rollup_reserved_cpu(ceiling: u32) -> u32 {
    (ceiling / 3).min(ROLLUP_RESERVED_CPU_MAX)
}

/// CPU slots admitted at the runtime's current scheduling lag.
///
/// `cores/3` was a static stand-in for "leave CPU for the query path". It is
/// MEASURED now: scheduling lag is how late a 500ms timer actually woke, so it
/// reports runtime starvation directly rather than guessing at it. An idle box
/// gets the full ceiling; a starved one falls back to exactly the static
/// reservation and never below it, so this can only ever admit more work than
/// the constant did, never less.
#[cfg(test)]
pub fn lag_scaled_cpu_ceiling_for_test(base: u32, capacity: u32, lag_ms: u64) -> u32 {
    lag_scaled_cpu_ceiling_inner(base, capacity, lag_ms)
}

fn lag_scaled_cpu_ceiling(base: u32, capacity: u32) -> u32 {
    lag_scaled_cpu_ceiling_inner(base, capacity, crate::observability::runtime_lag_ms().0)
}

fn lag_scaled_cpu_ceiling_inner(base: u32, capacity: u32, lag: u64) -> u32 {
    /// At or under this lag the runtime is not starved and the full ceiling applies.
    const FULL_AT_LAG_MS: u64 = 25;
    /// At or over it, fall back to the static reservation.
    const BASE_AT_LAG_MS: u64 = 250;
    if capacity <= base {
        return base;
    }
    if lag <= FULL_AT_LAG_MS {
        return capacity;
    }
    if lag >= BASE_AT_LAG_MS {
        return base;
    }
    let span = u128::from(BASE_AT_LAG_MS - FULL_AT_LAG_MS);
    let headroom = u128::from(BASE_AT_LAG_MS - lag);
    base + (u128::from(capacity - base) * headroom / span) as u32
}

impl AdmissionController {
    /// `cpu` is the STATIC reservation (the old fixed ceiling) and `cpu_max` the
    /// most an unstarved runtime will admit; the live ceiling moves between them.
    pub fn new(cpu: u32, cgroup_memory_bytes: u64, object_reads: u32, object_writes: u32) -> Self {
        Self::with_cpu_ceiling(cpu, cpu, cgroup_memory_bytes, object_reads, object_writes)
    }

    pub fn with_cpu_ceiling(cpu_base: u32, cpu_max: u32, cgroup_memory_bytes: u64, object_reads: u32, object_writes: u32) -> Self {
        // At most 75% is trackable maintenance decode. The remainder is an
        // unconditional foreground/untracked-allocation reserve.
        let decoded_bytes = cgroup_memory_bytes.saturating_mul(3) / 4;
        Self::with_decoded_capacity(cpu_base, cpu_max, decoded_bytes, u64::MAX, object_reads, object_writes)
    }

    /// Construct admission against the memory pool these jobs really allocate
    /// from. Unlike [`Self::with_cpu_ceiling`], `decoded_bytes` is already a
    /// carved-out capacity and must not receive another cgroup reserve haircut.
    pub fn with_decoded_capacity(cpu_base: u32, cpu_max: u32, decoded_bytes: u64, state_bytes: u64, object_reads: u32, object_writes: u32) -> Self {
        let capacity = Resources { cpu: cpu_max.max(cpu_base), decoded_bytes, state_bytes, object_reads, object_writes };
        let stats = crate::observability::maintenance_stats();
        stats.maintenance_cpu_tokens_capacity.store(u64::from(capacity.cpu), Relaxed);
        stats.maintenance_cpu_tokens_limit.store(u64::from(cpu_base.min(capacity.cpu)), Relaxed);
        stats.maintenance_rollup_reserved_cpu_tokens.store(u64::from(rollup_reserved_cpu(cpu_base.min(capacity.cpu))), Relaxed);
        stats.maintenance_decoded_bytes_capacity.store(capacity.decoded_bytes, Relaxed);
        stats.maintenance_state_bytes_capacity.store(capacity.state_bytes, Relaxed);
        stats.maintenance_object_read_tokens_capacity.store(u64::from(capacity.object_reads), Relaxed);
        stats.maintenance_object_write_tokens_capacity.store(u64::from(capacity.object_writes), Relaxed);
        Self(Arc::new(Mutex::new(AdmissionState { capacity, used: Resources::default(), cpu_base, frontier_state: 0, waiter: None })))
    }

    /// Admission with NO elastic allowance — the static share only.
    ///
    /// For callers with no live memory reading of their own. A zero-limit
    /// snapshot makes `elastic_decoded_capacity` return `base`, which is the
    /// conservative direction and the pre-elastic behaviour exactly.
    pub fn try_acquire(&self, request: Resources) -> Option<AdmissionPermit> {
        self.try_acquire_for(request, AdmissionLane::Other, crate::config::MemorySnapshot::unknown())
    }

    pub fn try_acquire_for(&self, request: Resources, lane: AdmissionLane, memory: crate::config::MemorySnapshot) -> Option<AdmissionPermit> {
        self.acquire(request, lane, memory, None, crate::support::now_micros()).ok()
    }

    /// [`Self::try_acquire_for`] naming what refused; a `requester` may hold the state waiter.
    pub fn acquire(
        &self, request: Resources, lane: AdmissionLane, memory: crate::config::MemorySnapshot, requester: Option<StateRequester>, now_micros: i64,
    ) -> Result<AdmissionPermit, Refused> {
        let stats = crate::observability::maintenance_stats();
        let mut refused = Refused::default();
        if request.decoded_bytes > MAX_DECODED_BYTES {
            refused.add(Refused::DECODED, Some(&stats.maintenance_admission_refused_decoded_bytes));
            return Err(refused);
        }
        let mut state = lock(&self.0);
        let lane_ceiling = state.cpu_limit(lane);
        let used = state.used;
        // A unit priced above the lane's whole ceiling runs ALONE, never NEVER:
        // size-priced CPU (one token per 64 MiB of decode) can exceed a small
        // box's ceiling, and unclamped it would starve that unit forever — the
        // tiny-box CI shard did exactly that, retrying admission_busy until the
        // test gave up. Clamped HERE, after lag-scaling and the lane reserve,
        // because those are what actually bind.
        // Rollup state likewise: a unit priced above everything outside the frontier
        // reserve waits for the rest of the pool to drain, then runs beside the frontier.
        let request = Resources { cpu: request.cpu.min(lane_ceiling), state_bytes: request.state_bytes.min(state.state_limit()), ..request };
        if used.cpu.saturating_add(request.cpu) > lane_ceiling {
            refused.add(Refused::CPU, Some(&stats.maintenance_admission_refused_cpu));
        }
        // The decoded-bytes ceiling is the one dimension that SHARES the box's
        // spare memory. Its static share was 23 GiB on a 120 GiB machine and it
        // refused 142,313 admissions against 11,885 for CPU while the box sat at
        // half capacity — the same over-reservation the hygiene permits had, in
        // the dimension that actually binds maintenance.
        let decoded_ceiling = crate::config::elastic_decoded_capacity(state.capacity.decoded_bytes, memory);
        let decoded_available = decoded_ceiling.saturating_sub(state.used.decoded_bytes);
        if request.decoded_bytes > occupancy_scaled_ceiling(decoded_available, decoded_ceiling) || request.decoded_bytes > decoded_available {
            refused.add(Refused::DECODED, Some(&stats.maintenance_admission_refused_decoded_bytes));
        }
        let available = state.available();
        let frontier = requester.is_some_and(|r| r.frontier);
        let (id, wants_state) = (requester.map(|r| r.id), request.state_bytes > 0);
        state.waiter = state.waiter.filter(|w| now_micros.saturating_sub(w.last_seen_micros) <= STATE_WAITER_STALE_MICROS);
        let other_waiter = state.waiter.as_mut().filter(|_| wants_state).and_then(|w| {
            if Some(w.id) == id {
                w.last_seen_micros = now_micros;
                None
            } else {
                Some(w.state_bytes)
            }
        });
        // While another unit waits, frontier units may use only what its claim leaves
        // and everything else is refused, so the pool drains down to that claim.
        match other_waiter {
            Some(claim) if !frontier || state.frontier_state.saturating_add(request.state_bytes).saturating_add(claim) > state.capacity.state_bytes => {
                refused.add(Refused::STATE_WAITER, Some(&stats.maintenance_admission_refused_state_waiter));
            }
            _ => {}
        }
        if request.state_bytes > state.state_room(frontier) {
            refused.add(Refused::STATE, Some(&stats.maintenance_admission_refused_state_bytes));
            if let Some(id) = id.filter(|_| !frontier && used.state_bytes > 0 && state.waiter.is_none()) {
                state.waiter = Some(StateWaiter { id, state_bytes: request.state_bytes, last_seen_micros: now_micros });
            }
        }
        if request.object_reads > available.object_reads {
            refused.add(Refused::READS, Some(&stats.maintenance_admission_refused_object_reads));
        }
        if request.object_writes > available.object_writes {
            refused.add(Refused::WRITES, Some(&stats.maintenance_admission_refused_object_writes));
        }
        if lane == AdmissionLane::Rollup && !crate::config::rollup_memory_admits(memory) {
            crate::observability::record_rollup_memory_refusal();
            refused.add(Refused::MEMORY, None);
        }
        if refused != Refused::default() {
            return Err(refused);
        }
        if state.waiter.is_some_and(|w| Some(w.id) == id) {
            state.waiter = None;
        }
        // Every field was checked above; failure is now an internal invariant,
        // not an unclassified admission refusal.
        Ok(self.grant(&mut state, request, if frontier { request.state_bytes } else { 0 }))
    }

    fn grant(&self, state: &mut AdmissionState, resources: Resources, frontier_state: u64) -> AdmissionPermit {
        state.used = resources_zip!(saturating_add, state.used, resources);
        state.frontier_state += frontier_state;
        Self::publish_utilization(state);
        AdmissionPermit { controller: self.clone(), resources, frontier_state }
    }

    /// Charge the one CPU before opening files. Otherwise every awakened worker
    /// can plan and journal a different rollup against the same last token.
    pub(crate) fn plan_rollup(&self) -> Option<(AdmissionPermit, ClaimBudget)> {
        let mut state = lock(&self.0);
        if state.used.cpu >= state.cpu_limit(AdmissionLane::Rollup) {
            return None;
        }
        // A request larger than the pool is clamped at admission.
        let room = |frontier| {
            let bytes = state.state_room(frontier);
            if bytes >= state.state_limit() { u64::MAX } else { bytes }
        };
        let budget = ClaimBudget { cpu: 1, frontier: room(true), sealed: room(false) };
        Some((self.grant(&mut state, Resources { cpu: 1, ..Resources::default() }, 0), budget))
    }

    /// A hint for dispatch. Admission rechecks every resource and clamps an oversized job to the whole lane when idle.
    pub(crate) fn claim_budget(&self, lane: AdmissionLane) -> u32 {
        let state = lock(&self.0);
        if state.used.cpu == 0 { u32::MAX } else { state.cpu_limit(lane).saturating_sub(state.used.cpu) }
    }

    pub fn state_capacity(&self) -> u64 {
        lock(&self.0).capacity.state_bytes
    }

    pub fn utilization(&self) -> Resources {
        lock(&self.0).used
    }

    fn publish_utilization(state: &AdmissionState) {
        let used = state.used;
        let stats = crate::observability::maintenance_stats();
        stats.maintenance_cpu_tokens_used.store(u64::from(used.cpu), Relaxed);
        stats.maintenance_decoded_bytes_used.store(used.decoded_bytes, Relaxed);
        stats.maintenance_state_bytes_used.store(used.state_bytes, Relaxed);
        stats.maintenance_object_read_tokens_used.store(u64::from(used.object_reads), Relaxed);
        stats.maintenance_object_write_tokens_used.store(u64::from(used.object_writes), Relaxed);
    }
}

#[must_use]
pub struct AdmissionPermit {
    controller: AdmissionController,
    resources: Resources,
    frontier_state: u64,
}

impl Drop for AdmissionPermit {
    fn drop(&mut self) {
        let mut state = lock(&self.controller.0);
        state.used = resources_zip!(saturating_sub, state.used, self.resources);
        state.frontier_state -= self.frontier_state;
        AdmissionController::publish_utilization(&state);
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn publication_evidence_preserves_legacy_json_compatibility() -> anyhow::Result<()> {
        let legacy = serde_json::json!({"source_fingerprint": 7, "generation": "g", "rows": 0, "source_rows": 1, "source_rows_below": null});
        let old: super::Publication = serde_json::from_value(legacy.clone())?;
        assert!(old.evidence.is_none(), "legacy absence must not manufacture a proof");
        assert_eq!(serde_json::to_value(&old)?, legacy);
        let new = super::Publication { evidence: Some(super::PublicationEvidence { content_fp: 9, measures: vec!["request_count".into()] }), ..old };
        assert_eq!(serde_json::from_slice::<super::Publication>(&serde_json::to_vec(&new)?)?, new);
        Ok(())
    }

    use tap::Tap;

    use super::*;

    /// The DataFusion `SchemaError` arrives type-erased, so its text is the contract.
    #[test]
    fn schema_failures_are_recognised_from_prod_text() {
        assert!(is_schema_failure("Schema error: No field named duration_digest. Valid fields are __maintenance_slice_input_0.project_id, ..."));
        assert!(is_schema_failure("Error during planning: SchemaError(FieldNotFound { field: Column { name: \"duration_digest\" } })"));
        for benign in ["dedup: Object at location ... not found", "compaction: transaction failed: version 2667 already exists", "resource_admission"] {
            assert!(!is_schema_failure(benign), "must not park a unit that would succeed on a retry: {benign}");
        }
    }

    /// The claim scan walks an INDEX, so the index must never miss a claimable
    /// unit — a miss strands that unit forever, silently. The set is permissive on
    /// purpose (stale entries are filtered on the way past), so this asserts the
    /// direction that actually matters: everything claimable is present.
    #[test]
    fn every_claimable_task_is_in_the_claim_index() {
        let (_dir, mut journal) = new_journal();
        let now = 1_000_000_000;

        // One unit per state the journal can put a task in.
        let pending = upserted(&mut journal, task("p", 0, DAY_MICROS, Operation::BaseRollup));
        let retried = upserted(&mut journal, task("q", 0, DAY_MICROS, Operation::BaseRollup));
        assert!(journal.retry(&retried, "because".to_owned(), now));
        let running = running_unit(&mut journal, task("r", 0, DAY_MICROS, Operation::BaseRollup), 1);
        let done = upserted(&mut journal, task("s", 0, DAY_MICROS, Operation::BaseRollup));
        assert!(journal.complete(&done));

        let derived: std::collections::BTreeSet<_> = journal.tasks().filter(|t| t.state.is_waiting()).map(|t| t.key.clone()).collect();
        assert!(derived.contains(&pending) && derived.contains(&retried), "fixture must produce both claimable states");

        for key in &derived {
            assert!(journal.is_indexed_claimable(key), "claimable unit missing from the index: {key:?}");
        }
        assert!(journal.is_indexed_claimable(&running), "running work remains indexed for dependency checks");
        assert!(journal.claim_exact(&running, now, true).is_none(), "index membership cannot permit a second claim");
        // `done` WAS claimable before it completed, so a stale entry is expected and
        // correct: the set is permissive and sheds on rebuild, because holding too
        // much costs a lookup while holding too little strands a unit.
        assert!(journal.is_indexed_claimable(&done), "the permissive set keeps a completed unit until the next rebuild");
        journal.rebuild_claimable();
        assert!(!journal.is_indexed_claimable(&done), "and the rebuild sheds it");
        assert!(journal.is_indexed_claimable(&running), "a rebuild cannot hide a running dependency");
        for key in &derived {
            assert!(journal.is_indexed_claimable(key), "a rebuild must not drop a claimable unit: {key:?}");
        }
    }

    /// Re-deriving must not change what can be claimed — it only sheds the stale
    /// entries the permissive path accumulates.
    #[test]
    fn rebuilding_the_claim_index_preserves_every_claimable_unit() {
        let (_dir, mut journal) = new_journal();
        let a = upserted(&mut journal, task("p", 0, DAY_MICROS, Operation::BaseRollup));
        let b = upserted(&mut journal, task("q", 0, DAY_MICROS, Operation::Dedup));
        let done = upserted(&mut journal, task("s", 0, DAY_MICROS, Operation::BaseRollup));
        assert!(journal.complete(&done));

        journal.rebuild_claimable();

        assert!(journal.is_indexed_claimable(&a) && journal.is_indexed_claimable(&b), "claimable units must survive a rebuild");
        assert!(!journal.is_indexed_claimable(&done), "a rebuild must shed completed units");
    }

    /// The database restarts a couple of times a day. A unit the process shut
    /// down on BEFORE it ran must come back untouched: `mark_running` already
    /// charged it an attempt, and charging a second one via `abandon_running`
    /// would SPLIT it at two (`SplitTrigger::RepeatedFailure`) and quarantine it
    /// at `QUARANTINE_ATTEMPTS` — punishing a unit that was merely unlucky with
    /// deploys as though it had failed repeatedly.
    #[test]
    fn a_unit_released_before_it_ran_is_not_charged_an_attempt() {
        let (_dir, mut journal) = new_journal();
        let key = running_unit(&mut journal, task("p", 0, DAY_MICROS, Operation::BaseRollup), 1);

        assert!(journal.release_unstarted(&key), "a Running unit must be releasable");

        let unit = journal.tasks().find(|candidate| candidate.key == key).expect("still queued");
        assert_eq!(unit.state, TaskState::Pending, "it must go back to the queue, not to Retry");
        assert_eq!(unit.attempts, 0, "the claim's attempt must be given back, got {}", unit.attempts);
        assert!(unit.retry_reason.is_none(), "a release is not a failure and must not carry a retry reason");
    }

    /// The release is scoped to TEARDOWN. A unit that errored through `?` reaches
    /// `Drop` with no recorded failure and may also have written nothing, so
    /// without the shutdown check it would be refunded its attempt and re-run
    /// immediately — no backoff, a hot loop on a unit that is failing.
    #[test]
    fn a_unit_that_failed_without_shutdown_still_backs_off() {
        let (_dir, mut journal) = new_journal();
        let key = running_unit(&mut journal, task("p", 0, DAY_MICROS, Operation::BaseRollup), 1);
        let now = 1_000_000_000;

        // What `Drop` does when the process is NOT tearing down.
        journal.abandon_running(&key, now, None);

        let unit = journal.tasks().find(|candidate| candidate.key == key).expect("present");
        assert_eq!(unit.state, TaskState::Retry, "a failure must go to Retry, not back to the queue");
        assert!(unit.deadline_micros > now, "and must carry a backoff, got {}", unit.deadline_micros);
    }

    /// Pool contention is a capacity signal, not evidence that the unit itself is
    /// broken. It must not consume the tiny quarantine lane as `worker_error`.
    #[test]
    fn a_pool_allocation_failure_stays_out_of_worker_quarantine() {
        let (_dir, mut journal) = new_journal();
        let key = running_unit(&mut journal, task("p", 0, 1, Operation::BaseRollup), 2);
        let now = 1_000_000_000;

        journal.abandon_running(&key, now, Some("Failed to allocate additional 16.1 MB for ExternalSorter[2]"));

        let unit = journal.tasks().find(|candidate| candidate.key == key).expect("present");
        assert_eq!(unit.state, TaskState::Retry);
        assert_eq!(unit.retry_reason.as_deref(), Some("resource_exhausted"));
        assert!(!TaskJournal::is_quarantined(unit), "shared-pool pressure must not poison a healthy task");
    }

    /// Releasing is only correct for a unit that is actually claimed; anything
    /// else means a concurrent state change won the race and must be left alone.
    #[test]
    fn releasing_a_unit_that_is_not_running_changes_nothing() {
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, DAY_MICROS, Operation::BaseRollup));

        assert!(!journal.release_unstarted(&key), "a Pending unit is not ours to release");
        assert_eq!(journal.tasks().find(|c| c.key == key).expect("present").attempts, 0);
    }

    /// A missing column cannot be halved away: every CHILD of a bisection names
    /// it too and fails identically, so both entry points must park instead —
    /// and the park has to survive the 60s planner re-mint.
    #[test_case::test_case(true ; "the worker hands back a plan error")]
    #[test_case::test_case(false ; "a fast-fail retry reason carries one")]
    fn a_deterministic_plan_error_parks_instead_of_shredding_the_slice(via_abandon: bool) {
        const ERROR: &str = "Schema error: No field named duration_digest.";
        let (_dir, mut journal) = new_journal();
        // Day-wide: splittable, so nothing but the guard stops the bisection.
        let key = running_unit(&mut journal, task("p", 0, DAY_MICROS, Operation::BaseRollup), 2);

        let now = 1_000_000_000;
        if via_abandon {
            journal.abandon_running(&key, now, Some(ERROR));
        } else {
            journal.retry_or_split(&key, format!("resolve_input: {ERROR}"), now, 2);
        }

        assert_eq!(journal.tasks().count(), 1, "a deterministic failure must not be bisected into children that fail identically");
        let parked = journal.tasks().find(|candidate| candidate.key == key).expect("requeued").clone();
        assert_eq!(parked.state, TaskState::Retry);
        assert_eq!(parked.retry_reason.as_deref(), Some(TaskJournal::SCHEMA_FAILURE_REASON), "the operator must see a park, not a backoff");
        assert!(TaskJournal::is_quarantined(&parked), "a parked unit is rationed to the quarantine permit, not the whole pool");
        assert!(parked.deadline_micros >= now + 3_600_000_000, "a park waits for a deploy or a rebuild, not for the next tick");

        journal.enqueue(key.clone(), now + 60_000_000, 1_000, 0);
        let after = journal.tasks().find(|candidate| candidate.key == key).expect("still queued");
        assert_eq!(after.deadline_micros, parked.deadline_micros, "the planner tick must not hand an unplannable unit straight back");
        assert_eq!(after.retry_reason.as_deref(), Some(TaskJournal::SCHEMA_FAILURE_REASON));
    }

    /// Abandoning an UNSPLITTABLE unit waits the greater of its exponential
    /// backoff and the operation's own deadline — but only once it has failed
    /// more than once, so a one-off squeeze-out is not penalised. The floor
    /// raises the backoff, it never replaces it.
    #[test_case::test_case(Operation::Repair, 1 => 2 * 1_000_000i64 ; "a_first_abandonment_is_not_floored")]
    #[test_case::test_case(Operation::Repair, 5 => with |delay: i64| assert!(delay >= floor_micros(Operation::Repair), "a repair unit that burned {}s must wait at least that long again, waited {}s", floor_micros(Operation::Repair) / 1_000_000, delay / 1_000_000) ; "a_unit_that_burned_its_deadline_waits_at_least_that_long_again")]
    #[test_case::test_case(Operation::Dedup, 8 => (256 * 1_000_000i64).max(floor_micros(Operation::Dedup)) ; "the_deadline_floor_does_not_cap_exponential_backoff")]
    fn abandoning_an_unsplittable_unit_waits_the_greater_of_backoff_and_deadline(operation: Operation, attempts: u32) -> i64 {
        let (_dir, mut journal) = new_journal();
        // A single-slice unit: `byte_bounded_units` cannot divide it, so the
        // split path declines and the backoff is what bounds the waste.
        let key = running_unit(&mut journal, task("p", 0, 1, operation), attempts);

        let now = 1_000_000_000;
        journal.abandon_running(&key, now, None);
        requeued_deadline(&journal, &key) - now
    }

    /// A fast-fail retry (resource admission) repeats identically at the same
    /// size, never claiming a worker, so neither `abandon_running`'s split nor
    /// its floor fires. A repeated admission failure must bisect instead.
    #[test]
    fn a_repeated_admission_failure_splits_instead_of_hot_looping() {
        let (_dir, mut journal) = new_journal();
        // NOT Repair: its cost is a whole file, so it declines to split by
        // construction (see `a_repair_unit_is_never_bisected_...`). The
        // hot-loop invariant this test guards belongs to every other operation.
        let key = upserted(
            &mut journal,
            task("p", 0, DAY_MICROS, Operation::SealedConsolidation).tap_mut(|unit| {
                unit.attempts = 3;
                unit.estimated_decoded_bytes = 1_100_000_000_000;
            }),
        );

        journal.retry_or_split(&key, "resource_admission".into(), 1_000_000, 3);

        assert_eq!(journal.state(&key), Some(TaskState::Superseded), "an unadmittable unit must split, not requeue whole");
        let children: Vec<_> = journal.tasks().filter(|t| t.key != key && t.state == TaskState::Pending).collect();
        assert_eq!(children.len(), 2, "one bisection: two half-day children");
        assert!(children.iter().all(|t| t.attempts == 0));
    }

    /// A unit whose own estimate equals its parent's MEASUREMENT shed nothing,
    /// so bisecting again cannot help and must be declined — otherwise the
    /// lineage bisects all the way to `MIN_SLICE_MICROS`.
    #[test_case::test_case(true ; "timeout")]
    #[test_case::test_case(false ; "capacity failure")]
    fn a_lineage_that_did_not_shed_is_not_split_again(via_timeout: bool) {
        let (_dir, mut journal) = new_journal();
        const MEASURED: u64 = 8 * 1024 * 1024 * 1024;
        let key = upserted(
            &mut journal,
            task("whale", 0, DAY_MICROS, Operation::BaseRollup).tap_mut(|unit| {
                unit.attempts = 3;
                unit.parent_measured_bytes = Some(MEASURED);
                unit.estimated_decoded_bytes = MEASURED;
            }),
        );

        journal.record_preflight(&key, None, MEASURED);
        if via_timeout {
            journal.abandon_running(&key, 1_000_000, None);
        } else {
            journal.retry_or_split(&key, "resource_admission".into(), 1_000_000, 3);
        }

        assert_eq!(
            journal.state(&key),
            Some(TaskState::Retry),
            "a unit that shed NOTHING against its parent must be retried, not bisected again — \
             splitting it only mints children that each pay the same scan"
        );
        assert_eq!(journal.tasks().filter(|t| t.key != key).count(), 0, "and it must mint no children");
    }

    /// When the split is REFUSED (already at minimum width), a repeated
    /// capacity failure must not keep the caller's transient-tuned delay: a 1s
    /// admission retry on an unfittable unit is a hot loop that increments
    /// attempts every second forever. The delay escalates with the evidence.
    #[test]
    fn a_split_refused_capacity_retry_escalates_its_delay() {
        let (_dir, mut journal) = new_journal();
        // Single MIN_SLICE unit: byte_bounded_units would hash-shard, so the
        // split declines.
        let key = upserted(
            &mut journal,
            task("p", 0, MIN_SLICE_MICROS, Operation::Repair).tap_mut(|unit| {
                unit.attempts = 6;
                unit.estimated_decoded_bytes = 1_100_000_000_000;
            }),
        );

        let now = crate::support::now_micros();
        journal.retry_or_split(&key, "resource_admission".into(), now + 1_000_000, 6);

        let not_before = requeued_deadline(&journal, &key);
        assert!(
            not_before >= now + (1 << 6) * 1_000_000,
            "sixth identical capacity failure must wait 2^6s, not the 1s admission delay (waited {}s)",
            (not_before - now) / 1_000_000
        );
    }

    #[test_case::test_case(DAY_MICROS, Operation::BaseRollup => Some(TaskState::Superseded) ; "worker OOM splits a large unit")]
    #[test_case::test_case(MIN_SLICE_MICROS, Operation::BaseRollup => Some(TaskState::Retry) ; "worker OOM backs off an indivisible unit")]
    #[test_case::test_case(DERIVED_SLICE_MICROS, Operation::DerivedRollup => Some(TaskState::Retry) ; "worker OOM backs off a derived hour instead of splitting it")]
    fn repeated_worker_capacity_failure_keeps_its_classification(width: i64, operation: Operation) -> Option<TaskState> {
        use std::sync::atomic::Ordering::Relaxed;

        let (dir, mut journal) = new_journal();
        let key = running_unit(&mut journal, task("p", 0, width, operation), 6);
        let now = crate::support::now_micros();
        let no_width = crate::observability::maintenance_stats().split_declined_no_width.load(Relaxed);
        journal.abandon_running(&key, now, Some("Resources exhausted: Failed to reserve memory for sort during spill"));
        journal.checkpoint().expect("persist worker capacity decision");
        drop(journal);
        let journal = TaskJournal::load(dir.path()).expect("reload worker capacity decision");
        if width != DAY_MICROS {
            assert_eq!(crate::observability::maintenance_stats().split_declined_no_width.load(Relaxed), no_width + 1, "the limit must be reported");
            assert!(requeued_deadline(&journal, &key) >= now + 64_000_000, "six worker OOMs must escalate beyond the transient 30-second delay");
            assert_eq!(journal.tasks().count(), 1, "an indivisible failure must retain one pending unit, not multiply work");
        } else {
            assert_eq!(
                journal
                    .tasks()
                    .filter(|unit| unit.state == TaskState::Pending)
                    .map(|unit| (unit.key.slice.start_micros, unit.key.slice.end_micros))
                    .sorted()
                    .collect::<Vec<_>>(),
                [(0, width / 2), (width / 2, width)],
                "recovered children must cover the parent exactly once"
            );
        }
        journal.state(&key)
    }

    /// Bisected to exhaustion, a rollup unit bottoms out at its tier's grain: a narrower
    /// child would publish a partial bucket the keep-one tier read undercounts.
    #[test_case::test_case("table", Operation::BaseRollup => MIN_SLICE_MICROS ; "base units bisect to the minute")]
    #[test_case::test_case("table", Operation::DerivedRollup => DERIVED_SLICE_MICROS ; "derived units stop at the hour")]
    #[test_case::test_case(ROUTES_30M, Operation::BaseRollup => 3 * NORMAL_SLICE_MICROS ; "a 30 minute base tier stops at its grain")]
    fn bisection_leaves_never_go_below_the_operation_floor(table: &str, operation: Operation) -> i64 {
        let mut pending = vec![in_logs(task_in(table, "p", 0, DAY_MICROS, operation))];
        let mut leaves = Vec::new();
        while let Some(unit) = pending.pop() {
            match bisect_time_unit(&unit, 2 * MAX_DECODED_BYTES) {
                Some(children) => pending.extend(children),
                None => leaves.push(unit.key.slice),
            }
        }
        assert_eq!(leaves.iter().map(|slice| slice.width()).sum::<i64>(), DAY_MICROS, "leaves must tile the parent");
        leaves.iter().map(|slice| slice.width()).min().unwrap()
    }

    /// The planner re-derives file debt every 60s and enqueues the same day-wide
    /// key while a partition stays out of policy. That re-mint must not resurrect
    /// a parent `split_time_task` superseded, or its live children never start.
    #[test]
    fn a_replanned_day_does_not_resurrect_a_superseded_parent() {
        let (_dir, mut journal) = new_journal();
        let key = running_unit(&mut journal, task("p", 0, DAY_MICROS, Operation::SealedConsolidation), 2);

        journal.abandon_running(&key, 0, None);
        assert_eq!(journal.state(&key), Some(TaskState::Superseded), "two failures split a day-wide unit");
        let children: Vec<_> = journal.tasks().filter(|child| child.key != key).map(|child| child.key.clone()).collect();
        assert_eq!(children.len(), 2, "bisection leaves two live children");

        // The 60s planner tick re-mints the day key while children are live.
        journal.enqueue(key.clone(), 60_000_000, 1_000, 0);
        assert_eq!(journal.state(&key), Some(TaskState::Superseded), "the children carry the work; the parent must stay down");
        assert!(!journal.mark_running(&key), "a superseded parent is not claimable");

        // Once every child is done, new debt on the day is new work: recreate fresh.
        for child in &children {
            journal.complete(child);
        }
        journal.enqueue(key.clone(), 120_000_000, 1_000, 0);
        let revived = journal.tasks().find(|candidate| candidate.key == key).expect("revived");
        assert_eq!(revived.state, TaskState::Pending, "a childless superseded key revives for fresh debt");
        assert_eq!(revived.attempts, 0, "revival is a new unit, not attempt 205 of the old one");
    }

    /// The same 60s re-mint must not erase what `abandon_running` recorded: its
    /// deadline floor is the only bound on a doomed unit's duty cycle, and its
    /// `worker_error` reason is what routes the unit through the small quarantine
    /// permit.
    #[test]
    fn a_replanned_debt_does_not_erase_worker_failure_backoff() {
        let (_dir, mut journal) = new_journal();
        // Single-slice: unsplittable, so abandonment falls to the backoff floor.
        let key = running_unit(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::Repair), 5);

        let now = 1_000_000_000;
        journal.abandon_running(&key, now, None);
        let floored = requeued_deadline(&journal, &key);

        journal.enqueue(key.clone(), now + 60_000_000, 1_000, 0);
        let after = journal.tasks().find(|candidate| candidate.key == key).expect("still queued");
        assert_eq!(after.deadline_micros, floored, "a re-noticed debt must not cancel the abandonment backoff");
        assert_eq!(after.retry_reason.as_deref(), Some(TaskJournal::WORKER_FAILURE_REASON), "the quarantine tag survives the planner tick");
    }

    /// A split must not cut a live slice: no child would contain it, so no publish could
    /// retire it (prod 2026-09-27: 28f62f01 09-18 held the five-file chain below and
    /// re-minted every census tick). Aligned halves still split.
    #[test_case::test_case(&[(0.0, 7.5), (6.0, 12.0), (11.25, 15.0), (15.0, 18.0), (16.5, 24.0)] => false ; "a five file overlapping chain")]
    #[test_case::test_case(&[(9.0, 18.0)] => false ; "a straddler across the midpoint")]
    #[test_case::test_case(&[(0.0, 24.0)] => false ; "an equal width file")]
    #[test_case::test_case(&[(0.0, 12.0), (12.0, 24.0)] => true ; "aligned halves")]
    #[test_case::test_case(&[] => true ; "an empty tier")]
    fn a_split_never_cuts_a_live_slice(hours: &[(f64, f64)]) -> bool {
        let now = 60 * DAY_MICROS;
        let start = now - 10 * DAY_MICROS;
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("chain", start, start + DAY_MICROS, Operation::BaseRollup));
        let hour = |h: f64| start + (h * 3_600_000_000.0) as i64;
        let live: Vec<(i64, i64)> = hours.iter().map(|&(from, to)| (hour(from), hour(to))).collect();
        journal.split_time_task(&key, 2 * MAX_DECODED_BYTES, None, &live)
    }

    /// A rollup unit priced above half the state pool bisects, so two co-run; it
    /// still stops at the live-slice rule and the width floor. `shed`: the parent
    /// already split on this input, which the input shed test would refuse.
    #[test_case::test_case(720, Operation::BaseRollup, Some(101), &[], false => true ; "above half the pool splits")]
    #[test_case::test_case(720, Operation::BaseRollup, Some(100), &[], false => false ; "at half the pool runs whole")]
    #[test_case::test_case(720, Operation::BaseRollup, None, &[], false => false ; "an input priced unit never splits on state")]
    #[test_case::test_case(720, Operation::BaseRollup, Some(101), &[(0, 720)], false => false ; "a live slice across the midpoint declines")]
    #[test_case::test_case(720, Operation::BaseRollup, Some(101), &[(0, 360), (360, 720)], false => true ; "aligned live halves allow it")]
    #[test_case::test_case(1, Operation::BaseRollup, Some(101), &[], false => false ; "a base unit at the minute floor")]
    #[test_case::test_case(60, Operation::DerivedRollup, Some(101), &[], false => false ; "a derived unit at the hour floor")]
    #[test_case::test_case(120, Operation::DerivedRollup, Some(101), &[], false => true ; "a derived unit above the hour floor")]
    #[test_case::test_case(720, Operation::BaseRollup, Some(101), &[], true => true ; "state ignores the input shed test")]
    fn a_rollup_unit_splits_on_its_priced_state(minutes: i64, operation: Operation, state: Option<u64>, live: &[(i64, i64)], shed: bool) -> bool {
        let start = 50 * DAY_MICROS;
        let minute = |m: i64| start + m * MIN_SLICE_MICROS;
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("state", start, minute(minutes), operation).tap_mut(|unit| unit.parent_measured_bytes = shed.then_some(1_000)));
        let live: Vec<(i64, i64)> = live.iter().map(|&(from, to)| (minute(from), minute(to))).collect();
        let split = journal.split_state_task(&key, state, 200, 1_000, None, &live);
        let children = journal.tasks().filter(|child| child.state == TaskState::Pending && child.key.slice.width() * 2 == key.slice.width()).count();
        assert_eq!(children, if split { 2 } else { 0 }, "a split mints two time halves");
        split
    }

    /// The census and the prune share one horizon edge: midnight `days` days ago, whatever
    /// the time of day, so neither can drop what the other still wants.
    #[test_case::test_case(7, 0.5 => 7 * DAY_MICROS ; "noon seven days out is exactly seven days")]
    #[test_case::test_case(7, 23.9 => 7 * DAY_MICROS ; "late evening is the same edge")]
    #[test_case::test_case(31, 12.0 => 31 * DAY_MICROS ; "the prod horizon")]
    #[test_case::test_case(0, 12.0 => STARVATION_HORIZON_MICROS ; "backfill off keeps the starvation horizon")]
    fn the_backfill_horizon_is_midnight_aligned(days: u16, hour: f64) -> i64 {
        let today = 90 * DAY_MICROS;
        today - backfill_horizon_start_micros(today + (hour * 3_600_000_000.0) as i64, days)
    }

    /// Splitting a backfill unit must narrow the WORK, not the priority.
    ///
    /// Sealed ordering ranks wide units first because width PROXIES backfill
    /// provenance: a day-sized unit comes from the backfill planner and is the
    /// only kind that advances the horizon, while a ten-minute one is what the
    /// live path mints by the hundred. `split_time_task` breaks that proxy, so a
    /// child must keep its parent's width term or rank below every day-wide unit
    /// in history. Asserted on the width term alone, at one seal time, so the
    /// starvation slope does not confound it.
    #[test]
    fn a_split_backfill_child_keeps_its_parents_scheduling_width() {
        let now = 60 * DAY_MICROS;
        let (start, end) = (now - 10 * DAY_MICROS, now - 9 * DAY_MICROS);
        let (_dir, mut journal) = new_journal();

        let key = upserted(&mut journal, task("split", start, end, Operation::BaseRollup));
        assert!(journal.split_time_task(&key, 2 * MAX_DECODED_BYTES, None, &[]), "the day unit splits");

        // The same day, same seal time, never split — what the children must not
        // be demoted below.
        let peer = task("peer", start, end, Operation::BaseRollup);
        let peer_width = scheduling_class(&peer, now).2;

        let child = journal.tasks().find(|task| task.key != key && task.key.project_id == "split").expect("a split child");
        assert!(child.key.slice.width() < end - start, "the child really is narrower: {}", child.key.slice.width());
        assert_eq!(scheduling_class(child, now).2, peer_width, "a split child must rank at its PARENT's width, not its own {}", child.key.slice.width());
    }

    /// The query-window reservation must not preempt the sealed one (any phase
    /// that is a multiple of 2 or 4 steals sealed turns) and must not change what
    /// the first claims hand out.
    #[test]
    fn the_window_reservation_composes_with_the_sealed_one() {
        // Sealed fires on multiples of 2, or of 4 while the frontier is behind.
        for tick in 1u64..=64 {
            let window_turn = tick % 4 == 3;
            if window_turn {
                assert!(!tick.is_multiple_of(2), "tick {tick} would steal a sealed turn");
                assert!(!tick.is_multiple_of(4), "tick {tick} would steal a frontier-behind sealed turn");
            }
        }
        // `claim_tick` is incremented BEFORE use, so the first claim sees 1.
        assert!(![1u64, 2].into_iter().any(|first| first % 4 == 3), "the reservation must not take the first claims");
        // And it is bounded: one claim in four, so three in four still drain the
        // backlog in the existing order.
        assert_eq!((1u64..=64).filter(|tick| tick % 4 == 3).count(), 16, "one claim in four, no more");
    }

    /// Months-old history OUTRANKS the dates dashboards read: `starved` is
    /// `u8::MAX` when NOT starved, so unstarved recent days lose to everything in
    /// the starved lane. Raising `STARVATION_MICROS` makes it worse, not better;
    /// this pins the shape a future fix has to move.
    #[test]
    fn months_old_history_outranks_the_dates_dashboards_read() {
        let now = 400 * DAY_MICROS;
        let rank = |days_ago: i64| {
            let end = now - days_ago * DAY_MICROS;
            scheduling_class(&task("p", end - DAY_MICROS, end, Operation::Dedup), now)
        };
        let (day2, day4, day10, day90) = (rank(2), rank(4), rank(10), rank(90));

        // Only the first three days of a 14-day window escape the starved lane.
        assert_eq!(day2.1, u8::MAX, "day 2 is inside the 3d floor, so it is NOT starved");
        assert!(day4.1 < u8::MAX, "day 4 already IS starved");
        assert!(day10.1 < u8::MAX, "and so is day 10");

        // `starved` is compared before every other term, and smaller wins — so
        // the further past the horizon, the better the rank.
        assert!(day90 < day4, "months-old history outranks a date the dashboard reads");
        assert!(day90 < day10, "and outranks the middle of the window");
        // And the unstarved days lose to ALL of it: u8::MAX is the worst value,
        // which is why raising the threshold cannot be the fix.
        assert!(day4 < day2, "an in-window starved date still outranks an unstarved newer one");
    }

    /// The contiguity term: a pending Dedup slice that EXTENDS a completed run
    /// outranks one that would seed a new island — certification grants a
    /// (project, date) only when the merged intervals cover the WHOLE day.
    #[test]
    fn a_dedup_slice_extending_a_completed_run_outranks_an_island_seed() {
        const TEN_MIN: i64 = 10 * 60 * 1_000_000;
        let (_dir, mut journal) = new_journal();
        let now = 400 * DAY_MICROS;
        // Sealed and inside the [3d, 31d] starved band, where the whole band
        // TIES on `starved`.
        let day = now - 10 * DAY_MICROS;
        journal.upsert(task("p", day + 2 * TEN_MIN, day + 3 * TEN_MIN, Operation::Dedup).tap_mut(|done| done.state = TaskState::Complete));

        // The island seed carries the OLDER end; the extender shares a boundary
        // with the completed run.
        let seed = task("p", day, day + TEN_MIN, Operation::Dedup);
        let extend = task("p", day + 3 * TEN_MIN, day + 4 * TEN_MIN, Operation::Dedup);
        assert!(journal.rank(&extend, now) < journal.rank(&seed, now), "the run-extending slice must outrank the island seed");

        // With no adjacent candidate in play the established order is
        // untouched: oldest-first still decides among non-adjacent slices.
        let later_island = task("p", day + 5 * TEN_MIN, day + 6 * TEN_MIN, Operation::Dedup);
        assert!(journal.rank(&seed, now) < journal.rank(&later_island, now), "non-adjacent slices keep the oldest-first order");

        // Another project's completed run must not vouch for this one: same
        // slice as `extend`, different project, and the adjacency slot reads 1.
        let other_project = task("q", day + 3 * TEN_MIN, day + 4 * TEN_MIN, Operation::Dedup);
        assert_eq!(journal.rank(&other_project, now).not_adjacent, 1, "adjacency is per (project, source)");
        assert_eq!(journal.rank(&extend, now).not_adjacent, 0, "the extender is adjacent in its own project");
    }

    fn task(project: &str, start: i64, end: i64, operation: Operation) -> MaintenanceTask {
        task_in("table", project, start, end, operation)
    }

    const ROUTES_30M: &str = "otel_logs_and_spans_rollup_routes_30m";
    const DASHBOARD_1M: &str = "otel_logs_and_spans_rollup_dashboard_1m_v4";

    /// A unit of a real source, so its tier's declared grain applies.
    fn in_logs(mut unit: MaintenanceTask) -> MaintenanceTask {
        unit.key.source = "otel_logs_and_spans".into();
        unit
    }

    /// Every way a unit of a 30-minute base tier is minted lands on whole grains: a write's
    /// invalidation, an arbitrary enqueued hole, and a legacy 10-minute fragment at boot.
    #[test]
    fn a_coarse_base_tier_is_only_ever_minted_in_whole_grains() {
        const HOUR: i64 = DERIVED_SLICE_MICROS;
        const GRAIN: i64 = 3 * NORMAL_SLICE_MICROS;
        let (_dir, mut journal) = new_journal();
        journal
            .invalidate(Invalidation {
                source: "otel_logs_and_spans",
                ..invalidation(ROUTES_30M, HOUR + NORMAL_SLICE_MICROS, HOUR + 2 * NORMAL_SLICE_MICROS, 0, false)
            })
            .expect("invalidate");
        journal.enqueue(in_logs(task_in(ROUTES_30M, "p", 3 * HOUR + 7, 4 * HOUR + 1, Operation::BaseRollup)).key, 0, 1, 0);
        journal.upsert(in_logs(task_in(ROUTES_30M, "p", 6 * HOUR + NORMAL_SLICE_MICROS, 6 * HOUR + 2 * NORMAL_SLICE_MICROS, Operation::BaseRollup)));
        assert_eq!(journal.migrate_sub_grain_slices(), 1, "only the legacy fragment migrates");
        let live = journal
            .tasks()
            .filter(|task| task.key.operation == Operation::BaseRollup && task.state == TaskState::Pending)
            .map(|task| (task.key.slice.start_micros, task.key.slice.end_micros))
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(live, std::collections::BTreeSet::from([(HOUR, HOUR + GRAIN), (3 * HOUR, 4 * HOUR + GRAIN), (6 * HOUR, 6 * HOUR + GRAIN)]));
    }

    /// With `base_hour_units` a write mints a minute base tier's unit as its whole hour, so the
    /// tier's slices fence today's hot packing at hour edges rather than at the touched range.
    #[test_case::test_case(false => vec![(DERIVED_SLICE_MICROS + NORMAL_SLICE_MICROS + 7, DERIVED_SLICE_MICROS + NORMAL_SLICE_MICROS + 9)] ; "off: the touched range")]
    #[test_case::test_case(true => vec![(DERIVED_SLICE_MICROS, 2 * DERIVED_SLICE_MICROS)] ; "on: the whole hour")]
    fn base_hour_units_mint_a_minute_tier_in_whole_hours(hour_units: bool) -> Vec<(i64, i64)> {
        const AT: i64 = DERIVED_SLICE_MICROS + NORMAL_SLICE_MICROS;
        // Observed on the same UTC day: hour units apply to today's writes only.
        let (_dir, mut journal) = new_journal();
        journal.base_hour_units = hour_units;
        journal.invalidate(Invalidation { source: "otel_logs_and_spans", ..invalidation(DASHBOARD_1M, AT + 7, AT + 9, 0, false) }).expect("invalidate");
        journal
            .tasks()
            .filter(|task| task.key.operation == Operation::BaseRollup)
            .map(|task| (task.key.slice.start_micros, task.key.slice.end_micros))
            .collect()
    }

    /// `task`, with the physical table named — a few assertions turn on the tier.
    fn task_in(table: &str, project: &str, start: i64, end: i64, operation: Operation) -> MaintenanceTask {
        let key = TaskKey {
            physical_table: table.into(),
            source: "source".into(),
            project_id: project.into(),
            slice: TimeSlice::new(start, end).expect("valid slice"),
            operation,
        };
        MaintenanceTask::pending(key, 0, 0, 0)
    }

    /// A fresh journal over a temp dir; the dir is returned because several tests
    /// reload the journal from it.
    fn new_journal() -> (tempfile::TempDir, TaskJournal) {
        let dir = tempfile::tempdir().expect("temp dir");
        let journal = TaskJournal::load(dir.path()).expect("journal");
        (dir, journal)
    }

    #[test_case::test_case(false; "wal replay")]
    #[test_case::test_case(true; "compacted snapshot")]
    fn rollup_pause_survives_restart_and_resume_bounds_history(compacted: bool) -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let source = "otel_logs_and_spans";
        let table = "otel_logs_and_spans_rollup_routes_30m";
        let hour = DERIVED_SLICE_MICROS;
        let unit = |start| {
            let mut unit = task_in(table, "p", start, start + hour, Operation::BaseRollup);
            unit.key.source = source.to_owned();
            unit
        };
        let old = upserted(&mut journal, unit(0));
        assert_eq!(journal.rollup_policy_status(table), RollupPolicyStatus::NoOverride);
        let flying = upserted(&mut journal, unit(hour));
        let recent = upserted(&mut journal, unit(2 * hour));
        assert!(journal.mark_running(&flying));
        assert!(journal.mark_running(&recent));
        journal.set_rollup_build_policy(source, table, RollupBuildPolicy::Paused)?;
        assert!(!journal.mark_running(&old));
        assert!(journal.claim_exact(&old, i64::MAX, true).is_none());
        assert!(journal.claim_next(Operation::BaseRollup, i64::MAX, true).is_none());
        let pending = journal.tasks().count();
        journal.enqueue_planned(&unit(3 * hour));
        journal.invalidate(Invalidation {
            source_table: source,
            rollup_table: table,
            source,
            project_id: "p",
            start_micros: 3 * hour,
            end_micros: 4 * hour,
            observed_at_micros: 0,
            derived: false,
            mint_dedup: false,
            mint_rollup: true,
        })?;
        assert_eq!(journal.tasks().count(), pending, "pause must not manufacture a backlog");
        assert!(journal.complete(&flying), "already-running work can finish safely");
        journal.checkpoint()?;
        if compacted {
            journal.compact()?;
        }
        let mut journal = TaskJournal::load(dir.path())?;
        assert_eq!(journal.snapshot.version, ROLLUP_POLICY_VERSION, "older readers must reject a compacted policy");
        assert_eq!(journal.requeue_running(0), 1);
        assert!(!journal.is_indexed_claimable(&recent));
        assert!(journal.claim_next(Operation::BaseRollup, i64::MAX, true).is_none());
        journal.set_rollup_build_policy(source, table, RollupBuildPolicy::ResumeFrom { start_micros: 2 * hour })?;
        assert!(journal.claim_exact(&old, i64::MAX, true).is_none(), "resume does not authorize earlier history");
        assert!(journal.claim_exact(&recent, i64::MAX, true).is_some(), "explicitly resumed work is eligible");
        journal.checkpoint()?;
        let journal = TaskJournal::load(dir.path())?;
        assert!(!journal.rollup_build_allowed(&old));
        assert!(journal.rollup_build_allowed(&recent));
        Ok(())
    }

    #[test_case::test_case(false, (0, 120) => Some((30, 120)); "base clips at its resume minute")]
    #[test_case::test_case(true, (0, 120) => Some((60, 120)); "child starts at the next complete hour")]
    #[test_case::test_case(true, (0, 60) => None; "partial child bucket is not admitted")]
    #[test_case::test_case(false, (0, 30) => None; "history before resume stays excluded")]
    #[test_case::test_case(true, (60, 120) => Some((60, 120)); "allowed child range stays unchanged")]
    fn rollup_resume_clips_planning_without_widening_claims(derived: bool, minutes: (i64, i64)) -> Option<(i64, i64)> {
        let (_dir, mut journal) = new_journal();
        let source = "otel_logs_and_spans";
        let parent = "otel_logs_and_spans_rollup_dashboard_1m_v4";
        let target = if derived { "otel_logs_and_spans_rollup_dashboard_1h_v3" } else { parent };
        let minute = 60_000_000;
        journal.set_rollup_build_policy(source, parent, RollupBuildPolicy::ResumeFrom { start_micros: 30 * minute }).expect("persist resume");
        let range = TimeSlice::new(minutes.0 * minute, minutes.1 * minute).expect("nonempty planning window");
        let admitted = journal.rollup_build_window(source, target, range);
        let key = TaskKey {
            source: source.to_owned(),
            physical_table: target.to_owned(),
            project_id: "p".to_owned(),
            slice: range,
            operation: if derived { Operation::DerivedRollup } else { Operation::BaseRollup },
        };
        assert_eq!(journal.rollup_build_allowed(&key), admitted == Some(range), "claims cannot silently narrow their input");
        admitted.map(|range| (range.start_micros / minute, range.end_micros / minute))
    }

    #[cfg(unix)]
    #[test_case::test_case(false, false; "open failure then checkpoint")]
    #[test_case::test_case(true, false; "fsync failure then checkpoint")]
    #[test_case::test_case(false, true; "open failure then compaction")]
    #[test_case::test_case(true, true; "fsync failure then compaction")]
    fn failed_rollup_resume_stays_unclaimable_until_persistence_succeeds(fails_fsync: bool, compacted: bool) -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let source = "otel_logs_and_spans";
        let table = "otel_logs_and_spans_rollup_routes_30m";
        let mut unit = task_in(table, "p", 0, DERIVED_SLICE_MICROS, Operation::BaseRollup);
        unit.key.source = source.to_owned();
        let key = upserted(&mut journal, unit);
        journal.set_rollup_build_policy(source, table, RollupBuildPolicy::Paused)?;
        let wal_path = journal.wal_path.clone();
        let fault = dir.path().join("rejects-policy-write");
        if fails_fsync {
            std::os::unix::fs::symlink("/dev/null", &fault)?;
        } else {
            fs::create_dir(&fault)?;
        }
        journal.wal_path = fault;
        let failure = journal.set_rollup_build_policy(source, table, RollupBuildPolicy::ResumeFrom { start_micros: 0 });
        journal.wal_path = wal_path;
        assert!(failure.unwrap_err().downcast_ref::<std::io::Error>().is_some(), "exercise a real persistence failure");
        assert_eq!(journal.rollup_policy_status(table), RollupPolicyStatus::Pending(RollupBuildPolicy::ResumeFrom { start_micros: 0 }));
        assert!(!journal.mark_running(&key), "an unacknowledged resume cannot authorize work");
        assert!(journal.claim_exact(&key, i64::MAX, true).is_none());
        assert!(journal.claim_next(Operation::BaseRollup, i64::MAX, true).is_none());
        assert!(!TaskJournal::load(dir.path())?.rollup_build_allowed(&key), "the durable pause remains intact");
        if compacted {
            journal.compact()?;
        } else {
            journal.checkpoint()?;
        }
        assert!(journal.claim_next(Operation::BaseRollup, i64::MAX, true).is_some(), "a successful retry must restore claimability");
        assert_eq!(journal.rollup_policy_status(table), RollupPolicyStatus::Durable(RollupBuildPolicy::ResumeFrom { start_micros: 0 }));
        assert!(TaskJournal::load(dir.path())?.rollup_build_allowed(&key));
        Ok(())
    }

    #[test]
    fn rollup_policy_validates_identity_and_applies_to_derived_dependencies() -> anyhow::Result<()> {
        let (_dir, mut journal) = new_journal();
        let source = "otel_logs_and_spans";
        let parent = "otel_logs_and_spans_rollup_dashboard_1m_v4";
        assert!(journal.set_rollup_build_policy(source, "missing", RollupBuildPolicy::Paused).is_err());
        assert!(journal.set_rollup_build_policy(source, parent, RollupBuildPolicy::ResumeFrom { start_micros: 1 }).is_err());
        assert!(journal.snapshot.rollup_policies.is_empty());
        journal.set_rollup_build_policy(source, parent, RollupBuildPolicy::Paused)?;
        let mut derived = task_in("otel_logs_and_spans_rollup_dashboard_1h_v3", "p", 0, DERIVED_SLICE_MICROS, Operation::DerivedRollup);
        derived.key.source = source.to_owned();
        assert!(!journal.rollup_build_allowed(&derived.key));
        derived.key.operation = Operation::Dedup;
        derived.key.physical_table = source.to_owned();
        assert!(journal.rollup_build_allowed(&derived.key), "pausing a rollup must not stop source maintenance");
        Ok(())
    }

    /// Upserts a unit and hands back its key — the clone-then-upsert every
    /// fixture below repeats. Field overrides ride in on `tap_mut`.
    fn upserted(journal: &mut TaskJournal, unit: MaintenanceTask) -> TaskKey {
        let key = unit.key.clone();
        journal.upsert(unit);
        key
    }

    /// Upserts a unit that has already failed `attempts` times and is Running.
    fn running_unit(journal: &mut TaskJournal, unit: MaintenanceTask, attempts: u32) -> TaskKey {
        upserted(journal, unit.tap_mut(|unit| unit.attempts = attempts).tap_mut(|unit| unit.state = TaskState::Running))
    }

    fn requeued_deadline(journal: &TaskJournal, key: &TaskKey) -> i64 {
        journal.tasks().find(|candidate| candidate.key == *key).map(|candidate| candidate.deadline_micros).expect("requeued")
    }

    /// The journal WAL's size on disk — what the idempotence tests compare.
    fn wal_len(journal: &TaskJournal) -> u64 {
        fs::metadata(&journal.wal_path).expect("wal").len()
    }

    /// One invalidation of `[start, end)` on project "p", as ingest emits it.
    fn invalidation(rollup_table: &'static str, start_micros: i64, end_micros: i64, observed_at_micros: i64, derived: bool) -> Invalidation<'static> {
        Invalidation {
            source_table: "source",
            rollup_table,
            source: "source",
            project_id: "p",
            start_micros,
            end_micros,
            observed_at_micros,
            derived,
            mint_dedup: true,
            mint_rollup: true,
        }
    }

    #[test_case::test_case(false; "paused pending debt")]
    #[test_case::test_case(true; "paused in-flight work still drains")]
    fn paused_rollup_debt_is_visible_without_consuming_scheduler_priority(running: bool) -> anyhow::Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let (_dir, mut journal) = new_journal();
        let source = "otel_logs_and_spans";
        let table = "otel_logs_and_spans_rollup_routes_30m";
        let now = crate::support::now_micros();
        let mut unit = task_in(table, "p", now - DERIVED_SLICE_MICROS, now, Operation::BaseRollup);
        unit.key.source = source.to_owned();
        unit.deadline_micros = now - 600_000_000;
        unit.estimated_decoded_bytes = 64;
        let key = upserted(&mut journal, unit);
        if running {
            assert!(journal.mark_running(&key));
        }
        journal.set_rollup_build_policy(source, table, RollupBuildPolicy::Paused)?;
        journal.publish_statistics();
        let stats = crate::observability::maintenance_stats();
        assert_eq!(stats.pending_base_rollup.load(Relaxed), 1, "paused debt remains visible");
        assert_eq!(stats.maintenance_backlog_bytes.load(Relaxed), 64, "pausing does not erase stored debt");
        assert_eq!(stats.eligible_base_rollup.load(Relaxed), 0);
        assert_eq!(stats.maintenance_tasks_due_nonquarantined.load(Relaxed), 0);
        assert_eq!(stats.maintenance_oldest_task_age_secs.load(Relaxed) > 0, running);
        assert_eq!(stats.maintenance_eligible_watermark_lag_secs.load(Relaxed) > 0, running);
        assert_eq!(journal.frontier_lag_secs.load(Relaxed) > 0, running, "only in-flight paused work can affect sealed-work allocation");
        Ok(())
    }

    /// A cell that keeps being re-armed is not starved: the due gauge restarts at every
    /// re-arm, while `oldest_task_age` keeps counting from creation.
    #[test]
    fn a_rearmed_task_is_not_reported_as_waiting_since_creation() -> anyhow::Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let (_dir, mut journal) = new_journal();
        let now = crate::support::now_micros();
        let start = (now - 3 * 3_600_000_000).div_euclid(NORMAL_SLICE_MICROS) * NORMAL_SLICE_MICROS;
        let key = upserted(
            &mut journal,
            task_in("source", "p", start, start + NORMAL_SLICE_MICROS, Operation::Dedup).tap_mut(|unit| {
                unit.created_unix_ms = u64::try_from((now - 2 * 3_600_000_000) / 1_000).unwrap_or_default();
                unit.deadline_micros = now - 600_000_000;
            }),
        );
        let stats = crate::observability::maintenance_stats();
        let gauges = |journal: &TaskJournal| {
            journal.publish_statistics();
            (stats.maintenance_oldest_due_unclaimed_age_secs.load(Relaxed), stats.maintenance_oldest_task_age_secs.load(Relaxed))
        };
        let (due, oldest) = gauges(&journal);
        assert!((600..660).contains(&due), "due for ~600 s, got {due}");
        assert!(oldest >= 7_200);
        journal.invalidate(invalidation("rollup", start, start + NORMAL_SLICE_MICROS, now, false))?;
        assert_eq!(journal.state(&key), Some(TaskState::Pending));
        let (due, oldest) = gauges(&journal);
        assert_eq!(due, 0, "re-armed into the future: nothing is due");
        assert!(oldest >= 7_200, "the creation-age gauge is unchanged");
        Ok(())
    }

    /// A finished unit reopened by a new enqueue is due from that enqueue, not from the
    /// deadline it carried when it first ran.
    #[test]
    fn a_reopened_complete_task_takes_the_new_deadline() {
        use std::sync::atomic::Ordering::Relaxed;
        let (_dir, mut journal) = new_journal();
        let now = crate::support::now_micros();
        let key = upserted(
            &mut journal,
            task_in("source", "p", now - 3 * DAY_MICROS, now - 3 * DAY_MICROS + NORMAL_SLICE_MICROS, Operation::Dedup)
                .tap_mut(|unit| unit.deadline_micros = now - 3 * DAY_MICROS)
                .tap_mut(|unit| unit.state = TaskState::Complete),
        );
        journal.enqueue(key.clone(), now - 600_000_000, 0, 0);
        assert_eq!(journal.state(&key), Some(TaskState::Pending));
        journal.publish_statistics();
        let due = crate::observability::maintenance_stats().maintenance_oldest_due_unclaimed_age_secs.load(Relaxed);
        assert!((600..660).contains(&due), "due from the reopening enqueue, got {due}");
    }

    #[test]
    fn oldest_due_diagnostic_follows_gauge_and_live_dependencies() -> anyhow::Result<()> {
        use std::sync::atomic::Ordering::Relaxed;
        let (_dir, mut journal) = new_journal();
        let now = crate::support::now_micros();
        for i in 0..9 {
            upserted(
                &mut journal,
                task_in("source", &format!("due-{i}"), now - DAY_MICROS, now, Operation::Dedup)
                    .tap_mut(|task| task.deadline_micros = now - (60 + i) * 1_000_000),
            );
        }
        for state in [TaskState::Running, TaskState::Complete, TaskState::Superseded] {
            upserted(
                &mut journal,
                task_in("source", &format!("excluded-{state:?}"), now - DAY_MICROS, now, Operation::Dedup).tap_mut(|task| {
                    task.state = state;
                    task.deadline_micros = now - DAY_MICROS;
                }),
            );
        }
        upserted(&mut journal, task_in("source", "future", now - DAY_MICROS, now, Operation::Dedup).tap_mut(|task| task.deadline_micros = now + DAY_MICROS));
        upserted(
            &mut journal,
            task_in("source", "quarantined", now - DAY_MICROS, now, Operation::Dedup).tap_mut(|task| {
                task.deadline_micros = now - DAY_MICROS;
                task.retry_reason = Some(TaskJournal::SCHEMA_FAILURE_REASON.into());
            }),
        );
        let source = "otel_logs_and_spans";
        let paused = "otel_logs_and_spans_rollup_routes_30m";
        upserted(
            &mut journal,
            task_in(paused, "paused", now - DAY_MICROS, now, Operation::BaseRollup).tap_mut(|task| {
                task.key.source = source.into();
                task.deadline_micros = now - DAY_MICROS;
            }),
        );
        journal.set_rollup_build_policy(source, paused, RollupBuildPolicy::Paused)?;
        let parent_table = "otel_logs_and_spans_rollup_dashboard_1m_v4";
        let parent = upserted(
            &mut journal,
            task_in(parent_table, "child", now - DERIVED_SLICE_MICROS, now, Operation::BaseRollup).tap_mut(|task| {
                task.key.source = source.into();
                task.deadline_micros = now + DAY_MICROS;
            }),
        );
        let child = upserted(
            &mut journal,
            task_in("otel_logs_and_spans_rollup_dashboard_1h_v3", "child", now - DERIVED_SLICE_MICROS, now, Operation::DerivedRollup).tap_mut(|task| {
                task.key.source = source.into();
                task.deadline_micros = now - 3_600_000_000;
            }),
        );
        journal.publish_statistics();
        let snapshot = due_task_snapshot();
        assert_eq!(snapshot["due_nonquarantined"], 10, "the diagnostic must describe the gauge's exact population");
        let tasks = snapshot["tasks"].as_array().expect("published task identities");
        assert_eq!(tasks.len(), 5, "diagnostic storage is bounded");
        assert_eq!(serde_json::from_value::<TaskKey>(tasks[0]["key"].clone())?, child);
        assert_eq!(tasks[0]["required_parent_table"], parent_table);
        assert_eq!(tasks[0]["eligibility_refusal"], "dependencies");
        assert_eq!(tasks[1]["key"]["project_id"], "due-8");
        assert_eq!(
            snapshot["oldest_due_unclaimed_age_seconds"].as_u64(),
            Some(crate::observability::maintenance_stats().maintenance_oldest_due_unclaimed_age_secs.load(Relaxed))
        );
        journal.complete(&parent);
        journal.publish_statistics();
        assert!(due_task_snapshot()["tasks"][0]["eligibility_refusal"].is_null(), "completed actual parent releases the dependency");
        journal.complete(&child);
        journal.publish_statistics();
        assert_eq!(due_task_snapshot()["tasks"][0]["key"]["project_id"], "due-8", "completion changes both the gauge and its responsible unit");
        Ok(())
    }

    /// An idle sealed lane reads fresh; one with sealed work queued keeps aging until it commits.
    #[test_case::test_case(false; "idle lane")]
    #[test_case::test_case(true; "queued sealed work")]
    fn sealed_commit_gauge_ages_only_while_sealed_work_waits(queued: bool) {
        use std::sync::atomic::Ordering::Relaxed;
        let (_dir, mut journal) = new_journal();
        let now = crate::support::now_micros();
        if queued {
            upserted(&mut journal, task_in("source", "p", now - DAY_MICROS, now - DAY_MICROS + NORMAL_SLICE_MICROS, Operation::SealedConsolidation));
        }
        let stats = crate::observability::maintenance_stats();
        stats.last_sealed_commit_unix.store(1, Relaxed);
        journal.publish_statistics();
        assert_eq!(stats.last_sealed_commit_unix.load(Relaxed) == 1, queued);
    }

    /// The operation's own deadline, in micros — the floor a burned unit waits.
    fn floor_micros(operation: Operation) -> i64 {
        i64::try_from(operation_deadline_secs(operation) * 1_000_000).expect("fits")
    }

    /// A 12h child of a day-wide parent that measured 100x the budget: the model
    /// promised half the bytes, the next measurement comes back with 96% of them.
    fn floored_child(journal: &mut TaskJournal) -> TaskKey {
        upserted(journal, task("whale", 0, DAY_MICROS / 2, Operation::BaseRollup).tap_mut(|unit| unit.parent_measured_bytes = Some(100 * MAX_DECODED_BYTES)))
    }

    /// The reference clock for the ordering cases: ten days in.
    const ORDER_NOW: i64 = 10 * 24 * 60 * 60 * 1_000_000;

    /// (slice start, slice end, operation, deadline) — all offsets from `ORDER_NOW`.
    type Ranked = (i64, i64, Operation, Option<i64>);

    /// (project, slice start, slice end, deadline, completed) — offsets from `ORDER_NOW`.
    type Stream = (&'static str, i64, i64, i64, bool);

    #[cfg(unix)]
    #[test]
    fn a_partial_checkpoint_append_can_retry_without_restart() -> anyhow::Result<()> {
        const CHILD: &str = "TIMEFUSION_CHECKPOINT_FILE_LIMIT_TEST";
        const TEST: &str = "maintenance_coordinator::tests::a_partial_checkpoint_append_can_retry_without_restart";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe()?).args(["--exact", TEST, "--nocapture"]).env(CHILD, "1").output()?;
            assert!(
                output.status.success() && String::from_utf8_lossy(&output.stdout).contains("1 passed"),
                "isolated file-limit test failed: {}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return Ok(());
        }

        let (dir, mut journal) = new_journal();
        let existing = upserted(&mut journal, task("existing", 0, 1, Operation::BaseRollup));
        journal.checkpoint()?;
        let durable = fs::read(&journal.wal_path)?;
        let pending = upserted(&mut journal, task("pending", 1, 2, Operation::BaseRollup));
        journal.set_source_cursor("source".to_owned(), 42);
        let mut original = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        // SAFETY: the child owns this initialized output, and getrlimit does not retain its pointer.
        anyhow::ensure!(unsafe { libc::getrlimit(libc::RLIMIT_FSIZE, &mut original) } == 0, "getrlimit: {}", std::io::Error::last_os_error());
        // SAFETY: SIG_IGN is a valid handler. This dedicated child runs only this test.
        let previous_signal = unsafe { libc::signal(libc::SIGXFSZ, libc::SIG_IGN) };
        anyhow::ensure!(previous_signal != libc::SIG_ERR, "signal: {}", std::io::Error::last_os_error());
        let signal_guard = scopeguard::guard(previous_signal, |handler| {
            // SAFETY: restore the handler returned by signal for this same signal number.
            assert_ne!(unsafe { libc::signal(libc::SIGXFSZ, handler) }, libc::SIG_ERR);
        });
        let limit_guard = scopeguard::guard(original, |limit| {
            // SAFETY: this is the original limit; the hard limit never changed, and the pointer remains valid for the call.
            assert_eq!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limit) }, 0);
        });
        let cap = u64::try_from(durable.len())? + 17;
        let limited = libc::rlimit { rlim_cur: cap, rlim_max: original.rlim_max };
        // SAFETY: limited is initialized and remains live for the call; only this child's soft limit changes.
        anyhow::ensure!(unsafe { libc::setrlimit(libc::RLIMIT_FSIZE, &limited) } == 0, "setrlimit: {}", std::io::Error::last_os_error());
        let failed = journal.checkpoint();
        drop(limit_guard);
        drop(signal_guard);
        assert_eq!(failed.unwrap_err().downcast_ref::<std::io::Error>().and_then(std::io::Error::raw_os_error), Some(libc::EFBIG));
        let partial = fs::read(&journal.wal_path)?;
        assert!(
            partial.starts_with(&durable) && partial.len() > durable.len() && !partial.ends_with(b"\n"),
            "the fault must leave an unterminated append after the durable prefix"
        );

        journal.checkpoint()?;
        assert!(fs::read(&journal.wal_path)?.starts_with(&durable), "retry must preserve the acknowledged prefix");
        let recovered = TaskJournal::load(dir.path())?;
        assert_eq!((recovered.state(&existing), recovered.state(&pending)), (Some(TaskState::Pending), Some(TaskState::Pending)));
        assert_eq!(recovered.source_cursor("source"), Some(42));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn failed_fsync_retains_records_for_the_next_checkpoint() -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let retired = upserted(&mut journal, task("retired", 0, 1, Operation::BaseRollup));
        journal.checkpoint()?;
        let wal_path = journal.wal_path.clone();
        let rejects_fsync = dir.path().join("rejects-fsync");
        std::os::unix::fs::symlink("/dev/null", &rejects_fsync)?;
        journal.wal_path = rejects_fsync;
        let pending = upserted(&mut journal, task("pending", 1, 2, Operation::BaseRollup));
        journal.set_source_cursor("source".to_owned(), 42);
        assert_eq!(journal.retain_tasks(|task| task.key != retired), 1);
        assert!(journal.checkpoint().is_err(), "the device accepts writes but cannot fsync a durable journal");

        journal.wal_path = wal_path;
        journal.checkpoint()?;
        let recovered = TaskJournal::load(dir.path())?;
        assert_eq!(
            (recovered.state(&pending), recovered.source_cursor("source"), recovered.state(&retired)),
            (Some(TaskState::Pending), Some(42), None),
            "a successful retry must preserve task upserts, source cursors, and removals"
        );
        Ok(())
    }

    /// `checkpoint` must not rescan the whole journal every time it is called:
    /// `publish_statistics` is O(tasks) and runs under the global journal mutex.
    /// Asserted on the scan COUNT, not a duration, to avoid a timing flake.
    #[test]
    fn checkpoint_does_not_rescan_the_journal_on_every_call() {
        use std::sync::atomic::Ordering::Relaxed;
        let (_dir, mut journal) = new_journal();
        let publishes = || crate::observability::maintenance_stats().journal_stats_publishes.load(Relaxed);

        // The first checkpoint must publish: a process that never checkpointed
        // twice would otherwise export nothing at all.
        journal.upsert(task("p", 0, 1, Operation::BaseRollup));
        journal.checkpoint().expect("checkpoint");
        let after_first = publishes();

        for i in 1..40i64 {
            journal.upsert(task("p", i, i + 1, Operation::BaseRollup));
            journal.checkpoint().expect("checkpoint");
        }
        assert_eq!(publishes(), after_first, "39 further checkpoints inside one second must not rescan the journal 39 more times");

        // Throttled, not disabled — the gauges still describe the journal.
        journal.publish_statistics();
        assert_eq!(publishes(), after_first + 1);
        assert_eq!(
            crate::observability::maintenance_stats().pending_base_rollup.load(Relaxed),
            40,
            "an explicit publish must still report the true pending count"
        );
    }

    /// The hygiene pass must shed FINISHED work past the abandonment horizon,
    /// keep everything else, and make the drop survive a restart. Three things
    /// must NOT be pruned: pending and retrying work past the horizon (that is
    /// the abandoned-debt gauge), and finished work inside it.
    #[test]
    fn hygiene_sheds_finished_work_past_the_horizon_and_nothing_else() {
        let (dir, mut journal) = new_journal();
        let now = 400 * DAY_MICROS;
        let at = |days_ago: i64| {
            let end = now - days_ago * DAY_MICROS;
            (end - DAY_MICROS, end)
        };
        let mut add_op = |name: &str, days_ago: i64, state: TaskState, operation: Operation| {
            let (start, end) = at(days_ago);
            journal.upsert(task(name, start, end, operation).tap_mut(|t| t.state = state));
        };
        add_op("old-derived-pending", 40, TaskState::Pending, Operation::DerivedRollup);
        add_op("old-derived-retry", 40, TaskState::Retry, Operation::DerivedRollup);
        add_op("fresh-derived-pending", 2, TaskState::Pending, Operation::DerivedRollup);
        let mut add = |name: &str, days_ago: i64, state: TaskState| add_op(name, days_ago, state, Operation::BaseRollup);
        add("old-complete", 40, TaskState::Complete);
        add("old-superseded", 40, TaskState::Superseded);
        add("old-pending", 40, TaskState::Pending);
        add("old-retry", 40, TaskState::Retry);
        add("fresh-complete", 2, TaskState::Complete);
        add("fresh-pending", 2, TaskState::Pending);
        // Persist FIRST, or the durability assertion at the end is vacuous: an
        // unpersisted task cannot resurrect, so the tombstones would never be
        // what kept it gone.
        journal.checkpoint().expect("persist the whole set before pruning any of it");

        assert_eq!(journal.prune_retired_history(now, 31), 4, "the two finished tasks and the two unprovable derived ones past the horizon");
        let survivors: Vec<&str> = journal.tasks().map(|t| t.key.project_id.as_str()).collect();
        assert!(!survivors.contains(&"old-complete") && !survivors.contains(&"old-superseded"));
        assert!(
            survivors.contains(&"old-pending") && survivors.contains(&"old-retry"),
            "abandoned work past the horizon is the debt gauge and must survive: {survivors:?}"
        );
        assert!(survivors.contains(&"fresh-complete") && survivors.contains(&"fresh-pending"), "work inside the horizon must survive: {survivors:?}");
        assert!(
            !survivors.contains(&"old-derived-pending") && !survivors.contains(&"old-derived-retry"),
            "a derived unit past the horizon can never prove its base"
        );
        assert!(survivors.contains(&"fresh-derived-pending"), "a derived unit inside the horizon must survive: {survivors:?}");

        // The index must still find what is left, or every later lookup silently
        // misses — the failure a bare `retain` on the vector would have caused.
        for (name, days_ago, state) in [("old-pending", 40, TaskState::Pending), ("fresh-complete", 2, TaskState::Complete)] {
            let (start, end) = at(days_ago);
            assert_eq!(journal.state(&task(name, start, end, Operation::BaseRollup).key), Some(state), "{name} must still be indexed");
        }
        assert_eq!(journal.prune_retired_history(now, 31), 0, "a second pass has nothing left to drop");

        // The drop must be DURABLE on the cheap append: going through
        // `retain_tasks` is what leaves the `Removed` tombstone, without which
        // the next restart undoes the prune.
        journal.checkpoint().expect("checkpoint the tombstones");
        let reloaded = TaskJournal::load(dir.path()).expect("reload");
        let names: Vec<&str> = reloaded.tasks().map(|t| t.key.project_id.as_str()).collect();
        assert!(!names.contains(&"old-complete") && !names.contains(&"old-superseded"), "pruned tasks must not resurrect after a restart: {names:?}");
        assert_eq!(names.len(), 5, "and nothing else may vanish with them: {names:?}");
    }

    /// Only outstanding ROLLUP work may veto a rollup backfill — unrelated file
    /// debt on the same day must not disqualify it.
    #[test]
    fn only_outstanding_rollup_work_blocks_a_backfill() {
        for operation in [Operation::SealedConsolidation, Operation::HotPacking, Operation::Repair] {
            let debt = task("whale", 0, NORMAL_SLICE_MICROS, operation);
            assert!(!blocks_rollup_backfill(&debt), "{operation:?} is file debt, not rollup coverage; it must not veto a backfill");
        }
        for operation in [Operation::Dedup, Operation::BaseRollup, Operation::DerivedRollup] {
            let outstanding = task("whale", 0, NORMAL_SLICE_MICROS, operation);
            assert!(blocks_rollup_backfill(&outstanding), "{operation:?} is the work a backfill would queue; re-queueing it pushes its deadline out");
            let done = outstanding.clone().tap_mut(|t| t.state = TaskState::Complete);
            assert!(!blocks_rollup_backfill(&done), "a completed {operation:?} leaves the day open to backfill again");
            // A SUPERSEDED parent is what `split_time_task` leaves behind and is
            // never claimable, so it must not veto — its CHILDREN are Pending and
            // still veto on their own.
            let split = outstanding.tap_mut(|t| t.state = TaskState::Superseded);
            assert!(!blocks_rollup_backfill(&split), "a superseded {operation:?} is unclaimable, so it must not veto the backfill that would replace it");
        }
    }

    /// One call halves ONCE: the next level is minted only after its own
    /// preflight has measured it, never priced by time share from this one.
    #[test]
    fn halves_a_whale_once_and_hash_shards_at_the_floor() {
        // A 10-minute slice is Dedup's floor, so the halving property is
        // asserted on an operation that still bisects there.
        let input = task("whale", 0, NORMAL_SLICE_MICROS, Operation::BaseRollup);
        let units = byte_bounded_units(&input, 10 * MAX_DECODED_BYTES);
        assert_eq!(units.len(), 2, "one level per measurement, not a subtree");
        assert_eq!(units.iter().map(|unit| unit.estimated_decoded_bytes).sum::<u64>(), 10 * MAX_DECODED_BYTES, "the halves must price the whole parent");
        assert!(units.iter().all(|unit| unit.key.slice.width() == NORMAL_SLICE_MICROS / 2 && unit.hash_shards <= 1));
        assert_eq!(units[0].key.slice.end_micros, units[1].key.slice.start_micros, "and they must tile the parent");

        let minute = task("whale", 0, MIN_SLICE_MICROS, Operation::Dedup);
        let shards = byte_bounded_units(&minute, MAX_DECODED_BYTES * 3);
        assert_eq!(shards.len(), 3);
        assert!(shards.iter().all(|unit| unit.hash_shards == 3));
    }

    /// Bisection prices children by TIME SHARE, so it always "fits" on paper,
    /// but real cost floors out — a slice reads at least one row group of every
    /// file it overlaps. A child that measured what its parent measured IS that
    /// floor, so the split must decline (the runner hash-shards internally at any
    /// width) AND leave the unit runnable, or it does no work at all.
    #[test]
    fn a_child_no_cheaper_than_its_parent_stops_bisecting_and_stays_claimable() {
        let (_dir, mut journal) = new_journal();
        let key = floored_child(&mut journal);
        let now = crate::support::now_micros();

        assert!(
            !journal.split_time_task(&key, 96 * MAX_DECODED_BYTES, None, &[]),
            "halving the width bought 4% — the row-group floor dominates, so bisecting again only mints units"
        );
        assert_eq!(journal.state(&key), Some(TaskState::Pending), "a declined split must leave the unit runnable, not superseded");
        let claimed = journal.claim_next(Operation::BaseRollup, now, true);
        assert_eq!(claimed.map(|task| task.key), Some(key), "the declined unit is the one a worker picks up, so the work still happens");
    }

    /// `enqueue` is keyed by `TaskKey`, so N holes escalating to the same
    /// covering slice collapse into ONE pending unit — which is why no batching
    /// layer exists. A change to enqueue's identity rules would reintroduce the
    /// N-rebuild cost silently.
    #[test]
    fn escalations_to_one_covering_slice_collapse_into_a_single_unit() {
        let (_dir, mut journal) = new_journal();
        let day = 3 * DAY_MICROS;
        let covering = task("p", day, day + DAY_MICROS, Operation::BaseRollup).key;

        // Five narrow units each escalate to the same covering slice, exactly as
        // `covered_by_wider` does.
        for _ in 0..5 {
            journal.enqueue(covering.clone(), 0, MAX_DECODED_BYTES, 0);
        }

        let covering_units = journal.tasks().filter(|t| t.key == covering).count();
        assert_eq!(covering_units, 1, "the covering rebuild is queued ONCE however many holes escalated to it");
    }

    /// BOTH ways a split can be refused must be counted, or a pinned unit is
    /// invisible. Counters are per-process under nextest, so these are exact.
    #[test]
    fn both_split_declines_are_counted() {
        use std::sync::atomic::Ordering::Relaxed;
        let stats = crate::observability::maintenance_stats();
        let (floor0, width0) = (stats.split_declined_at_floor.load(Relaxed), stats.split_declined_no_width.load(Relaxed));

        let (_dir, mut journal) = new_journal();

        // Floor: the unit came back costing nearly what its parent cost.
        let floor_key = floored_child(&mut journal);
        assert!(!journal.split_time_task(&floor_key, 96 * MAX_DECODED_BYTES, None, &[]), "floor declines");

        // No width: already at the minimum slice, so bisection yields no children.
        let narrow_key = upserted(&mut journal, task("whale", DAY_MICROS, DAY_MICROS + MIN_SLICE_MICROS, Operation::BaseRollup));
        assert!(!journal.split_time_task(&narrow_key, 96 * MAX_DECODED_BYTES, None, &[]), "a minimum-width unit has nothing to split into");

        assert_eq!(stats.split_declined_at_floor.load(Relaxed), floor0 + 1, "the floor decline is counted");
        assert_eq!(stats.split_declined_no_width.load(Relaxed), width0 + 1, "the no-width decline must be counted too — this is the branch that was silent");
    }

    /// The guard above is only as good as the evidence it reads, and that
    /// evidence has to be the parent's MEASUREMENT — the modelled per-child
    /// number is the very thing that cannot be trusted.
    #[test]
    fn a_split_stamps_children_with_what_the_parent_measured() {
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("whale", 0, DAY_MICROS, Operation::BaseRollup));

        let measured = 4 * MAX_DECODED_BYTES;
        assert!(journal.split_time_task(&key, measured, None, &[]), "a day-wide unit with no floor evidence still bisects");

        let children: Vec<_> = journal.tasks().filter(|t| t.state == TaskState::Pending).collect();
        assert!(!children.is_empty(), "the split produced children");
        assert!(
            children.iter().all(|child| child.parent_measured_bytes == Some(measured)),
            "children carry the parent's measurement, not their own modelled share"
        );
    }

    /// `retry_or_split` forces a bisection with a synthetic
    /// `MAX_DECODED_BYTES + 1` — a "does not fit" signal, not a measurement.
    /// Comparing the next REAL measurement against it must not decline every
    /// split in the lineage forever.
    #[test]
    fn a_synthetic_stamp_does_not_freeze_a_lineage() {
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("whale", 0, DAY_MICROS, Operation::BaseRollup));

        // The retry path's synthetic value, verbatim.
        assert!(journal.split_time_task(&key, MAX_DECODED_BYTES.saturating_add(1), None, &[]));
        let child = journal.tasks().find(|t| t.state == TaskState::Pending).expect("a child").clone();
        assert_eq!(child.parent_measured_bytes, Some(MAX_DECODED_BYTES + 1));

        // A real preflight measuring far more than the synthetic seed is not the
        // row-group floor, so the child must still be splittable.
        assert!(
            journal.split_time_task(&child.key, 8 * MAX_DECODED_BYTES, None, &[]),
            "a measurement ABOVE the parent's stamp is evidence the stamp was never a measurement"
        );
    }

    #[test]
    fn journal_claims_rotate_projects_instead_of_restarting_at_first() {
        let (_dir, mut journal) = new_journal();
        for input in
            [task("a", 0, 1, Operation::Dedup), task("a", 1, 2, Operation::Dedup), task("b", 0, 1, Operation::Dedup), task("b", 1, 2, Operation::Dedup)]
        {
            journal.upsert(input);
        }
        assert_eq!(journal.claim_next(Operation::Dedup, 0, true).expect("first").key.project_id, "a");
        assert_eq!(journal.claim_next(Operation::Dedup, 0, true).expect("second").key.project_id, "b");
    }

    #[test]
    fn bootstrap_backlog_migration_keeps_publications_and_runs_once() {
        let (dir, mut journal) = new_journal();
        // An existing v1 marker must not suppress the v2 cleanup.
        journal.set_source_cursor("__maintenance_bootstrap_backlog_v1".to_owned(), 1);
        journal.set_source_cursor("__maintenance_bootstrap_backlog_v2".to_owned(), 1);
        journal.upsert(task("pending-a", 0, 1, Operation::Dedup));
        journal.upsert(task("pending-b", 1, 2, Operation::BaseRollup));
        let complete = task("published", 2, 3, Operation::BaseRollup).tap_mut(|t| t.state = TaskState::Complete);
        journal.upsert(complete.clone());

        assert_eq!(journal.migrate_bootstrap_backlog_with_limit(2), Some(2));
        assert_eq!(journal.snapshot.tasks, vec![complete]);
        assert_eq!(journal.migrate_bootstrap_backlog_with_limit(0), None, "migration marker makes cleanup one-shot");
        journal.compact().expect("migration snapshot");
        let reloaded = TaskJournal::load(dir.path()).expect("reloaded journal");
        assert_eq!(reloaded.snapshot.tasks.len(), 1, "removed bootstrap tasks must not resurrect after restart");
        assert_eq!(reloaded.snapshot.tasks[0].key.project_id, "published");
    }

    #[test]
    fn repeated_pending_invalidation_does_not_rewrite_the_wal() {
        let (_dir, mut journal) = new_journal();
        let key = task("customer", 0, 1, Operation::BaseRollup).key;
        journal.enqueue(key.clone(), 10, 512, 1);
        journal.checkpoint().expect("first checkpoint");
        let first_size = wal_len(&journal);

        journal.enqueue(key.clone(), 20, 512, 2);
        journal.checkpoint().expect("idempotent checkpoint");
        assert_eq!(wal_len(&journal), first_size);

        journal.enqueue(key, 5, 512, 3);
        journal.checkpoint().expect("earlier deadline checkpoint");
        assert!(wal_len(&journal) > first_size);
    }

    /// Scheduling order, case by case. Historical debt runs newest SLICE first,
    /// not oldest deadline first: oldest-first spends the whole non-frontier
    /// budget on the data nobody queries, and newest-first does not starve old
    /// debt because the recent window is finite and then the order walks back.
    /// (Overdue work still drains oldest-first — a different question.)
    #[test_case::test_case((-MIN_SLICE_MICROS, 0, Operation::BaseRollup, None), (-ORDER_NOW, -ORDER_NOW + MIN_SLICE_MICROS, Operation::Dedup, None) ; "recent_slices_precede_overdue_historical_work")]
    #[test_case::test_case((-2 * MIN_SLICE_MICROS, -MIN_SLICE_MICROS, Operation::BaseRollup, None), (-12 * 60 * 60 * 1_000_000, -12 * 60 * 60 * 1_000_000 + MIN_SLICE_MICROS, Operation::BaseRollup, None) ; "newest_eligible_frontier_slice_precedes_older_frontier_debt")]
    #[test_case::test_case((-2 * MIN_SLICE_MICROS, -MIN_SLICE_MICROS, Operation::BaseRollup, Some(-60 * 1_000_000)), (-ORDER_NOW, -ORDER_NOW + MIN_SLICE_MICROS, Operation::BaseRollup, Some(-1)) ; "recently_mutated_historical_hole_does_not_displace_frontier")]
    #[test_case::test_case((-2 * MIN_SLICE_MICROS, -MIN_SLICE_MICROS, Operation::BaseRollup, None), (24 * 60 * 60 * 1_000_000, 24 * 60 * 60 * 1_000_000 + MIN_SLICE_MICROS, Operation::BaseRollup, None) ; "future_clock_slice_does_not_displace_live_frontier")]
    #[test_case::test_case((-2 * 24 * 3_600_000_000 + MIN_SLICE_MICROS, -2 * 24 * 3_600_000_000 + 2 * MIN_SLICE_MICROS, Operation::BaseRollup, Some(-60 * 1_000_000)), (-2 * 24 * 3_600_000_000, -2 * 24 * 3_600_000_000 + MIN_SLICE_MICROS, Operation::BaseRollup, Some(-2 * 60 * 1_000_000)) ; "historical_debt_runs_newest_slice_first")]
    fn scheduling_class_prefers(winner: Ranked, loser: Ranked) {
        let now = ORDER_NOW;
        let build = |project: &str, (start, end, operation, deadline): Ranked| {
            let mut unit = task(project, now + start, now + end, operation);
            if let Some(offset) = deadline {
                unit.deadline_micros = now + offset;
            }
            unit
        };
        let (winner, loser) = (build("winner", winner), build("loser", loser));
        assert!(scheduling_class(&winner, now) < scheduling_class(&loser, now), "the winning slice is the one the scheduler must reach first");
    }

    /// Pending work must be reportable per operation AND split by whether it is
    /// claimable right now — `tasks_pending` alone cannot distinguish "none
    /// queued" from "queued but not eligible" from "eligible but out-competed".
    #[test]
    fn pending_work_is_reported_per_operation_and_by_eligibility() {
        use std::sync::atomic::Ordering::Relaxed;
        // publish_statistics reads the real clock, so eligibility has to be
        // expressed against it — an epoch-relative `now` makes every deadline
        // look long past and the eligible/pending distinction vanishes.
        let now = crate::support::now_micros();
        let (_dir, mut journal) = new_journal();
        let key = |op, start: i64, end: i64| task("p", start, end, op).key;
        // One eligible sealed rollup, one sealed rollup not yet due, one repair.
        // Sealed slices: well before now, so they are not live-frontier.
        let old_start = now - 30 * 24 * 60 * 60 * 1_000_000;
        journal.enqueue(key(Operation::BaseRollup, old_start, old_start + MIN_SLICE_MICROS), now - 1, 1, 1);
        journal.enqueue(key(Operation::BaseRollup, old_start + MIN_SLICE_MICROS, old_start + 2 * MIN_SLICE_MICROS), now + 3_600_000_000, 1, 1);
        journal.enqueue(key(Operation::Repair, old_start, old_start + MIN_SLICE_MICROS), now - 1, 1, 1);
        journal.publish_statistics();

        let stats = crate::observability::maintenance_stats();
        assert_eq!(stats.pending_base_rollup.load(Relaxed), 2, "both rollup tasks are pending regardless of eligibility");
        assert_eq!(stats.pending_repair.load(Relaxed), 1);
        assert_eq!(stats.eligible_base_rollup.load(Relaxed), 1, "only the due rollup is claimable now — this is the distinction tasks_pending cannot make");
        assert_eq!(stats.eligible_sealed_total.load(Relaxed), 2, "both due sealed tasks (rollup + repair) are claimable");
    }

    /// `oldest_task_age` reports work the scheduler intends to do; work past
    /// `STARVATION_HORIZON_MICROS` is never scheduled, so it is COUNTED, not
    /// aged. Both halves are asserted together: narrowing the age alone would
    /// look identical to hiding the debt.
    #[test]
    fn the_age_gauge_skips_abandoned_work_and_counts_it_instead() {
        use std::sync::atomic::Ordering::Relaxed;
        let now = crate::support::now_micros();
        let (_dir, mut journal) = new_journal();
        let key = |start: i64| task("p", start, start + DAY_MICROS, Operation::SealedConsolidation).key;
        let stamp = |micros: i64| u64::try_from(micros.div_euclid(1_000)).unwrap_or_default();
        // A hygiene unit aged from a seal time 85 days back...
        journal.enqueue(key(now - 86 * DAY_MICROS), now, 1, stamp(now - 85 * DAY_MICROS));
        // ...beside one inside the window, five days old.
        journal.enqueue(key(now - 6 * DAY_MICROS), now, 1, stamp(now - 5 * DAY_MICROS));
        journal.publish_statistics();

        let stats = crate::observability::maintenance_stats();
        assert_eq!(stats.maintenance_beyond_horizon_tasks.load(Relaxed), 1, "the abandoned unit must be sized, not silently dropped");
        let age_days = stats.maintenance_oldest_task_age_secs.load(Relaxed) / 86_400;
        assert_eq!(age_days, 5, "the gauge must report the oldest unit the scheduler will still escalate, not the 85-day tail");
    }

    /// A cell completed and re-pended is fresh debt: aging it from first creation makes a
    /// busy, healthy cell read as starved. A cell that only fails or is requeued is not.
    #[test]
    fn the_age_gauge_counts_from_the_last_repend_not_first_creation() {
        use std::sync::atomic::Ordering::Relaxed;
        let now = crate::support::now_micros();
        let (_dir, mut journal) = new_journal();
        let key = task("p", now - 2 * DAY_MICROS, now - DAY_MICROS, Operation::SealedConsolidation).key;
        let age_days = |journal: &TaskJournal| {
            journal.publish_statistics();
            crate::observability::maintenance_stats().maintenance_oldest_task_age_secs.load(Relaxed) / 86_400
        };
        journal.enqueue(key.clone(), now, 1, u64::try_from((now - 5 * DAY_MICROS).div_euclid(1_000)).unwrap_or_default());
        assert_eq!(age_days(&journal), 5, "never completed: aged from creation");
        // Failing and restart-killed units must keep aging: that is what the gauge exposes.
        for _ in 0..3 {
            assert!(journal.mark_running(&key) && journal.retry(&key, "boom".to_owned(), now));
        }
        assert!(journal.mark_running(&key));
        assert_eq!(journal.requeue_running(now), 1);
        assert_eq!(age_days(&journal), 5, "retries and boot requeues keep the original age");
        assert!(journal.complete(&key));
        journal.enqueue(key, now, 1, u64::try_from(now.div_euclid(1_000)).unwrap_or_default());
        assert_eq!(age_days(&journal), 0, "re-pended: aged from the re-pend");
    }

    /// The drain retire must cancel exactly the incident's backlog: sealed-date
    /// rollup work goes; the frontier, running units and hygiene stay. Retiring is
    /// safe only because the coverage census re-mints orphaned cells when the
    /// (throttled) planner change re-lands — over-reaching would cancel work
    /// nothing regenerates.
    #[test]
    fn the_drain_retire_drops_only_sealed_rollup_backlog() {
        // Day-aligned, so the derived unit below is whole hours.
        let now = crate::support::now_micros().div_euclid(DAY_MICROS) * DAY_MICROS;
        let (_dir, mut journal) = new_journal();
        let key = |start: i64, op| task("p", start, start + DAY_MICROS, op).key;
        // The drain's shape: day-wide sealed-date rollup work.
        let drained = key(now - 20 * DAY_MICROS, Operation::BaseRollup);
        journal.enqueue(drained.clone(), now, 1, 0);
        // Frontier work re-minted by live ingest — must survive.
        let frontier = key(now - DAY_MICROS / 2, Operation::Dedup);
        journal.enqueue(frontier.clone(), now, 1, 0);
        // Hygiene is planned by DEBT, not by the drain — must survive.
        let hygiene = key(now - 20 * DAY_MICROS, Operation::HotPacking);
        journal.enqueue(hygiene.clone(), now, 1, 0);
        // A RUNNING unit holds a worker's lease; only its own completion may end it.
        let running = key(now - 30 * DAY_MICROS, Operation::DerivedRollup);
        journal.enqueue(running.clone(), now, 1, 0);
        assert!(journal.mark_running(&running));

        assert_eq!(journal.retire_drain_backlog(now), Some(1), "exactly the sealed backlog unit");
        assert_eq!(journal.state(&drained), None, "the drain's unit is gone");
        assert_eq!(journal.state(&frontier), Some(TaskState::Pending), "frontier work survives");
        assert_eq!(journal.state(&hygiene), Some(TaskState::Pending), "hygiene survives");
        assert_eq!(journal.state(&running), Some(TaskState::Running), "a leased unit survives");
        assert!(journal.retire_drain_backlog(now).is_none(), "one-shot: the marker holds");
    }

    /// Prod 2026-09-27/28: a project's first write of the day minted hour 0's six cells,
    /// five not yet started; coarsening fused those into a day-wide unit that retried
    /// until midnight and held every derived hour of the day (398 queued).
    #[test]
    fn cells_minted_ahead_of_the_clock_are_never_fused_into_the_day() {
        let (_dir, mut journal) = new_journal();
        let (day, base, derived) = (10 * DAY_MICROS, "otel_logs_and_spans_rollup_dashboard_1m_v4", "otel_logs_and_spans_rollup_dashboard_1h_v3");
        let first_write = day + 60_000_000;
        for (table, is_derived) in [(base, false), (derived, true)] {
            let hour = invalidation(table, day, day + DERIVED_SLICE_MICROS, first_write, is_derived);
            journal.invalidate(Invalidation { source_table: "otel_logs_and_spans", source: "otel_logs_and_spans", ..hour }).expect("invalidate");
        }
        journal.coarsen_sealed_slices(first_write);
        assert!(journal.tasks().all(|task| task.key.slice.width() <= DERIVED_SLICE_MICROS), "no unit may outgrow the hour the write touched");
        let cells = journal.tasks().filter(|task| task.key.operation == Operation::BaseRollup).map(|task| task.key.clone()).sorted().collect::<Vec<_>>();
        assert_eq!(cells.len(), 6);

        let later = day + 2 * DERIVED_SLICE_MICROS;
        cells[1..].iter().for_each(|key| assert!(journal.complete(key)));
        assert!(journal.claim_next(Operation::DerivedRollup, later, true).is_none(), "a pending cell inside the hour still holds it");
        assert!(journal.complete(&cells[0]));
        assert!(journal.claim_next(Operation::DerivedRollup, later, true).is_some(), "six complete cells release the derived hour");
    }

    /// Only a wide Dedup/BaseRollup unit over a range still being written is a fusion
    /// artefact; frontier cells, derived hours, sealed wide units and leases survive.
    #[test]
    fn retiring_unfinished_fusions_spares_everything_else() {
        let now = 10 * DAY_MICROS + DAY_MICROS / 2;
        let (_dir, mut journal) = new_journal();
        let today = 10 * DAY_MICROS;
        let queued = |journal: &mut TaskJournal, start, end, operation| {
            let key = task("p", start, end, operation).key;
            journal.enqueue(key.clone(), now, 1, 0);
            key
        };
        let fused = [Operation::BaseRollup, Operation::Dedup].map(|operation| queued(&mut journal, today, today + DAY_MICROS, operation));
        let survivors = [
            queued(&mut journal, now, now + NORMAL_SLICE_MICROS, Operation::BaseRollup),
            queued(&mut journal, now, now + DERIVED_SLICE_MICROS, Operation::DerivedRollup),
            queued(&mut journal, today - DAY_MICROS, today, Operation::BaseRollup),
        ];
        let leased = queued(&mut journal, today, today + DAY_MICROS / 2, Operation::BaseRollup);
        assert!(journal.mark_running(&leased));

        assert_eq!(journal.retire_unfinished_fusions(now), Some(2));
        assert!(fused.iter().all(|key| journal.state(key).is_none()));
        assert!(survivors.iter().all(|key| journal.state(key) == Some(TaskState::Pending)));
        assert_eq!(journal.state(&leased), Some(TaskState::Running));
        assert!(journal.retire_unfinished_fusions(now).is_none(), "one-shot");
    }

    /// The coarse-backfill migration must be narrow: fine sealed backfill goes,
    /// everything else stays. Dropping tasks is safe only because
    /// `plan_rollup_backfill` re-derives from rollup COVERAGE; over-reaching
    /// would silently cancel frontier work or separately-planned compaction debt.
    #[test]
    fn coarse_backfill_migration_only_drops_fine_sealed_backfill() {
        let now = crate::support::now_micros();
        let (_dir, mut journal) = new_journal();
        let day = 24 * 60 * 60 * 1_000_000i64;
        let sealed_start = now - 10 * day;
        let key = |op, start: i64, end: i64| task("p", start, end, op).key;
        // Dropped: fine-grained sealed rollup/dedup work.
        journal.enqueue(key(Operation::BaseRollup, sealed_start, sealed_start + MIN_SLICE_MICROS), now, 1, 1);
        journal.enqueue(key(Operation::Dedup, sealed_start, sealed_start + MIN_SLICE_MICROS), now, 1, 1);
        // Kept: live frontier, day-sized (already coarse), and compaction debt.
        journal.enqueue(key(Operation::BaseRollup, now - 2 * MIN_SLICE_MICROS, now - MIN_SLICE_MICROS), now, 1, 1);
        journal.enqueue(key(Operation::BaseRollup, sealed_start, sealed_start + day), now, 1, 1);
        journal.enqueue(key(Operation::SealedConsolidation, sealed_start, sealed_start + day), now, 1, 1);
        journal.enqueue(key(Operation::Repair, sealed_start, sealed_start + MIN_SLICE_MICROS), now, 1, 1);

        let removed = journal.migrate_fine_grained_backfill(now).expect("migration runs once");
        assert_eq!(removed, 2, "only the two fine-grained sealed backfill tasks should go");
        let kept: Vec<_> = journal.tasks().map(|task| (task.key.operation, task.key.slice.width())).collect();
        assert_eq!(kept.len(), 4, "frontier, day-sized rollup, consolidation and repair must all survive");
        assert!(kept.iter().any(|(op, _)| *op == Operation::SealedConsolidation), "compaction debt is planned elsewhere and must not be cancelled");
        assert!(kept.iter().any(|(op, width)| *op == Operation::BaseRollup && *width == day), "an already-coarse rollup unit must survive");

        // One-shot: a second call must not re-run and drop the coarse re-plan.
        assert!(journal.migrate_fine_grained_backfill(now).is_none(), "migration must be guarded by its cursor");
    }

    /// The comparator for an empty publication must be the base tier's rows in
    /// THIS slice, not the day: `source_rows` is keyed on (project, date) while a
    /// unit is an hour, so a genuinely empty hour of a busy day reads as
    /// non-empty and a guard built on it fires on correct work.
    #[test]
    fn published_rows_are_summed_per_slice_and_per_project() {
        let (_dir, mut journal) = new_journal();
        const HOUR: i64 = 3_600_000_000;
        let key = |project: &str, table: &str, hour: i64| task_in(table, project, hour * HOUR, (hour + 1) * HOUR, Operation::BaseRollup).key;
        let publish = |journal: &mut TaskJournal, project: &str, table: &str, hour: i64, rows: u64| {
            let key = key(project, table, hour);
            journal.enqueue(key.clone(), 0, 1, 1);
            journal.publish(
                &key,
                Publication { source_fingerprint: 0, generation: "g".into(), rows, source_rows: Some(1_000_000), source_rows_below: None, evidence: None },
            );
        };
        publish(&mut journal, "p", "base", 1, 10);
        publish(&mut journal, "p", "base", 2, 0); // an hour the base itself left empty
        publish(&mut journal, "p", "base", 3, 7);
        publish(&mut journal, "other", "base", 2, 999); // another tenant
        publish(&mut journal, "p", "elsewhere", 2, 999); // another tier

        let rows = |lo: i64, hi: i64| journal.published_rows_overlapping("p", "base", lo * HOUR, hi * HOUR);
        assert_eq!(rows(1, 2), 10, "one slice");
        assert_eq!(rows(1, 4), 17, "overlapping slices sum, and the empty hour adds nothing");
        assert_eq!(rows(2, 3), 0, "an hour the base left empty is NOT a violation — this is the 9-of-285 case");
        assert_eq!(rows(4, 5), 0, "a slice with no base publication at all");
        assert_eq!(rows(0, 24), 17, "the day never picks up another tenant or another tier");
    }

    /// Sealed work must get a share of claims even while the frontier is busy:
    /// class is strict priority and ingest never stops, so without the
    /// reservation class 1 never runs at all.
    #[test]
    fn sealed_work_gets_claims_while_the_frontier_is_busy() {
        let now = ORDER_NOW;
        let (_dir, mut journal) = new_journal();

        // Plenty of frontier work — class 0 permanently non-empty — plus one
        // sealed day.
        let key = |start: i64, end: i64| task("p", start, end, Operation::BaseRollup).key;
        for k in 1..20 {
            journal.enqueue(key(now - (k + 1) * MIN_SLICE_MICROS, now - k * MIN_SLICE_MICROS), now - 1, 1, 1);
        }
        journal.enqueue(key(0, MIN_SLICE_MICROS), now - 1, 1, 1);

        // Enough sealed slices that the share, not the supply, limits sealed claims.
        for k in 1..20 {
            journal.enqueue(key(k * MIN_SLICE_MICROS, (k + 1) * MIN_SLICE_MICROS), now - 1, 1, 1);
        }

        let sealed_claims = (0..12)
            .filter(|_| {
                let claimed = journal.claim_next(Operation::BaseRollup, now, true).expect("a task is always available");
                !is_live_frontier(claimed.key.slice, now)
            })
            .count();
        // "> 0" would pass at a share too small to ever drain a backlog, so the
        // invariant is "a third or better" — a higher share was tried and OOMed.
        assert!(
            sealed_claims >= 4,
            "sealed work got only {sealed_claims}/12 claims; below a third, a 118k-task sealed backlog never drains and long windows stay unroutable"
        );
    }

    /// Frontier lag is the newest slice of each stream, never a historical hole:
    /// `(project, slice start, slice end, deadline, completed)` offsets from
    /// `ORDER_NOW` in, lag seconds out.
    #[test_case::test_case(vec![("project", -ORDER_NOW, -ORDER_NOW + MIN_SLICE_MICROS, -4 * 60 * 60 * 1_000_000, false)] => 0 ; "live_frontier_lag_ignores_historical_holes")]
    #[test_case::test_case(vec![("project", -3 * MIN_SLICE_MICROS, -2 * MIN_SLICE_MICROS, -10 * 60 * 1_000_000, false), ("project", -2 * MIN_SLICE_MICROS, -MIN_SLICE_MICROS, -2 * 60 * 1_000_000, false)] => 2 * 60 ; "live_frontier_lag_tracks_only_each_streams_newest_slice")]
    #[test_case::test_case(vec![("project", -3 * MIN_SLICE_MICROS, -2 * MIN_SLICE_MICROS, -10 * 60 * 1_000_000, false), ("project", -2 * MIN_SLICE_MICROS, -MIN_SLICE_MICROS, -2 * 60 * 1_000_000, true)] => 0 ; "an older hole is not the raw tail once newer coverage landed")]
    #[test_case::test_case(vec![("fast", -2 * MIN_SLICE_MICROS, -MIN_SLICE_MICROS, -60 * 1_000_000, false), ("slow", -2 * MIN_SLICE_MICROS, -MIN_SLICE_MICROS, -5 * 60 * 1_000_000, false)] => 5 * 60 ; "live_frontier_lag_reports_the_slowest_project")]
    fn live_frontier_lag(streams: Vec<Stream>) -> u64 {
        let now = ORDER_NOW;
        let tasks: Vec<MaintenanceTask> = streams
            .into_iter()
            .map(|(project, start, end, deadline, complete)| {
                let mut unit = task(project, now + start, now + end, Operation::BaseRollup);
                unit.deadline_micros = now + deadline;
                if complete {
                    unit.state = TaskState::Complete;
                }
                unit
            })
            .collect();
        live_frontier_lag_secs(tasks.iter(), now)
    }

    #[test]
    fn derived_invalidations_use_one_aligned_hour() {
        let (_dir, mut journal) = new_journal();
        journal.invalidate(invalidation("derived", NORMAL_SLICE_MICROS, 2 * NORMAL_SLICE_MICROS, 0, true)).expect("invalidate");
        let derived = journal.tasks().find(|task| task.key.operation == Operation::DerivedRollup).expect("derived task");
        assert_eq!(derived.key.slice.width(), DERIVED_SLICE_MICROS);
        assert_eq!(derived.key.slice.start_micros % DERIVED_SLICE_MICROS, 0);
        assert!(journal.tasks().filter(|task| task.key.operation == Operation::Dedup).all(|task| task.key.slice.width() == NORMAL_SLICE_MICROS));
    }

    /// A ten-minute write escalates to the derived hour; the unit remembers only the ten minutes,
    /// and a second write merges into them.
    #[test]
    fn a_derived_unit_records_the_dirt_that_armed_it() -> anyhow::Result<()> {
        let (_dir, mut journal) = new_journal();
        journal.invalidate(invalidation("derived", NORMAL_SLICE_MICROS, 2 * NORMAL_SLICE_MICROS, 0, true))?;
        journal.invalidate(invalidation("derived", 2 * NORMAL_SLICE_MICROS, 3 * NORMAL_SLICE_MICROS, 0, true))?;
        let derived = journal.tasks().find(|task| task.key.operation == Operation::DerivedRollup).expect("derived task");
        assert_eq!((derived.key.slice.width(), derived.dirty.clone()), (DERIVED_SLICE_MICROS, vec![(NORMAL_SLICE_MICROS, 3 * NORMAL_SLICE_MICROS)]));
        Ok(())
    }

    /// Rows and bytes outside the dirt are the input's time share; unknown dirt counts nothing.
    #[test_case::test_case(&[(3_600, 7_200)], (1, 2_300, 23_000); "one dirty hour in a day")]
    #[test_case::test_case(&[(0, 86_400)], (0, 0, 0); "the whole day dirty")]
    #[test_case::test_case(&[], (0, 0, 0); "not invalidation driven")]
    fn escalation_counts_input_outside_the_dirty_ranges(dirty_secs: &[(i64, i64)], expected: (u64, u64, u64)) {
        use std::sync::atomic::Ordering::Relaxed;
        let (_dir, mut journal) = new_journal();
        let dirty = dirty_secs.iter().map(|&(start, end)| (start * 1_000_000, end * 1_000_000)).collect();
        let key = upserted(&mut journal, task_in("rollup", "p", 0, 24 * DERIVED_SLICE_MICROS, Operation::BaseRollup).tap_mut(|unit| unit.dirty = dirty));
        let stats = crate::observability::maintenance_stats();
        let read = || (stats.rollup_escalations.load(Relaxed), stats.rollup_escalated_rows.load(Relaxed), stats.rollup_escalated_bytes.load(Relaxed));
        let before = read();
        journal.note_escalation(&key, 2_400, 24_000);
        let after = read();
        assert_eq!((after.0 - before.0, after.1 - before.1, after.2 - before.2), expected);
        journal.complete(&key);
        assert!(journal.task(&key).expect("task").dirty.is_empty(), "finishing retires the dirt");
    }

    /// The hour migration must not touch a slice WIDER than an hour: its
    /// replacement key is the single hour containing the slice START, so a
    /// day-wide unit would be re-enqueued as hour 00 and lose the other 23.
    #[test]
    fn the_hour_migration_leaves_a_slice_wider_than_an_hour_alone() {
        let (dir, mut journal) = new_journal();
        const DAY: i64 = 24 * DERIVED_SLICE_MICROS;
        journal.upsert(task("p", 0, DAY, Operation::DerivedRollup));
        // A genuine legacy fragment alongside it, so the migration is not simply inert.
        journal.upsert(task("p", DAY, DAY + NORMAL_SLICE_MICROS, Operation::DerivedRollup));
        journal.checkpoint().expect("checkpoint");

        let mut journal = TaskJournal::load(dir.path()).expect("journal to migrate");
        assert_eq!(journal.migrate_sub_grain_slices(), 1, "only the sub-hour fragment may migrate");
        journal.checkpoint().expect("migration checkpoint");

        // The migration must SURVIVE a restart, so assertions read the reloaded journal.
        let journal = TaskJournal::load(dir.path()).expect("migrated journal");
        assert!(
            journal.tasks().any(|task| task.key.operation == Operation::DerivedRollup
                && task.key.slice.width() == DERIVED_SLICE_MICROS
                && task.key.slice.start_micros == DAY),
            "the fragment is replaced by the aligned hour containing it"
        );
        assert!(
            journal.tasks().any(|task| task.key.operation == Operation::DerivedRollup
                && task.key.slice.width() == NORMAL_SLICE_MICROS
                && task.state == TaskState::Superseded),
            "and the fragment itself is superseded"
        );
        let day_wide = journal
            .tasks()
            .find(|task| task.key.operation == Operation::DerivedRollup && task.key.slice.width() == DAY)
            .expect("the day-wide unit must survive the migration");
        assert_ne!(day_wide.state, TaskState::Superseded, "a day-wide derived unit must not be superseded by the hour migration");
        assert!(
            !journal.tasks().any(|task| task.key.slice.start_micros == 0 && task.key.slice.width() == DERIVED_SLICE_MICROS),
            "the day must not be replaced by hour 00, which drops the other 23 hours"
        );
    }

    /// Rebuilding a BASE slice must reopen the DERIVED cell built over it:
    /// back to Pending, stale publication dropped, and without minting new tasks.
    #[test]
    fn republishing_a_base_slice_reopens_the_derived_cell_over_it() {
        let (_dir, mut journal) = new_journal();
        const HOUR: i64 = DERIVED_SLICE_MICROS;
        let derived = |start: i64, end: i64| task_in("derived", "p", start, end, Operation::DerivedRollup).key;
        let publication =
            || Publication { source_fingerprint: 7, generation: "g".into(), rows: 5, source_rows: Some(9), source_rows_below: None, evidence: None };
        for (start, end) in [(0, HOUR), (HOUR, 2 * HOUR), (5 * HOUR, 6 * HOUR)] {
            let key = derived(start, end);
            journal.enqueue(key.clone(), 0, 1, 1);
            journal.publish(&key, publication());
            journal.complete(&key);
        }
        let before = journal.tasks().count();
        // As at boot: the index is re-derived and holds no Complete task.
        journal.rebuild_claimable();

        // A base unit republishes 00:00-02:00 — two of the three derived cells.
        let reopened = journal.reopen_derived_over("p", "derived", 0, 2 * HOUR);
        assert_eq!(reopened, 2, "exactly the derived cells overlapping the republished range");
        assert_eq!(journal.tasks().count(), before, "reopening must not MINT tasks — that is the resurrect loop");

        let state_of = |journal: &TaskJournal, start: i64| {
            journal
                .tasks()
                .find(|task| task.key.slice.start_micros == start && task.key.operation == Operation::DerivedRollup)
                .map(|t| (t.state, t.publication.is_some()))
        };
        assert_eq!(state_of(&journal, 0), Some((TaskState::Pending, false)), "reopened, and its stale publication dropped");
        assert_eq!(state_of(&journal, HOUR), Some((TaskState::Pending, false)), "reopened, and its stale publication dropped");
        assert_eq!(state_of(&journal, 5 * HOUR), Some((TaskState::Complete, true)), "a cell outside the republished range must be untouched");
        assert!(journal.is_indexed_claimable(&derived(0, HOUR)), "a reopened cell must be claimable without a restart");

        assert_eq!(journal.reopen_derived_over("p", "derived", 0, 2 * HOUR), 0, "reopening is idempotent");
    }

    /// A crash after the snapshot is written but before the WAL prefix is dropped replays
    /// the whole old WAL over the new snapshot. Dirt the snapshot holds but the WAL does
    /// not would be rolled back by its older record.
    #[test]
    fn a_crash_before_the_wal_rewrite_replays_to_the_compacted_journal() -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        journal.checkpoint()?;
        assert!(journal.complete(&key), "dirty, not yet appended");
        journal.begin_compact()?.write()?;
        drop(journal);
        assert_eq!(TaskJournal::load(dir.path())?.state(&key), Some(TaskState::Complete));
        Ok(())
    }

    /// The snapshot is written without the lock, so checkpoints land meanwhile; dropping
    /// the covered WAL prefix must keep them.
    #[test]
    fn records_appended_while_the_snapshot_is_written_survive_the_wal_rewrite() -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let first = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        journal.checkpoint()?;
        let job = journal.begin_compact()?;
        assert!(journal.take_due_compaction()?.is_none() && journal.begin_compact().is_err(), "one compaction at a time");
        let later = upserted(&mut journal, task("q", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        journal.checkpoint()?;
        let written = job.write();
        journal.finish_compact(job, written)?;
        let reloaded = TaskJournal::load(dir.path())?;
        assert_eq!((reloaded.state(&first), reloaded.state(&later)), (Some(TaskState::Pending), Some(TaskState::Pending)));
        let kept = fs::read_to_string(&journal.wal_path)?;
        assert!(kept.contains("\"q\"") && !kept.contains("\"p\""), "only the post-snapshot record stays in the WAL: {kept}");
        Ok(())
    }

    #[test]
    fn a_failed_snapshot_write_leaves_the_compaction_due() -> anyhow::Result<()> {
        let (_dir, mut journal) = new_journal();
        journal.compact_due = true;
        let job = journal.take_due_compaction()?.expect("due");
        assert!(journal.finish_compact(job, Err(anyhow::anyhow!("disk full"))).is_err());
        assert!(journal.take_due_compaction()?.is_some(), "retried by the next checkpoint");
        Ok(())
    }

    /// Ingest touching one pending slice every 10 s moved its deadline bucket every 30 s, and each
    /// move rewrote the whole task to the journal WAL.
    #[test]
    fn a_sliding_quiet_deadline_is_written_once_per_step_not_per_bucket() -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let start = 1_792_558_800_000_000;
        for touch in 0..60 {
            journal.invalidate(invalidation(DASHBOARD_1M, start, start + 1_000_000, start + touch * 10_000_000, false))?;
            journal.checkpoint()?;
        }
        let (tasks, records) = (journal.tasks().count(), fs::read_to_string(&journal.wal_path)?.lines().count());
        assert!(records <= 4 * tasks, "{records} WAL records for {tasks} tasks over 20 deadline buckets");
        let reloaded = TaskJournal::load(dir.path())?;
        for task in journal.tasks() {
            let recovered = reloaded.task(&task.key).expect("reloaded").deadline_micros;
            assert!(
                (0..DEADLINE_PERSIST_STEP_MICROS).contains(&(task.deadline_micros - recovered)),
                "a recovered deadline is never later and under one step earlier"
            );
        }
        Ok(())
    }

    /// A sketch-less tier priced as one sketch made each prod hour of the demo project's
    /// `series_5m_v1` (~1.08M rows, ~250 MB measured) a 52 GB unit that ran alone.
    #[test_case::test_case(0, 1_080_000 => 2 ; "a sketch-less hour of a 5m tier")]
    #[test_case::test_case(1, 1_080_000 => 49 ; "the same rows with one t-digest")]
    #[test_case::test_case(2, 100_000 => 9 ; "sketches still multiply")]
    fn rollup_state_is_priced_by_sketch_count(sketches: usize, rows: u64) -> u64 {
        rollup_state_bytes(sketches, Some(rows), 0) >> 30
    }

    /// With no published output yet, a new tier is priced from its decoded input.
    #[test_case::test_case(0 => 682 ; "a sketch-less tier at the plain-row share")]
    #[test_case::test_case(1 => 16_384 ; "a one-sketch tier at the measured multiple")]
    #[test_case::test_case(2 => 16_384 ; "the measured multiple already covers several sketches")]
    fn a_new_tier_is_priced_from_its_input_by_sketch_count(sketches: usize) -> u64 {
        rollup_state_bytes(sketches, None, 512 << 20) >> 20
    }

    #[test]
    fn journal_round_trips_tasks_and_monotonic_cursors() {
        let (dir, mut journal) = new_journal();
        journal.upsert(task("p", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        journal.set_source_cursor("source".into(), 9);
        journal.set_source_cursor("source".into(), 7);
        journal.checkpoint().expect("checkpoint");
        let loaded = TaskJournal::load(dir.path()).expect("load checkpoint");
        assert_eq!(loaded.tasks().count(), 1);
        assert_eq!(loaded.source_cursor("source"), Some(9));
    }

    #[test_case::test_case(false; "WAL only")]
    #[test_case::test_case(true; "snapshot plus WAL")]
    fn torn_journal_tail_cannot_corrupt_the_next_checkpoint(compacted: bool) -> anyhow::Result<()> {
        let interrupted = serde_json::to_vec(&JournalRecord::SourceCursor { source: "interrupted-β".to_owned(), delta_version: 99 })?;
        // Every byte boundary includes a split UTF-8 character and complete JSON
        // without its terminating newline. Neither is a committed record.
        for cut in 0..=interrupted.len() {
            let (dir, mut journal) = new_journal();
            let existing = upserted(&mut journal, task("existing", 0, 1, Operation::BaseRollup));
            journal.set_source_cursor("source".to_owned(), 7);
            journal.checkpoint()?;
            if compacted {
                journal.compact()?;
            }
            let mut wal = OpenOptions::new().create(true).append(true).open(&journal.wal_path)?;
            wal.write_all(&interrupted[..cut])?;
            wal.sync_all()?;
            drop(wal);
            drop(journal);

            let mut recovered = TaskJournal::load(dir.path())?;
            assert_eq!(recovered.state(&existing), Some(TaskState::Pending), "durable prefix at cut {cut}");
            assert_eq!(recovered.source_cursor("source"), Some(7));
            assert_eq!(recovered.source_cursor("interrupted-β"), None, "uncommitted tail at cut {cut}");
            let next = upserted(&mut recovered, task("next", 1, 2, Operation::BaseRollup));
            recovered.set_source_cursor("source".to_owned(), 8);
            recovered.checkpoint()?;
            let again = TaskJournal::load(dir.path())?;
            assert_eq!((again.state(&existing), again.state(&next)), (Some(TaskState::Pending), Some(TaskState::Pending)));
            assert_eq!((again.source_cursor("source"), again.source_cursor("interrupted-β")), (Some(8), None));
        }
        Ok(())
    }

    #[test]
    fn complete_corrupt_journal_records_are_not_discarded_as_a_torn_tail() -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        journal.upsert(task("existing", 0, 1, Operation::BaseRollup));
        journal.checkpoint()?;
        let mut wal = OpenOptions::new().append(true).open(&journal.wal_path)?;
        wal.write_all(b"{broken}\n{")?;
        wal.sync_all()?;
        let damaged = fs::read(&journal.wal_path)?;
        assert!(TaskJournal::load(dir.path()).is_err(), "a complete corrupt record must stop recovery");
        assert_eq!(fs::read(&journal.wal_path)?, damaged, "failed validation must leave the evidence intact");
        Ok(())
    }

    #[test]
    fn an_unreadable_journal_is_not_an_absent_journal() -> anyhow::Result<()> {
        let (dir, journal) = new_journal();
        fs::create_dir_all(&journal.wal_path)?;
        assert!(TaskJournal::load(dir.path()).is_err(), "a WAL read error must not produce an empty recovered journal");
        Ok(())
    }

    #[test]
    fn production_sized_wal_replay_updates_tasks_without_quadratic_scans() {
        const TASKS: i64 = 20_000;
        let (dir, mut journal) = new_journal();
        for index in 0..TASKS {
            journal.upsert(task("large-project", index, index + 1, Operation::Dedup));
        }
        journal.checkpoint().expect("initial backlog checkpoint");
        for index in 0..TASKS {
            let key = task("large-project", index, index + 1, Operation::Dedup).key;
            assert!(journal.retry(&key, "restart_test".to_owned(), index));
        }
        journal.checkpoint().expect("updated backlog checkpoint");

        let loaded = TaskJournal::load(dir.path()).expect("replay large journal");
        assert_eq!(loaded.tasks().count(), usize::try_from(TASKS).expect("positive task count"));
        let last = task("large-project", TASKS - 1, TASKS, Operation::Dedup).key;
        assert_eq!(loaded.state(&last), Some(TaskState::Retry));
    }

    #[test]
    fn empty_rollup_publication_survives_restart() {
        let (dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        assert!(journal.publish(
            &key,
            Publication { source_fingerprint: 7, generation: "stable".to_owned(), rows: 0, source_rows: None, source_rows_below: None, evidence: None }
        ));
        journal.checkpoint().expect("checkpoint");

        let loaded = TaskJournal::load(dir.path()).expect("load checkpoint");
        let publication = loaded.published_rollups("source", "table").into_iter().next().expect("published empty slice").1;
        assert_eq!(publication.rows, 0);
        assert_eq!(publication.source_fingerprint, 7);
    }

    #[test]
    fn dropping_a_running_lease_durably_requeues_the_task() {
        let (dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::Dedup));
        assert!(journal.mark_running(&key));
        journal.checkpoint().expect("running checkpoint");
        let journal = Arc::new(Mutex::new(journal));
        let before_drop = crate::support::now_micros();
        drop(TaskLease::new(Arc::clone(&journal), key.clone(), tokio_util::sync::CancellationToken::new()));

        let journal_guard = journal.lock().expect("lock");
        assert_eq!(journal_guard.state(&key), Some(TaskState::Retry));
        let task = journal_guard.snapshot.tasks.iter().find(|task| task.key == key).expect("requeued task");
        assert_eq!(task.retry_reason.as_deref(), Some("worker_error"));
        assert!(task.deadline_micros >= before_drop + 2_000_000, "first failed attempt must use the same exponential backoff as explicit worker errors");
        drop(journal_guard);
        let loaded = TaskJournal::load(dir.path()).expect("load checkpoint");
        assert_eq!(loaded.state(&key), Some(TaskState::Retry));
    }

    /// A completed unit must NOT be requeued by its lease: `maintenance_task_finished`
    /// is emitted from `Drop` and reports whatever `state` says at that moment.
    /// Post-scan retries (`slice_occ_stale`, `admission_busy`, …) are only
    /// attributable in prod logs if the finish event names them.
    #[test]
    #[tracing_test::traced_test]
    fn a_retried_lease_logs_its_retry_reason() {
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        assert!(journal.mark_running(&key));
        assert!(journal.retry(&key, "slice_occ_stale".to_owned(), 0));
        drop(TaskLease::new(Arc::new(Mutex::new(journal)), key, tokio_util::sync::CancellationToken::new()));
        assert!(logs_contain("maintenance_task_finished") && logs_contain(r#"retry_reason="slice_occ_stale""#));
    }

    #[test]
    fn a_completed_lease_reports_complete_and_is_not_requeued() {
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::SealedConsolidation));
        assert!(journal.mark_running(&key));
        assert!(journal.complete(&key));
        let journal = Arc::new(Mutex::new(journal));
        drop(TaskLease::new(Arc::clone(&journal), key.clone(), tokio_util::sync::CancellationToken::new()));

        let guard = journal.lock().expect("lock");
        assert_eq!(guard.state(&key), Some(TaskState::Complete), "a completed unit must survive its own lease drop");
        // The debt field is absent on a unit that was never preflighted.
        assert_eq!(guard.input_files(&key), None);
    }

    #[test]
    fn every_crash_boundary_recovers_to_redundant_work_or_published_coverage() {
        let (dir, mut journal) = new_journal();
        // A crash leaves pending work and therefore no coverage claim.
        let key = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        journal.checkpoint().expect("invalidation checkpoint");
        let mut recovered = TaskJournal::load(dir.path()).expect("recover after invalidation");
        assert_eq!(recovered.state(&key), Some(TaskState::Pending));
        assert!(recovered.published_rollups("source", "table").is_empty());

        // Claims are deliberately transient, so restart sees the last durable
        // Pending state directly; a landed target commit is replaced by the retry.
        assert!(recovered.mark_running(&key));
        recovered.checkpoint().expect("running checkpoint");
        let mut recovered = TaskJournal::load(dir.path()).expect("recover after staging");
        assert_eq!(recovered.requeue_running(100), 0);
        assert_eq!(recovered.state(&key), Some(TaskState::Pending));

        // Coverage checkpoint is the only boundary that makes the slice
        // readable after restart, including an empty output.
        assert!(recovered.publish(
            &key,
            Publication { source_fingerprint: 9, generation: "g".to_owned(), rows: 0, source_rows: None, source_rows_below: None, evidence: None }
        ));
        recovered.checkpoint().expect("coverage checkpoint");
        let recovered = TaskJournal::load(dir.path()).expect("recover publication");
        let published = recovered.published_rollups("source", "table");
        assert_eq!(published.len(), 1);
        assert_eq!((published[0].1.rows, published[0].1.source_fingerprint), (0, 9), "an empty publication survives the restart with its fingerprint intact");
    }

    #[test]
    fn invalidation_is_idempotent_and_extends_the_quiet_period() {
        let (_dir, mut journal) = new_journal();
        // The same slice, re-invalidated; only `observed_at_micros` moves.
        let observed_at = |observed_at_micros| invalidation("rollup", 0, NORMAL_SLICE_MICROS, observed_at_micros, false);
        journal.invalidate(observed_at(10)).expect("invalidate");
        journal.checkpoint().expect("first invalidation checkpoint");
        let first_wal_size = wal_len(&journal);
        journal.invalidate(observed_at(20)).expect("invalidate again");
        journal.checkpoint().expect("same-bucket checkpoint");
        assert_eq!(wal_len(&journal), first_wal_size, "same deadline bucket must not rewrite tasks");
        journal.invalidate(observed_at(INVALIDATION_DEADLINE_BUCKET_MICROS + 1)).expect("invalidate in next bucket");
        // Two, not three: Dedup and the rollup. HotPacking is planned by debt in
        // `plan_compaction_debt`, never minted per slice.
        assert_eq!(journal.tasks().count(), 2);
        assert!(
            journal.tasks().all(|task| task.key.operation != Operation::HotPacking),
            "ingest must not mint file-hygiene work per slice; the debt planner owns it"
        );
        assert!(journal.tasks().all(|task| task.deadline_micros == FINALIZATION_DELAY_MICROS + 2 * INVALIDATION_DEADLINE_BUCKET_MICROS));
    }

    #[test]
    fn a_touched_future_slice_can_be_due_but_still_waits_for_its_parent() -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let source = "otel_logs_and_spans";
        let table = "otel_logs_and_spans_rollup_dashboard_1h_v3";
        let start = 1_792_558_800_000_000;
        let deadline = 1_792_539_030_000_000;
        let now = crate::support::set_micros(1_792_557_365_883_380);
        let change = |observed_at_micros| Invalidation {
            source_table: source,
            rollup_table: table,
            source,
            project_id: "future",
            start_micros: start,
            end_micros: start + DERIVED_SLICE_MICROS,
            observed_at_micros,
            derived: true,
            mint_dedup: false,
            mint_rollup: true,
        };
        journal.invalidate(change(deadline - FINALIZATION_DELAY_MICROS))?;
        journal.checkpoint()?;
        let mut journal = TaskJournal::load(dir.path())?;
        let child = journal.tasks().next().expect("future derived slice").key.clone();
        journal.publish_statistics();
        let snapshot = due_task_snapshot();
        assert_eq!(snapshot["tasks"][0]["deadline_micros"], deadline);
        assert_eq!(snapshot["tasks"][0]["key"]["slice"]["start_micros"], start);
        assert_eq!(snapshot["oldest_due_unclaimed_age_seconds"], (now - deadline) / 1_000_000);
        assert_eq!(snapshot["tasks"][0]["eligibility_refusal"], "dependencies");
        assert!(journal.claim_next(Operation::DerivedRollup, now, true).is_none());

        let parent = upserted(
            &mut journal,
            task_in("otel_logs_and_spans_rollup_dashboard_1m_v4", "future", start, start + DERIVED_SLICE_MICROS, Operation::BaseRollup)
                .tap_mut(|task| task.key.source = source.into()),
        );
        assert!(journal.claim_next(Operation::DerivedRollup, now, true).is_none(), "an unfinished actual parent still blocks");
        journal.complete(&parent);
        assert_eq!(journal.claim_next(Operation::DerivedRollup, now, true).expect("completed parent proves coverage").key, child);
        journal.complete(&child);
        journal.invalidate(change(now))?;
        assert!(journal.task(&child).expect("reopened child").deadline_micros >= now + FINALIZATION_DELAY_MICROS);
        journal.publish_statistics();
        assert_eq!(due_task_snapshot()["due_nonquarantined"], 0, "new work does not inherit the old overdue age");
        Ok(())
    }

    #[test]
    fn a_continuously_touched_ended_slice_still_comes_due() {
        let (_dir, mut journal) = new_journal();
        const MINUTE: i64 = 60_000_000;
        for touch in 0..36 {
            // An ended slice re-dirtied every 5 minutes for 3 hours, as late rows keep landing.
            journal.invalidate(invalidation("rollup", 0, NORMAL_SLICE_MICROS, NORMAL_SLICE_MICROS + touch * 5 * MINUTE, false)).expect("invalidate");
        }
        let first_dirty = NORMAL_SLICE_MICROS.div_euclid(1_000) * 1_000;
        let deadline = |operation| journal.tasks().find(|task| task.key.operation == operation).map(|task| task.deadline_micros).unwrap();
        assert!(
            deadline(Operation::BaseRollup) <= first_dirty + MAX_QUIET_WAIT_MICROS + INVALIDATION_DEADLINE_BUCKET_MICROS,
            "the rollup deadline {} must not slide past first-dirty + {MAX_QUIET_WAIT_MICROS}",
            deadline(Operation::BaseRollup)
        );
        assert!(deadline(Operation::Dedup) > first_dirty + 3 * 3_600_000_000, "dedup keeps waiting for quiet: a rewrite per cap would add write amplification");
    }

    #[test]
    fn running_tasks_are_requeued_after_a_restart() {
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, MIN_SLICE_MICROS, Operation::Dedup));
        assert!(journal.mark_running(&key));
        assert_eq!(journal.requeue_running(42), 1);
        let task = journal.tasks().next().expect("task");
        assert_eq!(task.state, TaskState::Retry);
        assert_eq!(task.deadline_micros, 42);
    }

    #[test]
    fn claim_is_durable_state_not_an_in_memory_queue_pop() {
        let (_dir, mut journal) = new_journal();
        journal.upsert(task("p", 0, MIN_SLICE_MICROS, Operation::Dedup));
        let claimed = journal.claim_next(Operation::Dedup, 0, true).expect("claim");
        assert_eq!(claimed.state, TaskState::Running);
        assert_eq!(claimed.attempts, 1);
        assert!(journal.claim_next(Operation::Dedup, 0, true).is_none());
    }

    /// A derived-rollup key on the 1h tier — the shape `invalidate` mints.
    fn derived_key(project: &str, start: i64, width: i64) -> TaskKey {
        task_in("rollup_1h", project, start, start + width, Operation::DerivedRollup).key
    }

    #[test_case::test_case((0, 24), (5, 1) ; "day already running")]
    #[test_case::test_case((5, 1), (0, 24) ; "hour already running")]
    #[test_case::test_case((5, 2), (6, 2) ; "partial overlap")]
    fn concurrent_derived_publications_are_disjoint((at, width): (i64, i64), (next, span): (i64, i64)) {
        let (_dir, mut journal) = new_journal();
        let hour = DAY_MICROS / 24;
        let running = derived_key("a", at * hour, width * hour);
        let waiting = derived_key("a", next * hour, span * hour);
        let adjacent = derived_key("a", (at + width) * hour, hour);
        let other = derived_key("b", at * hour, width * hour);
        for key in [&running, &waiting, &adjacent, &other] {
            journal.enqueue_with_base_tier(key.clone(), 0, 1, 0, true);
        }
        journal.claim_exact(&running, 0, false).unwrap();
        journal.rebuild_claimable();
        assert_eq!(journal.refusal_reason(journal.task(&waiting).unwrap(), 0), Some("dependencies"));
        assert!(journal.claim_exact(&waiting, 0, false).is_none());
        let keys = std::iter::from_fn(|| journal.claim_next(Operation::DerivedRollup, 0, false).map(|t| t.key)).collect::<HashSet<_>>();
        assert_eq!(keys, HashSet::from([adjacent.clone(), other]));
        journal.complete(&running);
        journal.complete(&adjacent);
        assert_eq!(journal.claim_next(Operation::DerivedRollup, 0, false).unwrap().key, waiting);
    }

    /// A tier unit as the planner just minted it: named tier, due now, and freshly
    /// created so `starved` cannot decide the order (age would otherwise dominate).
    fn tier_unit(project: &str, table: &str, start: i64, width: i64, now: i64, operation: Operation) -> MaintenanceTask {
        task_in(table, project, start, start + width, operation).tap_mut(|unit| unit.created_unix_ms = u64::try_from(now.div_euclid(1_000)).unwrap_or_default())
    }

    /// A sealed rollup unit on the 1m tier, priced trivially so only the
    /// coarsening pass's own rules decide whether it fuses or is subsumed.
    fn coarsenable_unit(project: &str, start: i64, width: i64) -> MaintenanceTask {
        task_in("rollup_1m", project, start, start + width, Operation::BaseRollup).tap_mut(|unit| unit.estimated_decoded_bytes = 1)
    }

    /// `scheduling_class` of a day-wide SealedConsolidation unit whose day
    /// ended `hours_ago`. Day-wide and footprint-less, so width and benefit tie
    /// and only age can order two of these.
    fn sealed_class(project: &str, hours_ago: i64, now: i64) -> (u8, u8, i64, i64, i64) {
        let end = now - hours_ago * 3_600_000_000;
        super::scheduling_class(&task(project, end - DAY_MICROS, end, Operation::SealedConsolidation), now)
    }

    /// A hygiene cell as `plan_compaction_debt` mints one: day-wide, ending at
    /// `end`, carrying the file footprint it was selected on.
    fn hygiene_cell(project: &str, end: i64, files: u32, operation: Operation) -> MaintenanceTask {
        task(project, end - DAY_MICROS, end, operation)
            .tap_mut(|unit| unit.input = Some(InputFootprint::new((0..files).map(|n| format!("{project}/{n}.parquet")), 1)))
    }

    /// Seeds a FRESH journal — rank state (`tier_holes`, untagged cells) is
    /// per-journal — and returns the project whose unit wins the first claim.
    fn claim_winner(now: i64, operation: Operation, seed: impl FnOnce(&mut TaskJournal)) -> String {
        let (_dir, mut journal) = new_journal();
        seed(&mut journal);
        journal.claim_next(operation, now, true).expect("claim").key.project_id
    }

    /// Historical derived work must not lose every claim to the frontier: class is
    /// strict priority and the frontier regenerates continuously, so without a
    /// reservation the historical units never run at all.
    #[test]
    fn a_sealed_derived_unit_is_not_starved_by_the_frontier() {
        let (_dir, mut journal) = new_journal();
        let now = 40 * 24 * 3_600_000_000i64;
        let derived = |project: &str, start: i64, width: i64| {
            task(project, start, start + width, Operation::DerivedRollup).tap_mut(|t| t.base_tier_present = true).tap_mut(|t| t.deadline_micros = 0)
        };
        // A one-hour frontier slice, and a day-wide sealed one ten days back.
        journal.upsert(derived("frontier", now - 3_600_000_000, 3_600_000_000));
        let sealed_start = now - 10 * 24 * 3_600_000_000;
        journal.upsert(derived("sealed", sealed_start, 24 * 3_600_000_000));

        // The frontier is behind, which is when the general reservation shrinks.
        journal.frontier_lag_secs.store(FRONTIER_LAG_BUDGET_SECS + 1, std::sync::atomic::Ordering::Relaxed);
        let claimed = journal.claim_next(Operation::DerivedRollup, now, true).expect("a derived unit is claimable");
        assert_eq!(claimed.key.project_id, "sealed", "historical derived work must win the claim, not today's");
    }

    /// A derived unit whose base TIER already exists must be claimable, even when
    /// no `BaseRollup` journal task records that it was built — through BOTH paths
    /// that carry the proof. Runtime range evidence also reaches already queued work.
    #[test_case::test_case(true ; "the backfill planner re-enqueues with the proof")]
    #[test_case::test_case(false ; "an already-queued unit is told its base tier exists")]
    fn a_derived_unit_runs_once_its_base_tier_is_proven(via_enqueue: bool) {
        let (dir, mut journal) = new_journal();
        let key = derived_key("historical", 0, 3_600_000_000);

        // No completed base task covers this slice, so the unit is refused.
        journal.enqueue(key.clone(), 0, 1, 0);
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_none(), "without evidence the dependency gate still holds");

        if via_enqueue {
            // The backfill planner reads real tier coverage; that proof must be enough.
            journal.enqueue_with_base_tier(key.clone(), 0, 1, 0, true);
        } else {
            journal
                .set_base_tier_ready(HashMap::from([(("source".into(), "historical".into(), "rollup_1h".into(), "1970-01-01".into()), vec![(0, DAY_MICROS)])]));
        }
        journal
            .invalidate(Invalidation { project_id: "historical", mint_rollup: false, ..invalidation("rollup_1h", 0, 3_600_000_000, 0, true) })
            .expect("physical-only change preserves the proof");
        assert_eq!(journal.claim_next(Operation::DerivedRollup, 0, true).expect("proven base tier makes the unit claimable").key.project_id, "historical");
        let unaffected = derived_key("historical", 3_600_000_000, 3_600_000_000);
        journal.enqueue_with_base_tier(unaffected.clone(), 0, 1, 0, true);
        journal
            .invalidate(Invalidation { project_id: "historical", ..invalidation("rollup_1h", 0, 3_600_000_000, 0, true) })
            .expect("invalidate the proven range");
        assert!(journal.claim_exact(&key, DAY_MICROS, true).is_none(), "source invalidation must retire the task's old base proof");
        assert!(journal.claim_exact(&unaffected, DAY_MICROS, true).is_some(), "another hour keeps its proof");
        journal.checkpoint().expect("persist retired proof");
        let mut recovered = TaskJournal::load(dir.path()).expect("recover retired proof");
        assert!(recovered.claim_exact(&key, DAY_MICROS, true).is_none(), "restart cannot restore the retired proof");
    }

    /// The hygiene benefit band must separate cells at the sizes that exist, while
    /// still TYING comparable ones — `fair_cursors` rotates projects only among
    /// cells that tie, so a band fine enough to separate every count makes one cell
    /// win every claim. A linear band cannot separate p50 from p75; a ratio band would.
    #[test_case::test_case(35, 9 => false ; "a p50 cell must outrank a nearly-empty one")]
    #[test_case::test_case(107, 35 => false ; "p90 must be separable from p50")]
    #[test_case::test_case(200, 210 => true ; "comparable large cells must tie, or rotation dies")]
    #[test_case::test_case(35, 36 => true ; "the band must remain coarse enough to tie neighbours")]
    #[test_case::test_case(35, 56 => true ; "linear banding cannot separate p50 from p75; a ratio band would")]
    fn the_benefit_band_separates_cells_at_the_sizes_that_exist(files: u32, rival_files: u32) -> bool {
        files / BENEFIT_BUCKET_FILES == rival_files / BENEFIT_BUCKET_FILES
    }

    /// Reports how many hygiene cells the ranker cannot separate — the number that
    /// decides whether `BENEFIT_BUCKET_FILES` is too coarse.
    #[test]
    fn the_hygiene_spread_reports_how_many_cells_the_ranker_cannot_separate() {
        let now = 40 * DAY_MICROS;
        let (_dir, mut journal) = new_journal();
        // Three cells under the bucket width and one far above it.
        for (project, files) in [("a", 5usize), ("b", 9), ("c", 60), ("d", 400)] {
            let key = task(project, now - 2 * DAY_MICROS, now - DAY_MICROS, Operation::HotPacking).key;
            journal.enqueue(key.clone(), 0, 0, 0);
            journal.record_input(&key, InputFootprint::new((0..files).map(|i| format!("{project}/{i}.parquet")), 0));
        }
        let spread = journal.hygiene_debt_spread(Operation::HotPacking, now).expect("cells are claimable");
        assert!(spread.contains("cells=4"), "all four cells are claimable: {spread}");
        assert!(spread.contains("files_max=400"), "the large cell is reported: {spread}");
        // 5 and 9 land in band 0; 60 -> 1; 400 -> 12. The metric is the tie count,
        // whatever the band width happens to be.
        assert!(spread.contains("tied_at_zero=2"), "must report how many cells benefit cannot separate: {spread}");
        assert!(spread.contains("distinct_buckets=3"), "4 cells occupy 3 benefit bands: {spread}");
    }

    /// The claimability census must name each reason `claim_next` skips a task —
    /// the skips happen inside filter predicates that otherwise leave no trace.
    #[test_case::test_case(false ; "per-task proof")]
    #[test_case::test_case(true ; "runtime range proof")]
    fn the_claimability_census_separates_the_reasons_a_task_is_skipped(runtime_proof: bool) {
        let (_dir, mut journal) = new_journal();
        const HOUR: i64 = 3_600_000_000;
        let now = 40 * 24 * HOUR;
        let at = |project: &str, start: i64| derived_key(project, start, HOUR);

        // Sealed and dependency-blocked: no completed BaseRollup covers it.
        journal.enqueue(at("blocked", now - 10 * 24 * HOUR), 0, 1, 0);
        // Sealed, proven, but not due yet.
        let later = at("not_due", now - 10 * 24 * HOUR);
        journal.enqueue_with_base_tier(later.clone(), now + HOUR, 1, 0, !runtime_proof);
        // Sealed, proven, due, but has burned its attempts.
        let doomed = at("doomed", now - 11 * 24 * HOUR);
        journal.enqueue_with_base_tier(doomed.clone(), 0, 1, 0, !runtime_proof);
        if runtime_proof {
            journal.set_base_tier_ready(
                [&later, &doomed]
                    .into_iter()
                    .map(|key| (TaskJournal::cell_of(journal.task(key).unwrap()).unwrap(), vec![(key.slice.start_micros, key.slice.end_micros)]))
                    .collect(),
            );
        }
        for _ in 0..TaskJournal::QUARANTINE_ATTEMPTS {
            assert!(journal.mark_running(&doomed));
            journal.retry(&doomed, TaskJournal::WORKER_FAILURE_REASON.to_owned(), 0);
        }

        let (pending, sealed, unproven, quarantined, not_due) = journal.claimability_census(Operation::DerivedRollup, now);
        assert_eq!(pending, 3, "every pending derived task is counted");
        assert_eq!(sealed, 3, "all three are older than the live frontier window");
        assert_eq!(unproven, 1, "only the one without cached base-tier proof counts as unproven");
        assert_eq!(quarantined, 1, "only the one that burned its attempts is quarantined");
        assert_eq!(not_due, 1, "only the one with a future deadline is not yet due");
    }

    /// Sealed hygiene ranks by how much debt a claim RETIRES, not by date: every
    /// hygiene unit is day-wide, so `-width` ties and recency would otherwise decide.
    #[test]
    fn sealed_hygiene_ranks_by_files_removed_not_by_date() {
        const HOUR: i64 = 3_600_000_000;
        let now = 400 * DAY_MICROS;
        let cell = |project: &str, hours_ago: i64, files: u32, operation| hygiene_cell(project, now - hours_ago * HOUR, files, operation);
        let class = |unit: &MaintenanceTask| super::scheduling_class(unit, now);

        let big_old = cell("a", 60, 200, Operation::SealedConsolidation);
        let small_new = cell("b", 30, 3, Operation::SealedConsolidation);
        assert!(class(&big_old) < class(&small_new), "200 files outrank 3, whichever sealed first");
        // Within a band they TIE, so `fair_cursors` can still rotate projects.
        assert_eq!(
            class(&cell("a", 60, 200, Operation::SealedConsolidation)).3,
            class(&cell("b", 30, 210, Operation::SealedConsolidation)).3,
            "comparable cells must tie"
        );
        // Unknown benefit orders LAST, never first.
        let unknown = cell("c", 60, 0, Operation::SealedConsolidation).tap_mut(|unit| unit.input = None);
        assert!(class(&big_old) < class(&unknown));
        // Benefit is hygiene-only: rollup ordering must still tie, as damage repair relies on.
        assert_eq!(class(&cell("d", 60, 200, Operation::BaseRollup)).3, class(&cell("e", 60, 3, Operation::BaseRollup)).3);
    }

    /// A `SealedConsolidation` unit is never the live frontier: the planner mints it
    /// only for a date it already treats as sealed, so class must not re-promote it
    /// via `is_live_frontier`, which stays true for 24 h after the slice ends.
    #[test]
    fn a_sealed_consolidation_unit_is_never_the_live_frontier() {
        // Late morning, so yesterday's slice ended 11 h ago — inside the 24 h window.
        let now = 400 * DAY_MICROS + 11 * 3_600_000_000;
        let cell = |project: &str, start: i64, files: u32, operation| hygiene_cell(project, start + DAY_MICROS, files, operation);
        let yesterday = cell("small", 399 * DAY_MICROS, 3, Operation::SealedConsolidation);
        let five_days_old = cell("bigdebt", 395 * DAY_MICROS, 238, Operation::SealedConsolidation);

        assert_eq!(super::scheduling_class(&yesterday, now).0, 1, "the planner mints SealedConsolidation only for a date it already treats as sealed");
        assert!(
            super::scheduling_class(&five_days_old, now) < super::scheduling_class(&yesterday, now),
            "238 files of debt must outrank 3 — which class 0 was silently preventing"
        );

        // Today's packing IS frontier work and must stay class 0.
        let today = cell("today", 400 * DAY_MICROS, 9, Operation::HotPacking);
        assert_eq!(super::scheduling_class(&today, now).0, 0, "today's packing is genuinely live-frontier work");
    }

    /// LATENT HAZARD: `benefit = -(input.files / BENEFIT_BUCKET_FILES)` is computed
    /// per UNIT, so cutting a cell into slices makes each slice report a fraction of
    /// the debt and the cell sinks in the ordering. Any change that makes hygiene
    /// units narrower than one (project, date) must fix this first.
    #[test]
    fn splitting_a_cell_would_divide_its_benefit_and_invert_the_ordering() {
        let now = 400 * DAY_MICROS;
        let unit = |project: &str, days_ago: i64, slice: i64, slices: i64, files: u32| {
            let width = DAY_MICROS / slices;
            let end = now - days_ago * DAY_MICROS - slice * width;
            task(project, end - width, end, Operation::SealedConsolidation)
                .tap_mut(|t| t.input = Some(InputFootprint::new((0..files).map(|n| format!("{project}/{days_ago}/{slice}/{n}.parquet")), 1)))
        };

        // One cell per day — how hygiene actually runs.
        let first = claim_winner(now, Operation::SealedConsolidation, |whole| {
            whole.enqueue_planned(&unit("metrics", 6, 0, 1, 261));
            whole.enqueue_planned(&unit("logs", 3, 0, 1, 964));
        });
        assert_eq!(first.as_str(), "logs", "unsplit, the 964-file cell correctly outranks 261");

        // The same debt, split four ways, now loses to a cell holding a quarter as much.
        let (_dir, mut split) = new_journal();
        split.enqueue_planned(&unit("metrics", 6, 0, 1, 261));
        for slice in 0..4 {
            split.enqueue_planned(&unit("logs", 3, slice, 4, 964 / 4));
        }
        assert_eq!(
            split.claim_next(Operation::SealedConsolidation, now, true).expect("a claim").key.project_id.as_str(),
            "metrics",
            "split four ways, a 964-file day is outranked by a 261-file one"
        );

        // `most_indebted_unclaimed` is blinded the same way: it ranks by per-unit files.
        assert!(
            split.most_indebted_unclaimed(Operation::SealedConsolidation, now).is_none(),
            "the instrument cannot see a starved cell whose debt has been divided below its rivals"
        );
    }

    /// File-count benefit is folded into the hygiene age score, so a newly
    /// sealed fragmentation explosion is not hidden behind tiny older cells.
    #[test]
    fn the_starvation_window_does_not_demote_the_biggest_hygiene_debt() {
        let now = 400 * DAY_MICROS;
        let cell = |project: &str, days_ago: i64, files: u32| hygiene_cell(project, now - days_ago * DAY_MICROS, files, Operation::SealedConsolidation);
        let first = claim_winner(now, Operation::SealedConsolidation, |journal| {
            journal.enqueue_planned(&cell("biggest-but-young", 1, 433));
            journal.enqueue_planned(&cell("smaller-but-aged", 3, 238));
        });
        assert_eq!(first, "biggest-but-young", "433 files must outrank 238 instead of losing solely because the cell is one day old");
    }

    /// The most indebted unclaimed hygiene cell must name what outranks it —
    /// no other instrument reports the winner of the ordering.
    #[test]
    fn the_most_indebted_hygiene_cell_names_what_outranks_it() {
        const HOUR: i64 = 3_600_000_000;
        let now = 400 * DAY_MICROS;
        let (dir, mut journal) = new_journal();
        // Shaped exactly like `plan_compaction_debt`: build the unit with the
        // footprint it selected on, then hand it to `enqueue_planned`.
        let cell = |project: &str, hours_ago: i64, files: u32| hygiene_cell(project, now - hours_ago * HOUR, files, Operation::SealedConsolidation);
        // The biggest debt sealed a day ago. A much smaller cell has waited long
        // enough for bounded age escalation to outweigh its lower benefit.
        // The smaller cell is enqueued FIRST so insertion order contradicts the
        // answer — otherwise `max_by_key` over zeroes would name it by accident.
        let indebted = cell("bigdebt", 24, 238);
        journal.enqueue_planned(&cell("starved", 1_920, 10));
        journal.enqueue_planned(&indebted);

        let refusal = journal.most_indebted_unclaimed(Operation::SealedConsolidation, now).expect("the debt is not being claimed");
        assert!(refusal.starts_with("outranked_by:starved"), "it must name the winner, not merely say CLAIMABLE — got {refusal}");
        assert!(refusal.contains("files=238"), "and it must carry the debt that makes it worth reporting — got {refusal}");

        // Eligibility reasons win over the ordering answer. (A fresh journal,
        // because `enqueue` only ever pulls a deadline EARLIER.)
        let mut later = TaskJournal::load(dir.path()).expect("journal");
        later.enqueue_planned(&indebted.clone().tap_mut(|not_due| not_due.deadline_micros = now + DAY_MICROS));
        assert!(
            later.most_indebted_unclaimed(Operation::SealedConsolidation, now).is_some_and(|why| why.starts_with("not_due:")),
            "a future deadline explains it without appealing to ordering"
        );

        // Silence when there is nothing to explain.
        let mut alone = TaskJournal::load(dir.path()).expect("journal");
        alone.enqueue_planned(&indebted);
        assert_eq!(alone.most_indebted_unclaimed(Operation::SealedConsolidation, now), None);
    }

    /// Which footprint wins, and when: the planner re-derives the live file set
    /// periodically, the claim-time preflight measures what a running unit read.
    /// `None` is silence and must never erase either.
    #[test]
    fn a_planned_footprint_heals_a_pending_cell_and_never_erases_a_measured_one() {
        let (_dir, mut journal) = new_journal();
        let mut unit = task("p", 0, DAY_MICROS, Operation::SealedConsolidation);

        // A cell queued before the planner carried a footprint must not need a
        // first claim to become rankable.
        journal.enqueue(unit.key.clone(), 0, 1, 0);
        assert_eq!(journal.input_files(&unit.key), None);
        unit.input = Some(InputFootprint::new(["a", "b", "c"], 1));
        journal.enqueue_planned(&unit);
        assert_eq!(journal.input_files(&unit.key), Some(3), "the next planner tick must supply the count");

        journal.enqueue(unit.key.clone(), 0, 1, 0);
        assert_eq!(journal.input_files(&unit.key), Some(3), "`None` is silence, not evidence of no files");

        // While the unit RUNS, the claim-time measurement is the one that counts:
        // it is what `abandon_running` bisects on.
        let claimed = journal.claim_next(Operation::SealedConsolidation, 0, false).expect("claimable");
        journal.record_input(&claimed.key, InputFootprint::new(["a", "b"], 1));
        journal.enqueue_planned(&unit);
        assert_eq!(journal.input_files(&unit.key), Some(2), "a planner tick must not clobber a running unit's own measurement");
    }

    #[test]
    fn sealed_work_ages_out_of_starvation_without_becoming_oldest_first() {
        let now = 400 * DAY_MICROS;
        // Age comes from the SLICE. Anything sealing within 24 h is the live
        // frontier and is class 0 regardless — these are all older than that.
        let sealed = |project: &str, hours: i64| sealed_class(project, hours, now);

        // Inside the overdue threshold recent sealed days stay newest-first.
        let recent_new = sealed("a", 30);
        let recent_old = sealed("b", 60);
        assert!(recent_new < recent_old, "among days not yet overdue the newest still leads");

        // Past it, a day is backlog and overtakes those recent days.
        let overdue = sealed("c", 10 * 24);
        assert!(overdue < recent_new, "a day overdue past the threshold overtakes newer sealed work");

        // The backlog drains from its OLD end.
        let overdue_older = sealed("d", 30 * 24);
        assert!(overdue_older < overdue, "a backlog drains oldest-first: the older overdue day leads");

        // A day-wide unit still beats a narrow one covering the SAME day, which
        // is what lets certification get the day-wide dedup unit it requires.
        let end = now - 30 * DAY_MICROS;
        let narrow = super::scheduling_class(&task("e", end - NORMAL_SLICE_MICROS, end, Operation::SealedConsolidation), now);
        assert!(overdue_older < narrow, "width breaks the tie: the day-wide unit leads its own day's slices");

        // Past the horizon a day keeps escalating rather than falling off it. The
        // horizon buys the FLAT band beneath it: every day inside the goal window
        // ties on age, so `hole`, `-width` and `benefit` decide there.
        let ancient = sealed("f", 60 * 24);
        assert!(ancient < recent_new, "past STARVATION_HORIZON_MICROS a day still escalates, it does not fall off");

        let outside_goal_window = sealed("h", 40 * 24);
        let inside_goal_window = sealed("i", 25 * 24);
        assert!(outside_goal_window < inside_goal_window, "a day outside the window is behind in the drain, not beneath it");
        // ...and inside the window age is FLAT: 25 days and 10 days tie on `starved`.
        let (_, inside_starved, ..) = inside_goal_window;
        let (_, ten_days_starved, ..) = sealed("j", 10 * 24);
        assert_eq!(inside_starved, ten_days_starved, "the goal window is one band: `hole`/`width`/`benefit` order inside it");

        let frontier = super::scheduling_class(&task("g", now - 600_000_000, now, Operation::BaseRollup), now);
        assert!(frontier < overdue_older, "class still leads: the frontier outranks even overdue sealed work");
    }

    /// Age must keep accruing rank past the horizon instead of falling off a cliff:
    /// `starved` sits ahead of `hole`/`width`/`benefit` in a strict-priority tuple,
    /// so anything it ranks last is never compared on any other term.
    #[test]
    fn age_past_the_starvation_horizon_keeps_accruing_rank() {
        let now = 800 * DAY_MICROS;
        // Day-wide, no footprint: width and benefit tie, so only age can order these.
        let aged = |project: &str, days: i64| sealed_class(project, days * 24, now);

        assert!(aged("ancient", 71) < aged("recent", 10), "a 71-day-old unit must not rank behind a 10-day-old one");
        assert!(aged("settling", 2) > aged("recent", 10), "the 3-day floor holds: work still settling does not jump the queue");

        // Monotonic past the floor: older never ranks worse than younger, and the
        // grade saturates so ancient work ties rather than fanning out forever.
        let ladder: Vec<_> = [4, 10, 31, 32, 71, 300, 400].into_iter().map(|days| aged("p", days)).collect();
        assert!(ladder.windows(2).all(|pair| pair[1] <= pair[0]), "rank must be non-increasing in age: {ladder:?}");
        // Saturation ties the GRADED term; the tuple below it still drains oldest-first.
        let (_, at_300, ..) = aged("p", 300);
        let (_, at_400, ..) = aged("p", 400);
        assert_eq!((at_300, at_400), (0, 0), "the grade saturates instead of running out of `u8`");
    }

    /// A hole must be claimed before a day that already has tier output: sealed
    /// rollup work is otherwise newest-first, which is right for FRESHNESS and
    /// wrong for the contiguity goal.
    #[test]
    fn a_hole_outranks_a_day_that_already_has_tier_output() {
        let now = 40 * DAY_MICROS;
        let at = |project: &str, day: i64| tier_unit(project, "rollup_1h", day * DAY_MICROS, DAY_MICROS, now, Operation::DerivedRollup);
        // Both SEALED and overdue, so the OLDER day leads on age alone. The hole is
        // deliberately on the NEWER day, so `fills_a_hole` must beat that ordering.
        let seed = |journal: &mut TaskJournal| {
            journal.upsert(at("recent", 35));
            journal.upsert(at("oldhole", 20));
            journal.set_base_tier_ready(HashMap::from([
                (("source".into(), "recent".into(), "rollup_1h".into(), "1970-02-05".into()), vec![(35 * DAY_MICROS, 36 * DAY_MICROS)]),
                (("source".into(), "oldhole".into(), "rollup_1h".into(), "1970-01-21".into()), vec![(20 * DAY_MICROS, 21 * DAY_MICROS)]),
            ]));
        };

        // With no hole information, the older overdue day leads on age.
        assert_eq!(claim_winner(now, Operation::DerivedRollup, seed), "oldhole");

        let winner = claim_winner(now, Operation::DerivedRollup, |journal| {
            seed(journal);
            journal.set_tier_holes(HashSet::from([("source".to_owned(), "recent".to_owned(), "rollup_1h".to_owned(), "1970-02-05".to_owned())]));
        });
        assert_eq!(winner, "recent", "a missing day must outrank an OLDER day that already has output — holes rank above backlog age");
    }

    /// A partition still holding UNTAGGED tier files is a hole, whatever else is
    /// live in it: untagged files cannot be certified, so the partition is missing
    /// coverage no matter how much output sits beside them.
    #[test]
    fn a_partition_holding_untagged_files_outranks_a_re_derive() {
        let now = 40 * DAY_MICROS;
        let at = |project: &str, day: i64| tier_unit(project, "rollup_1m", day * DAY_MICROS, DAY_MICROS, now, Operation::BaseRollup);
        // The damaged cell deliberately loses every other tie — newer day, project
        // sorts last — so only the untagged rank can put it first.
        let seed = |journal: &mut TaskJournal| {
            journal.upsert(at("aaa-clean", 20));
            journal.upsert(at("zzz-damaged", 35));
        };
        assert_eq!(claim_winner(now, Operation::BaseRollup, seed), "aaa-clean");

        let winner = claim_winner(now, Operation::BaseRollup, |journal| {
            seed(journal);
            journal.set_untagged_cells("source", "rollup_1m", [("zzz-damaged".to_owned(), "1970-02-05".to_owned())]);
        });
        assert_eq!(winner, "zzz-damaged", "a partition holding unretirable untagged files must outrank a day that is merely being re-derived");
    }

    /// Damage repair leads a missing day, which leads a re-derive. Rank alone is not
    /// enough: a repair unit targets one file's uncovered span, so `-width` would
    /// otherwise put it below every day-wide backfill hole sharing its rank.
    #[test]
    fn damage_outranks_a_missing_day_which_outranks_a_re_derive() {
        let now = 40 * DAY_MICROS;
        // The damaged unit is deliberately the NARROWEST and newest, so only the
        // rank can put it first.
        let seed = |journal: &mut TaskJournal| {
            journal.upsert(tier_unit("damaged", "rollup_1m", 35 * DAY_MICROS, 600_000_000, now, Operation::BaseRollup));
            journal.upsert(tier_unit("missing", "rollup_1m", 20 * DAY_MICROS, DAY_MICROS, now, Operation::BaseRollup));
            journal.set_tier_holes(HashSet::from([("source".to_owned(), "missing".to_owned(), "rollup_1m".to_owned(), "1970-01-21".to_owned())]));
        };

        // Sharing one rank, the day-wide hole wins on width.
        assert_eq!(claim_winner(now, Operation::BaseRollup, seed), "missing");

        let winner = claim_winner(now, Operation::BaseRollup, |journal| {
            seed(journal);
            journal.set_untagged_cells("source", "rollup_1m", [("damaged".to_owned(), "1970-02-05".to_owned())]);
        });
        assert_eq!(winner, "damaged", "a ten-minute damage repair must outrank a day-wide backfill hole");
    }

    /// Neither fusion nor subsumption may eat a damage repair: a repair unit is
    /// sized to one file's uncovered span, and the wider unit that swallows it is
    /// measured over budget by the preflight and shredded back down, so the hole
    /// ends up with no unit covering it at all.
    ///
    /// `leading_width` picks which half of the pass is exercised: a second narrow
    /// sibling makes the bucket fusible, a day-wide neighbour makes it subsumable.
    #[test_case::test_case(300_000_000, 2 ; "fusion: two narrow sealed units in one bucket are not fused")]
    #[test_case::test_case(DAY_MICROS, 1 ; "subsumption: a wider pending unit does not swallow the repair")]
    fn coarsening_leaves_damage_repairs_alone(leading_width: i64, survivors: usize) {
        let now = 40 * DAY_MICROS;
        let (_dir, mut journal) = new_journal();
        // Same bucket, two cells: the ordinary one is fair game, the damaged one
        // is not.
        for project in ["ordinary", "damaged"] {
            journal.upsert(coarsenable_unit(project, 10 * DAY_MICROS, leading_width));
            journal.upsert(coarsenable_unit(project, 10 * DAY_MICROS + 600_000_000, 300_000_000));
        }
        journal.set_untagged_cells("source", "rollup_1m", [("damaged".to_owned(), "1970-01-11".to_owned())]);
        journal.coarsen_sealed_slices(now);
        let narrow = |project: &str| journal.tasks().filter(|t| t.key.project_id == project && t.key.slice.width() == 300_000_000).count();
        assert_eq!(narrow("damaged"), survivors, "a damaged cell's repair units must survive coarsening");
        assert_eq!(narrow("ordinary"), 0, "control: an ordinary narrow sealed unit is still fused or subsumed");
    }

    /// Damage ROTATES across cells; one cell's ladder cannot monopolise it. The
    /// selection loop matches the winning rank tuple EXACTLY, so ANY width ordering
    /// makes a single unit win every claim — damage units must all TIE so
    /// `fair_cursors` can rotate across projects.
    #[test]
    fn damage_rotates_across_cells_instead_of_draining_one() {
        let now = 40 * DAY_MICROS;
        let unit = |project: &str, start: i64, width: i64| tier_unit(project, "rollup_1m", start, width, now, Operation::BaseRollup);
        let (_dir, mut journal) = new_journal();
        // A whale ladder of very narrow children, and ONE other cell holding a
        // slightly wider hole.
        for minute in 0..6 {
            journal.upsert(unit("whale", 35 * DAY_MICROS + minute * 60_000_000, 60_000_000));
        }
        journal.upsert(unit("small", 35 * DAY_MICROS, 180_000_000));
        journal.set_untagged_cells("source", "rollup_1m", [("whale".to_owned(), "1970-02-05".to_owned()), ("small".to_owned(), "1970-02-05".to_owned())]);

        let claimed: Vec<String> = (0..6).filter_map(|_| journal.claim_next(Operation::BaseRollup, now, true).map(|task| task.key.project_id)).collect();
        assert!(claimed.iter().any(|project| project == "small"), "one cell's ladder must not monopolise damage repair; claimed {claimed:?}");
    }

    /// A cell restored via `restore_untagged_cells` must rank exactly like a freshly
    /// discovered one — the repair units are durable, their damage rank is not.
    #[test]
    fn a_restored_untagged_cell_ranks_like_a_discovered_one() {
        let now = 40 * DAY_MICROS;
        let (_dir, mut journal) = new_journal();
        journal.upsert(tier_unit("zzz-damaged", "rollup_1m", 35 * DAY_MICROS, 600_000_000, now, Operation::BaseRollup));
        journal.upsert(tier_unit("aaa-clean", "rollup_1m", 20 * DAY_MICROS, DAY_MICROS, now, Operation::BaseRollup));
        // Restored from the sidecar rather than set by a recovery pass.
        journal.restore_untagged_cells([("source".to_owned(), "zzz-damaged".to_owned(), "rollup_1m".to_owned(), "1970-02-05".to_owned())]);
        assert_eq!(journal.untagged_cells().count(), 1, "the restored cell must be readable back for persisting");
        assert_eq!(
            journal.claim_next(Operation::BaseRollup, now, true).expect("claim").key.project_id,
            "zzz-damaged",
            "a cell restored from the sidecar must carry the damage rank, or a restart un-prioritises the repair"
        );
    }

    /// Damage outranks starvation: `starved` grades age and is compared BEFORE
    /// `hole_rank`, so a damaged cell whose age loses is otherwise unreachable.
    /// The damaged cell here is a SETTLING one (two days sealed, under
    /// `STARVATION_MICROS`) — the only way age can now rank a cell last.
    #[test]
    fn damage_outranks_work_inside_the_starvation_window() {
        let now = 40 * DAY_MICROS;
        let seed = |journal: &mut TaskJournal| {
            // Two days sealed: under the floor, so it loses to anything in the
            // band — and past LIVE_FRONTIER_WINDOW_MICROS, so still class 1.
            journal.upsert(tier_unit("damaged", "rollup_1m", 37 * DAY_MICROS, DAY_MICROS, now, Operation::BaseRollup));
            journal.upsert(tier_unit("recent", "rollup_1m", 30 * DAY_MICROS, DAY_MICROS, now, Operation::BaseRollup));
        };
        assert_eq!(
            claim_winner(now, Operation::BaseRollup, seed),
            "recent",
            "control: work inside the starvation window leads work still settling under the floor"
        );

        let winner = claim_winner(now, Operation::BaseRollup, |journal| {
            seed(journal);
            journal.set_untagged_cells("source", "rollup_1m", [("damaged".to_owned(), "1970-02-07".to_owned())]);
        });
        assert_eq!(winner, "damaged", "a damaged cell the age ordering ranks last must still lead, or it is unreachable");
    }

    /// Each (source, tier) owns its own slice of the untagged set:
    /// `recover_rollup_coverage` runs per source AND per tier, so a wholesale
    /// replace would leave the journal holding only whichever tier ran last.
    #[test]
    fn setting_untagged_cells_replaces_only_that_sources_tier() {
        let (_dir, mut journal) = new_journal();
        journal.set_untagged_cells("logs", "logs_1m", [("p".to_owned(), "2026-08-19".to_owned())]);
        journal.set_untagged_cells("metrics", "metrics_1m", [("p".to_owned(), "2026-08-19".to_owned())]);
        assert_eq!(journal.untagged_cells_len(), 2, "a second source must not wipe the first");
        journal.set_untagged_cells("metrics", "metrics_1m", []);
        assert_eq!(journal.untagged_cells_len(), 1, "an emptied tier clears its own cells and only those");
    }

    /// The day-keyed ready set must unblock a derived task of ANY width — a
    /// per-task flag misses, because queued work is not the width the planner
    /// assumes; a day is what the fact is actually about.
    #[test]
    fn the_base_tier_ready_set_unblocks_derived_work_of_any_width() {
        let (_dir, mut journal) = new_journal();
        const HOUR: i64 = 3_600_000_000;
        let at = |start: i64, width: i64| derived_key("p", start, width);
        journal.enqueue(at(0, HOUR), 0, 1, 0);
        journal.enqueue(at(5 * HOUR, HOUR), 0, 1, 0);
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_none(), "precondition: dependency-blocked");

        journal.set_base_tier_ready(HashMap::from([(("source".into(), "p".into(), "rollup_1h".into(), "1970-01-01".into()), vec![(0, DAY_MICROS)])]));
        assert_eq!(journal.base_tier_ready_len(), 1);
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_some(), "an hour-wide task is unblocked by a DAY-keyed fact");

        let key = at(5 * HOUR, HOUR);
        journal.invalidate(invalidation("rollup_1h", 5 * HOUR, 6 * HOUR, 0, true)).expect("invalidate one proven hour");
        assert!(journal.claim_exact(&key, DAY_MICROS, true).is_none(), "a day-level readiness hint cannot certify a newly invalidated hour");
        journal.enqueue(at(6 * HOUR, HOUR), 0, 1, 0);
        assert!(journal.claim_exact(&at(6 * HOUR, HOUR), DAY_MICROS, true).is_some(), "the adjacent clean hour keeps its proof");
        journal.enqueue(at(4 * HOUR, 3 * HOUR), 0, 1, 0);
        assert!(journal.claim_exact(&at(4 * HOUR, 3 * HOUR), DAY_MICROS, true).is_none(), "a wider unit cannot bridge the dirty hour");
        let other_tier = TaskKey { physical_table: "another_derived_tier".into(), ..at(6 * HOUR, HOUR) };
        journal.enqueue(other_tier.clone(), 0, 1, 0);
        assert!(journal.claim_exact(&other_tier, DAY_MICROS, true).is_none(), "another tier cannot borrow this proof");

        // Wholesale replacement: coverage can go backwards, and a stale "ready"
        // would derive from a tier that is no longer there.
        journal.set_base_tier_ready(HashMap::new());
        journal.retry(&key, "requeue".to_owned(), 0);
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_none(), "clearing the set re-blocks the work");
    }

    /// The proof must reach the tasks that actually exist, at their own width: a day
    /// can carry hour-wide pending tasks *and* a completed day-wide one, and a proof
    /// aimed at the day-wide key would land on the completed task, which is never claimed.
    #[test]
    fn the_proof_reaches_hour_wide_tasks_under_a_completed_day_unit() {
        let (_dir, mut journal) = new_journal();
        const HOUR: i64 = 3_600_000_000;
        let at = |start: i64, width: i64| derived_key("p", start, width);

        // A COMPLETE day-wide unit, with hour-wide work still pending underneath it.
        let day_unit = at(0, DAY_MICROS);
        journal.enqueue(day_unit.clone(), 0, 1, 0);
        journal.complete(&day_unit);
        journal.enqueue(at(0, HOUR), 0, 1, 0);
        journal.enqueue(at(HOUR, HOUR), 0, 1, 0);
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_none(), "precondition: the hour units are dependency-blocked");

        journal.set_base_tier_ready(HashMap::from([(("source".into(), "p".into(), "rollup_1h".into(), "1970-01-01".into()), vec![(0, DAY_MICROS)])]));
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_some(), "an hour unit becomes claimable");

        journal.enqueue(at(DAY_MICROS, HOUR), 0, 1, 0);
        assert!(journal.claim_exact(&at(DAY_MICROS, HOUR), 0, true).is_none(), "the following day is a different fact and stays unproven");
    }

    fn one_row_publication() -> Publication {
        Publication { source_fingerprint: 0, generation: "g".into(), rows: 1, source_rows: None, source_rows_below: None, evidence: None }
    }

    /// Late rows re-arm a built rollup slice. Over a date before today the rebuild waits out
    /// `SEALED_REBUILD_INTERVAL_MICROS` from the build, still queued; everything else runs.
    #[test_case::test_case(-DAY_MICROS, true, "", 0 => false ; "a built sealed day waits")]
    #[test_case::test_case(-DAY_MICROS, true, "", SEALED_REBUILD_INTERVAL_MICROS => true ; "and runs once the interval passes")]
    #[test_case::test_case(0, true, "", 0 => true ; "today never waits")]
    #[test_case::test_case(-DAY_MICROS, false, "", 0 => true ; "a never-built slice never waits")]
    #[test_case::test_case(-DAY_MICROS, true, "damage", 0 => true ; "a damaged cell never waits")]
    #[test_case::test_case(-DAY_MICROS, true, "hole", 0 => false ; "a late row's lost coverage still waits")]
    fn a_rebuilt_sealed_slice_waits_out_its_interval(day: i64, built: bool, mark: &str, after: i64) -> bool {
        let today = 10 * DAY_MICROS;
        let now = today + 12 * DERIVED_SLICE_MICROS;
        let built_at = now - SEALED_REBUILD_INTERVAL_MICROS / 2;
        let unit = task("p", today + day, today + day + DERIVED_SLICE_MICROS, Operation::BaseRollup);
        let (_dir, mut journal) = new_journal();
        journal.upsert(unit.clone());
        if built {
            assert!(journal.claim_next(Operation::BaseRollup, built_at, true).is_some());
            assert!(journal.publish_built(&unit.key, one_row_publication(), vec![], built_at));
        }
        let (source, project, table, date) = TaskJournal::cell_of(&unit).expect("cell");
        match mark {
            "hole" => journal.set_tier_holes(HashSet::from([(source, project, table, date)])),
            "damage" => journal.set_untagged_cells(&source, &table, [(project, date)]),
            _ => {}
        }
        journal.enqueue(unit.key.clone(), now, 1, 0);
        let claimed = journal.claim_next(Operation::BaseRollup, now + after, true).is_some();
        assert!(claimed || journal.state(&unit.key) == Some(TaskState::Pending), "a held rebuild stays queued");
        if !claimed {
            crate::support::set_micros(now + after);
            journal.publish_statistics();
            let snapshot = due_task_snapshot();
            assert_eq!(snapshot["tasks"][0]["built_micros"], built_at);
            assert_eq!(snapshot["tasks"][0]["rebuild_held_until_micros"], built_at + SEALED_REBUILD_INTERVAL_MICROS);
            assert_eq!(snapshot["tasks"][0]["eligibility_refusal"], "rebuild_held");
        }
        claimed
    }

    /// Sealed-slice fusion re-creates a built day key from the narrow units late rows mint;
    /// the replacement must keep the build stamp or it rebuilds the day at once.
    #[test]
    fn fusing_late_units_into_a_built_day_keeps_its_rebuild_interval() {
        let (day, now) = (10 * DAY_MICROS, 13 * DAY_MICROS);
        let whole = task("p", day, day + DAY_MICROS, Operation::BaseRollup);
        let (_dir, mut journal) = new_journal();
        journal.upsert(whole.clone());
        assert!(journal.claim_next(Operation::BaseRollup, now, true).is_some());
        assert!(journal.publish_built(&whole.key, one_row_publication(), vec![], now));
        for hour in [3, 15] {
            journal.upsert(task("p", day + hour * DERIVED_SLICE_MICROS, day + hour * DERIVED_SLICE_MICROS + NORMAL_SLICE_MICROS, Operation::BaseRollup));
        }
        assert!(journal.coarsen_sealed_slices(now) > 0, "the late units must fuse for this to test anything");
        assert_eq!(journal.state(&whole.key), Some(TaskState::Pending));
        assert!(journal.claim_next(Operation::BaseRollup, now + 1, true).is_none());
        assert!(journal.claim_next(Operation::BaseRollup, now + SEALED_REBUILD_INTERVAL_MICROS, true).is_some());
    }

    /// The built proof outlives a re-queue and a replacement of its key, but not a reopen
    /// the row witness cannot see; a journal written before the field loads without one.
    #[test]
    fn a_built_proof_survives_requeues_but_not_a_derived_reopen() -> anyhow::Result<()> {
        let unit = task("p", 0, DERIVED_SLICE_MICROS, Operation::DerivedRollup);
        let (dir, mut journal) = new_journal();
        journal.upsert(unit.clone());
        assert!(journal.publish_built(&unit.key, one_row_publication(), vec!["a.parquet".into()], 0));
        let proofs = |journal: &TaskJournal| journal.requeued_built("source", "table").len();
        journal.enqueue(unit.key.clone(), 1, 1, 0);
        journal.upsert(MaintenanceTask::pending(unit.key.clone(), 1, 1, 0));
        journal.checkpoint()?;
        assert_eq!(proofs(&TaskJournal::load(dir.path())?), 1, "a re-queued, replaced key keeps its proof across a reload");
        assert!(journal.complete(&unit.key) && journal.reopen_derived_over("p", "table", 0, 1) == 1);
        journal.checkpoint()?;
        assert_eq!(proofs(&TaskJournal::load(dir.path())?), 0, "and a reopen drops it for good");
        let legacy = serde_json::to_value(&unit)?;
        assert!(legacy.get("built").is_none() && serde_json::from_value::<MaintenanceTask>(legacy)?.built.is_none());
        Ok(())
    }

    /// The proof latches. The frontier re-enqueues the same key without it, and
    /// silence is not evidence that coverage stopped existing.
    #[test]
    fn a_proven_base_tier_is_not_forgotten_by_a_later_enqueue() {
        let (_dir, mut journal) = new_journal();
        let key = derived_key("p", 0, 3_600_000_000);
        journal.enqueue_with_base_tier(key.clone(), 0, 1, 0, true);
        journal.enqueue(key.clone(), 0, 1, 0);
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_some(), "a later uninformed enqueue must not clear the proof");
    }

    /// Attempts alone must not quarantine; only the worker's own verdict does. An
    /// attempt is counted before anything about cost is known, so a unit handed back
    /// for a cost-unrelated reason accumulates attempts like one that burned its deadline.
    #[test_case::test_case(TaskJournal::QUARANTINE_ATTEMPTS + 3, Some("source_not_flushed") => false ; "a dependency-shaped failure is not evidence about cost")]
    #[test_case::test_case(TaskJournal::QUARANTINE_ATTEMPTS + 3, None => false ; "no recorded reason is not evidence either")]
    #[test_case::test_case(TaskJournal::QUARANTINE_ATTEMPTS + 3, Some(TaskJournal::WORKER_FAILURE_REASON) => true ; "a unit the worker gave back, repeatedly, is quarantined")]
    #[test_case::test_case(1, Some(TaskJournal::WORKER_FAILURE_REASON) => false ; "a single worker failure is still a blip, not proof")]
    fn only_a_worker_verdict_quarantines_a_unit(attempts: u32, retry_reason: Option<&str>) -> bool {
        let mut unit = task("p", 0, MIN_SLICE_MICROS, Operation::DerivedRollup);
        unit.attempts = attempts;
        unit.retry_reason = retry_reason.map(str::to_owned);
        TaskJournal::is_quarantined(&unit)
    }

    /// A unit that has proven it cannot fit its deadline must not crowd out work that
    /// can. Neither the backoff nor `abandon_running`'s bisection bounds this: the
    /// backoff sets how OFTEN a doomed unit runs, not what it costs, and halving a
    /// slice cannot halve a per-file cost — it doubles the number of units paying it.
    #[test]
    fn a_unit_that_cannot_fit_its_deadline_does_not_crowd_out_one_that_can() {
        let (_dir, mut journal) = new_journal();
        // The doomed unit sorts FIRST on every tiebreak in `claim_next`, so a
        // scheduler blind to attempts is guaranteed to pick it.
        let key = upserted(&mut journal, task("a_doomed", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        journal.upsert(task("b_fresh", 0, MIN_SLICE_MICROS, Operation::BaseRollup));
        // `mark_running` counts an attempt like `claim_next` does, without also
        // rotating the project-fairness cursor.
        for _ in 0..TaskJournal::QUARANTINE_ATTEMPTS {
            assert!(journal.mark_running(&key));
            journal.retry(&key, TaskJournal::WORKER_FAILURE_REASON.to_owned(), 0);
        }

        assert_eq!(
            journal.claim_next(Operation::BaseRollup, 0, false).expect("fresh work is claimable").key.project_id,
            "b_fresh",
            "a proven-unfittable unit must not be claimed while ordinary work waits"
        );

        // Deprioritised, never abandoned: with a slot it still takes its turn, or a
        // partition whose rollup is genuinely expensive never gains coverage at all.
        assert_eq!(journal.claim_next(Operation::BaseRollup, 0, true).expect("quarantined work still runs").key, key);
    }

    /// Coarsening never fuses a rollup unit its priced state would split again: the
    /// widest fusion whose state fits half the pool wins, and with no prior output
    /// nothing blocks. Capacity is in hours of prior output; returns (units, minutes).
    #[test_case::test_case(None, true => (1, 24 * 60) ; "unbounded fuses the day")]
    #[test_case::test_case(Some(12), true => (4, 6 * 60) ; "a day over half the pool stops at six hours")]
    #[test_case::test_case(Some(2), true => (24, 60) ; "six hours over half the pool stops at an hour")]
    #[test_case::test_case(Some(1), true => (144, 10) ; "nothing fits so nothing fuses")]
    #[test_case::test_case(Some(1), false => (1, 24 * 60) ; "no prior output never blocks")]
    fn coarsening_never_fuses_past_half_the_state_pool(capacity_hours: Option<u64>, prior: bool) -> (usize, i64) {
        let (_dir, mut journal) = new_journal();
        let day = 3 * DAY_MICROS;
        for slot in 0..144 {
            let start = day + slot * NORMAL_SLICE_MICROS;
            journal.upsert(task("p", start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup).tap_mut(|unit| unit.estimated_decoded_bytes = 1));
        }
        let hour = 3_600_000_000;
        let published: Vec<_> = (0..24).map(|h| ((day + h * hour, day + (h + 1) * hour), 1_000)).collect();
        let price = |key: &TaskKey| prior.then(|| rollup_state_bytes(1, prior_output_rows(published.iter().copied(), key.slice), 0));
        let capacity = capacity_hours.map_or(u64::MAX, |hours| hours * rollup_state_bytes(1, Some(1_000), 0));
        journal.coarsen_sealed_slices_priced(10 * DAY_MICROS, &|_, _, _| None, (&price, capacity));
        let widths = live_widths(&journal, Operation::BaseRollup);
        assert!(widths.iter().all(|&width| width == widths[0]), "one width per case: {widths:?}");
        (widths.len(), widths[0] / MIN_SLICE_MICROS)
    }

    /// Footprint-less shred debris carries WHOLE-FILE estimates, so its sum grows
    /// with the shredding and the fit test refuses hardest where fusing is worth
    /// most. The PARTITION CEILING alone rescues it — no migration and no deletion
    /// of queued work, since fusing preserves the work where deleting would not.
    #[test]
    fn a_footprintless_shred_fuses_once_the_partition_ceiling_is_known() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let day = 3 * DAY_MICROS;

        // One-minute units, each carrying a whole-file estimate and NO footprint.
        let minutes = 600;
        for slot in 0..minutes {
            let start = day + slot * MIN_SLICE_MICROS;
            journal.upsert(task("p", start, start + MIN_SLICE_MICROS, Operation::BaseRollup).tap_mut(|unit| unit.estimated_decoded_bytes = 4_466_185_462));
        }
        let pending = |journal: &TaskJournal| live_widths(journal, Operation::BaseRollup).len();
        assert_eq!(pending(&journal), minutes as usize, "the shred is queued");

        assert_eq!(journal.coarsen_sealed_slices(now), 0, "summed whole-file estimates refuse to fuse — this is the stuck state");

        // No unit over one partition can decode more than the partition contains.
        let report = journal.coarsen_sealed_slices_capped(now, &|_project, _source, _date| Some(360 * 1024 * 1024));

        assert!(report.fused > 0, "the ceiling makes the fused unit's real cost knowable, so the day collapses: {report:?}");
        assert!(
            pending(&journal) < minutes as usize / 10,
            "600 one-minute units collapse to a handful of wide ones, not to nothing and not to 600: {} left",
            pending(&journal)
        );
        assert!(
            journal.tasks().any(|t| t.key.operation == Operation::BaseRollup && t.key.slice.width() > MIN_SLICE_MICROS),
            "the work SURVIVES as wider units — fusing preserves it where a deleting migration would not"
        );
    }

    /// The stale-estimate migration must run exactly once and free fusion: estimates
    /// predating `slice_share_of_file` measured WHOLE files, so summing a split day's
    /// children prices it at many whole days and no width can ever fit.
    #[test]
    fn clearing_stale_estimates_runs_once_and_lets_a_split_day_fuse_again() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let day = 3 * DAY_MICROS;

        // 144 children each carrying the WHOLE day's estimate.
        enqueue_run(&mut journal, "p", day, NORMAL_SLICE_MICROS, DAY_MICROS / NORMAL_SLICE_MICROS, MAX_DECODED_BYTES, Operation::BaseRollup);
        assert_eq!(journal.coarsen_sealed_slices(now), 0, "summed stale estimates must refuse to fuse — that is the bug");

        let cleared = journal.clear_stale_estimates().expect("first run migrates");
        assert_eq!(cleared, 144, "every pending unit's estimate is suspect");
        assert!(journal.clear_stale_estimates().is_none(), "the migration must not run twice");

        assert!(journal.coarsen_sealed_slices(now) > 0, "with the stale numbers gone the day must fuse");
        let widths = live_widths(&journal, Operation::BaseRollup);
        assert_eq!(widths, vec![DAY_MICROS], "one day-wide unit should remain, got {widths:?}");
    }

    /// A collapse must SURVIVE a reload: `checkpoint` appends dirty tasks to a WAL
    /// and `JournalRecord::Task` can only upsert — there is no record meaning "this
    /// task is gone" — so a pass that REMOVES tasks must `compact()`, not checkpoint.
    #[test]
    fn a_collapsed_queue_stays_collapsed_across_a_reload() {
        let dir = tempfile::tempdir().expect("temp dir");
        let day = 3 * DAY_MICROS;
        let now = 10 * DAY_MICROS;
        {
            let mut journal = TaskJournal::load(dir.path()).expect("journal");
            enqueue_run(&mut journal, "p", day, NORMAL_SLICE_MICROS, DAY_MICROS / NORMAL_SLICE_MICROS, 16, Operation::BaseRollup);
            journal.checkpoint().expect("persist the fine slices");
            assert!(journal.coarsen_sealed_slices(now) > 0, "the day must collapse");
            journal.compact().expect("a pass that REMOVES must rewrite the snapshot");
        }
        let reloaded = TaskJournal::load(dir.path()).expect("reload");
        let live = live_widths(&reloaded, Operation::BaseRollup).len();
        assert_eq!(live, 1, "the collapse must survive the reload; got {live} units back");
    }

    /// Enqueues `count` contiguous `width`-wide units from `start`, each priced at `bytes`.
    fn enqueue_run(journal: &mut TaskJournal, project: &str, start: i64, width: i64, count: i64, bytes: u64, operation: Operation) {
        for slot in 0..count {
            let at = start + slot * width;
            journal.enqueue(task(project, at, at + width, operation).key, 0, bytes, 0);
        }
    }

    /// Widths of every still-claimable unit for `operation`, in journal order.
    fn live_widths(journal: &TaskJournal, operation: Operation) -> Vec<i64> {
        journal.tasks().filter(|t| t.key.operation == operation && t.state.is_waiting()).map(|t| t.key.slice.width()).collect()
    }

    /// Widths of `project`'s pending units whose slice starts inside `day`.
    fn pending_widths(journal: &TaskJournal, project: &str, day: i64) -> Vec<i64> {
        journal
            .tasks()
            .filter(|t| {
                t.state == TaskState::Pending
                    && t.key.project_id == project
                    && t.key.slice.start_micros >= day * DAY_MICROS
                    && t.key.slice.start_micros < (day + 1) * DAY_MICROS
            })
            .map(|t| t.key.slice.width())
            .collect()
    }

    /// Claims `ticks` times, re-opening each claimed unit so every tick faces the
    /// same choice, and counts the claims matching `wanted`.
    fn claims_matching(journal: &mut TaskJournal, operation: Operation, now: i64, ticks: usize, wanted: impl Fn(&MaintenanceTask) -> bool) -> usize {
        let mut matched = 0;
        for _ in 0..ticks {
            let Some(claimed) = journal.claim_next(operation, now, true) else { continue };
            matched += usize::from(wanted(&claimed));
            journal.complete(&claimed.key);
            journal.enqueue(claimed.key.clone(), 0, 0, 0);
        }
        matched
    }

    /// Enqueues a unit stamped with the file set it reads, so fusion can price a
    /// group of children as one scan.
    fn enqueue_with_input(journal: &mut TaskJournal, key: &TaskKey, bytes: u64, input: InputFootprint) {
        journal.enqueue(key.clone(), 0, bytes, 0);
        let index = journal.task_indices[key];
        journal.snapshot.tasks[index].input = Some(input);
    }

    /// Derived hygiene work is re-derived from the file scan and never persisted;
    /// durable work (Repair, BaseRollup) always is.
    #[test]
    fn derived_hygiene_is_not_persisted_but_durable_work_is() {
        let (dir, mut journal) = new_journal();
        let day = 3 * DAY_MICROS;
        let of = |operation| task("p", day, day + DAY_MICROS, operation).key;
        for operation in [Operation::HotPacking, Operation::SealedConsolidation, Operation::Repair, Operation::BaseRollup] {
            journal.enqueue(of(operation), 0, 16, 0);
        }
        assert_eq!(journal.tasks().count(), 4, "all four exist in memory");
        journal.checkpoint().expect("persist");
        drop(journal);
        let reloaded = TaskJournal::load(dir.path()).expect("reload");
        let survived: Vec<_> = reloaded.tasks().map(|t| t.key.operation).collect();
        assert!(survived.contains(&Operation::Repair), "Repair must survive: it stages output before committing");
        assert!(survived.contains(&Operation::BaseRollup), "BaseRollup must survive");
        assert!(!survived.contains(&Operation::HotPacking), "HotPacking is re-derived from the file scan, not reloaded");
        assert!(!survived.contains(&Operation::SealedConsolidation), "SealedConsolidation is re-derived from the file scan");
        assert_eq!(survived.len(), 2, "exactly the durable operations, got {survived:?}");
    }

    /// A removal must survive a reload through `checkpoint` ALONE — without a
    /// tombstone in the WAL, replay resurrects every removed task.
    #[test]
    fn a_removal_survives_a_reload_without_compacting() {
        let (dir, mut journal) = new_journal();
        let day = 3 * DAY_MICROS;
        enqueue_run(&mut journal, "p", day, NORMAL_SLICE_MICROS, 6, 16, Operation::BaseRollup);
        journal.checkpoint().expect("persist the slices");
        let dropped = journal.retain_tasks(|t| t.key.slice.start_micros != day);
        assert_eq!(dropped, 1, "exactly one unit should have been dropped");
        journal.checkpoint().expect("persist the REMOVAL — no compact");
        drop(journal);
        let reloaded = TaskJournal::load(dir.path()).expect("reload");
        assert_eq!(reloaded.tasks().count(), 5, "the removal must survive; a tombstone-less WAL replays all 6");
        assert!(!reloaded.tasks().any(|t| t.key.slice.start_micros == day), "the removed unit specifically must be gone, not merely some unit");
    }

    /// Remove-then-recreate replays as CREATED, not as removed: `coarsen_to_width`
    /// drops a bucket's members then writes a fused unit that can reuse a dropped key.
    #[test]
    fn a_task_recreated_after_removal_survives_the_reload() {
        let (dir, mut journal) = new_journal();
        let day = 3 * DAY_MICROS;
        let key = task("p", day, day + NORMAL_SLICE_MICROS, Operation::BaseRollup).key;
        journal.enqueue(key.clone(), 0, 16, 0);
        journal.checkpoint().expect("persist");
        journal.retain_tasks(|t| t.key != key);
        journal.enqueue(key.clone(), 0, 32, 0);
        journal.checkpoint().expect("persist both the removal and the re-creation");
        drop(journal);
        let reloaded = TaskJournal::load(dir.path()).expect("reload");
        assert_eq!(reloaded.tasks().count(), 1, "the re-created task must be present exactly once");
        assert_eq!(reloaded.state(&key), Some(TaskState::Pending));
    }

    /// A fused unit inherits its members' AGE, not the moment of fusion: stamped
    /// with `now` it could never escalate past `STARVATION_MICROS`.
    #[test]
    fn a_fused_unit_inherits_the_age_of_the_work_it_replaces() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let day = 3 * DAY_MICROS;
        // Members created five days ago, in milliseconds.
        let old_ms = u64::try_from((now - 5 * DAY_MICROS).div_euclid(1_000)).expect("positive");

        for slot in 0..(DAY_MICROS / NORMAL_SLICE_MICROS) {
            let start = day + slot * NORMAL_SLICE_MICROS;
            journal.enqueue(task("p", start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup).key, 0, 16, old_ms + u64::try_from(slot).unwrap_or(0));
        }
        assert!(journal.coarsen_sealed_slices(now) > 0, "the day must fuse");

        let fused: Vec<_> = journal.tasks().filter(|t| t.key.operation == Operation::BaseRollup && t.state.is_waiting()).collect();
        assert_eq!(fused.len(), 1, "one day-wide unit should remain");
        assert_eq!(
            fused[0].created_unix_ms, old_ms,
            "the fused unit must carry the OLDEST member's age; stamped with `now` it can never escalate past STARVATION_MICROS"
        );
    }

    /// A day-wide unit must SUBSUME the ten-minute units inside it; `coarsen_to_width`
    /// alone refuses a bucket already covered and so converges to nothing.
    #[test]
    fn a_pending_day_unit_subsumes_the_ten_minute_units_inside_it() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let day = 3 * DAY_MICROS;

        enqueue_run(&mut journal, "p", day, NORMAL_SLICE_MICROS, DAY_MICROS / NORMAL_SLICE_MICROS, 16, Operation::BaseRollup);
        journal.enqueue(task("p", day, day + DAY_MICROS, Operation::BaseRollup).key, 0, 16, 0);
        assert_eq!(journal.tasks().filter(|t| t.key.operation == Operation::BaseRollup).count(), 145, "144 slices plus the day unit");

        journal.coarsen_sealed_slices(now);

        let live = live_widths(&journal, Operation::BaseRollup);
        assert_eq!(live, vec![DAY_MICROS], "the day unit must absorb all 144 slices, leaving one unit for the cell; got {live:?}");
    }

    /// A day unit that is not itself queued work subsumes nothing: a SUPERSEDED one
    /// would delete the children the split just created, leaving the cell with no
    /// queued work at all, and a COMPLETE one would silently lose the rebuild a
    /// narrower later invalidation asks for.
    #[test_case::test_case(true ; "a superseded day unit does not subsume the children that replaced it")]
    #[test_case::test_case(false ; "a complete day unit does not subsume a later invalidation")]
    fn a_non_pending_day_unit_does_not_subsume_the_work_under_it(superseded: bool) {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let day = 3 * DAY_MICROS;

        let parent = task("p", day, day + DAY_MICROS, Operation::BaseRollup).key;
        journal.enqueue(parent.clone(), 0, if superseded { 0 } else { 16 }, 0);
        let expected = if superseded {
            journal.split_time_task(&parent, MAX_DECODED_BYTES.saturating_add(1), None, &[]);
            TaskState::Superseded
        } else {
            journal.complete(&parent);
            let start = day + 5 * NORMAL_SLICE_MICROS;
            journal.enqueue(task("p", start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup).key, 0, 16, 0);
            TaskState::Complete
        };
        assert_eq!(journal.state(&parent), Some(expected), "the parent must be in that state for this to prove anything");
        let children = journal.tasks().filter(|t| t.state == TaskState::Pending && t.key.operation == Operation::BaseRollup).count();
        assert!(children > 0, "precondition: narrow pending work exists under the parent");

        journal.coarsen_sealed_slices(now);

        assert!(
            journal.tasks().any(|t| t.state.is_waiting() && t.key.operation == Operation::BaseRollup),
            "the work under a parent that is not queued work must survive"
        );
    }

    /// A sealed day too big to scan as one unit lands at a narrower width, not back
    /// at ten minutes: on an uncompacted partition every file spans the whole day,
    /// so a ten-minute slice reads exactly the files a day unit would.
    #[test]
    fn a_day_over_the_decode_budget_lands_at_a_narrower_width_not_at_ten_minutes() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;

        // One sealed day of ten-minute slices whose summed estimate busts the
        // day budget but leaves each six-hour quarter comfortably inside it.
        let per_slice = MAX_DECODED_BYTES / 96;
        enqueue_run(&mut journal, "p", 3 * DAY_MICROS, NORMAL_SLICE_MICROS, DAY_MICROS / NORMAL_SLICE_MICROS, per_slice, Operation::BaseRollup);
        let minted = journal.tasks().filter(|t| t.key.operation == Operation::BaseRollup).count();
        assert_eq!(minted, 144, "the live path mints one unit per ten-minute slice");

        journal.coarsen_sealed_slices(now);

        let widths = pending_widths(&journal, "p", 3);
        assert_eq!(widths.len(), 4, "a day over budget must fuse into its four six-hour quarters, got {widths:?}");
        assert!(widths.iter().all(|width| *width == 6 * 60 * 60 * 1_000_000), "expected six-hour units, got {widths:?}");
    }

    /// A sealed day's ten-minute leftovers collapse into one day unit — but never
    /// one that would undo a split, which would loop split/coarsen forever.
    #[test]
    fn a_sealed_days_fine_slices_collapse_but_never_undo_a_split() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;

        // Day 3: ten-minute leftovers, nothing coarse above them.
        enqueue_run(&mut journal, "p", 3 * DAY_MICROS, NORMAL_SLICE_MICROS, 6, 10, Operation::BaseRollup);
        // Day 5: same, but its day unit was already split into these children.
        enqueue_run(&mut journal, "p", 5 * DAY_MICROS, NORMAL_SLICE_MICROS, 6, 10, Operation::BaseRollup);
        let parent = task("p", 5 * DAY_MICROS, 6 * DAY_MICROS, Operation::BaseRollup).key;
        journal.enqueue(parent.clone(), 0, 0, 0);
        journal.split_time_task(&parent, MAX_DECODED_BYTES.saturating_add(1), None, &[]);
        assert_eq!(journal.state(&parent), Some(TaskState::Superseded), "the parent must be superseded for the guard to be exercised");

        let collapsed = journal.coarsen_sealed_slices(now);
        assert!(collapsed >= 6, "day 3's leftovers must collapse, got {collapsed}");

        let day_five = pending_widths(&journal, "p", 5);
        assert_eq!(pending_widths(&journal, "p", 3), vec![DAY_MICROS], "day 3 is now exactly one day-sized unit");
        assert!(day_five.iter().all(|w| *w < DAY_MICROS), "day 5 already had a day unit that was SPLIT; recreating it would loop forever, got {day_five:?}");
    }

    /// `attempts >= 2` quarantines a unit and floors its backoff at the operation
    /// deadline; the one-shot migration clears that for the repair queue only.
    #[test]
    fn the_repair_migration_unquarantines_the_queue_it_is_for() {
        let (_dir, mut journal) = new_journal();
        let wedged = task("p", 0, DAY_MICROS, Operation::Repair).tap_mut(|unit| {
            unit.attempts = 100;
            unit.state = TaskState::Retry;
            unit.retry_reason = Some("worker_error".to_owned());
            unit.deadline_micros = i64::MAX;
        });
        let repair = upserted(&mut journal, wedged);
        // A neighbour that the migration must not touch.
        let untouched = upserted(&mut journal, task("p", 0, DAY_MICROS, Operation::Dedup).tap_mut(|unit| unit.attempts = 7));

        assert_eq!(journal.reset_repair_attempts(), Some(1), "one repair unit reset");
        let after = journal.tasks().find(|candidate| candidate.key == repair).expect("still queued");
        assert_eq!(after.attempts, 0, "quarantine is keyed on attempts");
        assert_eq!(after.deadline_micros, 0, "and the stamped backoff floor must go with it");
        assert_eq!(journal.attempts(&untouched), 7, "other operations keep their history");
        assert_eq!(journal.reset_repair_attempts(), None, "the migration must not run twice");

        // A journal with no repair queue must not spend the cursor, or a boot
        // that precedes the queue consumes the one shot.
        let (_empty, mut fresh) = new_journal();
        assert_eq!(fresh.reset_repair_attempts(), None, "nothing to forgive, nothing spent");
        fresh.upsert(task("p", 0, DAY_MICROS, Operation::Repair));
        assert_eq!(fresh.reset_repair_attempts(), Some(1), "and the cursor is still available when the queue arrives");
    }

    /// A busy pool admits only small work, so an oversized unit is never admitted
    /// into a position where it would have to be killed — but the ceiling is only
    /// meaningful if it still admits the sizes the splitter actually produces.
    #[test]
    fn the_admission_ceiling_shrinks_as_the_pool_fills() {
        const CAPACITY: u64 = MAX_DECODED_BYTES * 16;
        let ceiling = |free| super::occupancy_scaled_ceiling(free, CAPACITY);
        assert_eq!(ceiling(CAPACITY), MAX_DECODED_BYTES, "an idle pool admits the largest unit");
        assert!(ceiling(CAPACITY / 4) < MAX_DECODED_BYTES, "a three-quarters-full pool admits less");
        assert!(
            ceiling(CAPACITY / 4) >= MAX_DECODED_BYTES / 16,
            "and still admit a small one: a hygiene-sized unit must fit under the ceiling of a busy pool, or the fleet hot-loops on admission"
        );
        assert!(ceiling(0) >= MAX_DECODED_BYTES / 16, "but a full pool must still admit the small hygiene bins, or file counts run away");
        assert!(ceiling(CAPACITY / 2) > ceiling(CAPACITY / 4), "and the ceiling must be monotone in free space");
        // One single unit reserved — the least busy a working pool can be.
        let one_reserved = ceiling(CAPACITY - MAX_DECODED_BYTES);
        assert!(
            one_reserved >= MAX_DECODED_BYTES,
            "a pool with ONE unit reserved refused a max-sized request (ceiling {one_reserved} < {MAX_DECODED_BYTES}); \
             every unit the splitter produces is priced at exactly that, so they can only ever run on a perfectly empty pool"
        );
    }

    /// Fusion must not refuse a group priced against its PARTITION just because
    /// the partition is bigger than one unit's decode budget: the members do not
    /// avoid that cost by staying apart, they each pay it.
    #[test]
    fn a_partition_priced_group_fuses_even_when_the_partition_is_large() {
        // A day shredded into ten-minute slices, each modelled at a fraction of
        // a partition that is far bigger than MAX_DECODED_BYTES.
        let shredded_day = |operation| {
            let (dir, mut journal) = new_journal();
            enqueue_run(&mut journal, "p", DAY_MICROS, NORMAL_SLICE_MICROS, 24, MAX_DECODED_BYTES / 2, operation);
            (dir, journal)
        };
        let (_dir, mut journal) = shredded_day(Operation::Dedup);
        let big_partition = MAX_DECODED_BYTES * 20;

        // The exemption is dedup's alone until the rollup runner honours `hash_shard`.
        let (_rollup_dir, mut rollup) = shredded_day(Operation::BaseRollup);
        assert_eq!(rollup.coarsen_sealed_slices_capped(10 * DAY_MICROS, &|_, _, _| Some(big_partition)).fused, 0, "rollup keeps the old rule");

        // Without storage access the old rule stands — the price is a sum over
        // files that might not overlap.
        let (_blind_dir, mut blind) = shredded_day(Operation::Dedup);
        assert_eq!(blind.coarsen_sealed_slices_capped(10 * DAY_MICROS, &|_, _, _| None).fused, 0, "a sum over unknown files must still be refused");

        let report = journal.coarsen_sealed_slices_capped(10 * DAY_MICROS, &|_, _, _| Some(big_partition));
        assert!(report.fused > 0, "a group known to share one partition must fuse: {report:?}");
        assert_eq!(report.over_budget, 0, "and must not be counted against the decode budget it cannot honour");
    }

    /// Bisecting a dedup unit below the width where it stops shedding FILES
    /// manufactures slivers that each pay the same whole-partition scan.
    #[test]
    fn a_dedup_unit_shards_by_key_instead_of_slivering_time() {
        let over_budget = MAX_DECODED_BYTES * 4;
        let ten_minutes = task("p", 0, NORMAL_SLICE_MICROS, Operation::Dedup);
        let children = byte_bounded_units(&ten_minutes, over_budget);
        assert!(children.iter().all(|child| child.hash_shards > 1), "at the floor, dedup sheds work by KEY, not by halving time again");
        assert!(children.iter().all(|child| child.key.slice.width() == NORMAL_SLICE_MICROS), "and the slice must not narrow further");

        // Above the floor it still bisects — the floor is a floor, not a ban.
        let hour = task("p", 0, 60 * 60 * 1_000_000, Operation::Dedup);
        let halves = byte_bounded_units(&hour, over_budget);
        assert_eq!(halves.len(), 2, "an hour-wide unit still halves");
        assert!(halves.iter().all(|child| child.hash_shards <= 1));

        // Other operations keep the old floor: their cost model is different.
        let rollup = task("p", 0, NORMAL_SLICE_MICROS, Operation::BaseRollup);
        assert_eq!(byte_bounded_units(&rollup, over_budget).len(), 2, "only dedup's cost is partition-scoped");
    }

    /// Every operation shares the fleet deadline except Repair, whose ORDER BY
    /// blocks on a whole file.
    #[test]
    fn only_repair_gets_a_window_longer_than_the_fleet_default() {
        for operation in [Operation::Dedup, Operation::HotPacking, Operation::SealedConsolidation, Operation::BaseRollup, Operation::DerivedRollup] {
            assert_eq!(operation_deadline_secs(operation), 15 * 60, "{operation:?} shares the fleet default");
        }
        assert_eq!(operation_deadline_secs(Operation::Repair), 60 * 60, "repair alone is longer: ORDER BY is blocking on a whole file");
        assert!(operation_deadline_secs(Operation::Repair) <= MAX_OPERATION_DEADLINE_SECS);
    }

    /// A Repair unit rewrites ONE whole file, so halving its slice halves nothing:
    /// `coordinator_compaction_files` still hands every child the same `take(1)`.
    #[test]
    fn a_repair_unit_is_never_bisected_because_its_cost_is_a_whole_file() {
        let (_dir, mut journal) = new_journal();
        let repair = task("p", DAY_MICROS, DAY_MICROS + DAY_MICROS, Operation::Repair).key;
        journal.enqueue(repair.clone(), 0, MAX_DECODED_BYTES, 0);
        let before = journal.snapshot.tasks.len();

        // Day-wide, and measured far over budget: every condition a split needs.
        assert!(!journal.split_time_task(&repair, MAX_DECODED_BYTES * 8, None, &[]), "repair must decline to split");
        assert_eq!(journal.snapshot.tasks.len(), before, "a declined split must mint no children");
        assert_eq!(journal.state(&repair), Some(TaskState::Pending), "and must not supersede the parent");
    }

    /// The planner re-derives a hygiene cell's debt every tick; re-queueing it must not
    /// erase the backoff the last attempt earned, or a refused rewrite re-stages every
    /// tick. A rollup re-mint is new data and still pulls the unit forward.
    #[test_case::test_case(Operation::SealedConsolidation => 600 ; "a hygiene retry keeps its backoff")]
    #[test_case::test_case(Operation::Repair => 600 ; "a repair retry keeps its backoff")]
    #[test_case::test_case(Operation::BaseRollup => 0 ; "a rollup re-mint is pulled forward")]
    fn a_planner_tick_keeps_a_hygiene_retry_backoff(operation: Operation) -> i64 {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let key = running_unit(&mut journal, task("p", DAY_MICROS, 2 * DAY_MICROS, operation), 1);
        journal.retry(&key, "compaction_debt_remaining".to_owned(), now + 600_000_000);
        journal.enqueue(key.clone(), now, 1, 0);
        (requeued_deadline(&journal, &key) - now) / 1_000_000
    }

    #[test_case::test_case(Operation::Dedup, "worker_error")]
    #[test_case::test_case(Operation::BaseRollup, "schema_error")]
    #[test_case::test_case(Operation::DerivedRollup, "source_not_flushed")]
    fn coarsening_preserves_retry_state(operation: Operation, reason: &str) {
        let now = 10 * DAY_MICROS;
        for deadline in [now - 1, now + 60_000_000] {
            let (dir, mut journal) = new_journal();
            // A derived unit is minted in whole hours.
            let width = if operation == Operation::DerivedRollup { DERIVED_SLICE_MICROS } else { NORMAL_SLICE_MICROS };
            let retry = task("p", DAY_MICROS, DAY_MICROS + width, operation).key;
            let neighbour = task("p", DAY_MICROS + width, DAY_MICROS + 2 * width, operation).key;
            let other = task("q", DAY_MICROS, DAY_MICROS + width, operation).key;
            for key in [&retry, &neighbour, &other] {
                journal.enqueue(key.clone(), 0, 1, 0);
            }
            assert!(journal.mark_running(&retry));
            journal.retry(&retry, reason.to_owned(), deadline);
            journal.coarsen_sealed_slices(now);
            journal.checkpoint().expect("checkpoint");
            let retry_state = |journal: &TaskJournal, why: &str| {
                let retained = journal.tasks().find(|t| t.key == retry).expect(why);
                (retained.state, retained.attempts, retained.deadline_micros, retained.retry_reason.clone())
            };
            let expected = (TaskState::Retry, 1, deadline, Some(reason.to_owned()));
            let loaded = TaskJournal::load(dir.path()).expect("reload");
            assert_eq!(retry_state(&loaded, "coarsening must retain the retry"), expected);
            assert!(loaded.tasks().any(|t| t.key.project_id == "q" && t.key.slice.width() > width), "unrelated pending work still coarsens");
            assert!(
                !loaded.tasks().any(|t| t.key.project_id == "p"
                    && t.key != retry
                    && t.key.slice.start_micros <= retry.slice.start_micros
                    && t.key.slice.end_micros >= retry.slice.end_micros),
                "coarsening must not bypass the retry through a covering parent"
            );
            // A wider unit queued independently must not erase the retry either.
            let parent = task("p", DAY_MICROS, 2 * DAY_MICROS, operation).key;
            journal.enqueue(parent, 0, 1, 0);
            journal.coarsen_sealed_slices(now);
            assert_eq!(retry_state(&journal, "subsumption must retain the retry"), expected);
        }
    }

    /// Coarsening must not build a day unit that cannot finish: a day over the
    /// decode budget publishes nothing and times out repeatedly, which is strictly
    /// worse than the slices it replaced.
    #[test]
    fn coarsening_skips_a_day_that_would_not_fit_the_decode_budget() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;

        // Day 1: six slices whose combined estimate fits comfortably. Must fuse.
        enqueue_run(&mut journal, "p", DAY_MICROS, NORMAL_SLICE_MICROS, 6, MAX_DECODED_BYTES / 12, Operation::BaseRollup);
        // Day 4: six slices that together blow the budget. Must stay as slices.
        enqueue_run(&mut journal, "q", 4 * DAY_MICROS, NORMAL_SLICE_MICROS, 6, MAX_DECODED_BYTES / 2, Operation::BaseRollup);

        journal.coarsen_sealed_slices(now);

        let over_budget = pending_widths(&journal, "q", 4);
        assert_eq!(pending_widths(&journal, "p", 1), vec![DAY_MICROS], "a day that fits must fuse into one unit");
        assert_eq!(over_budget.len(), 6, "a day over budget must keep its slices — they finish, a too-big day unit never does");
        assert!(over_budget.iter().all(|w| *w < DAY_MICROS));
    }

    /// A day shredded to the one-minute floor must collapse. Each child's estimate
    /// is honest (one row group IS the file), but summing 1,440 children that read
    /// the SAME files charges one scan 1,440 times and refuses every width.
    /// [`InputFootprint`] is what lets fusion charge that file set once.
    #[test]
    fn a_day_shredded_to_the_minute_floor_collapses() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let footprint = InputFootprint::new((0..35).map(|n| format!("part-{n}.parquet")), MAX_DECODED_BYTES / 2);
        // A split stamps its children with what the PARENT read. Exercised on a
        // different day so the halves it leaves cannot subsume the shred below,
        // which would collapse it by covering rather than by fusion.
        let parent = task("p", 3 * DAY_MICROS, 4 * DAY_MICROS, Operation::BaseRollup).key;
        journal.enqueue(parent.clone(), 0, 0, 0);
        assert!(journal.split_time_task(&parent, 391 * 1024 * 1024 * 1024, Some(footprint), &[]));
        assert!(journal.tasks().filter(|t| t.state == TaskState::Pending).all(|t| t.input == Some(footprint)), "children inherit what they read");

        // 1,440 contiguous one-minute units over the same file set, nothing wider.
        for minute in 0..1_440 {
            let start = DAY_MICROS + minute * MIN_SLICE_MICROS;
            let key = task("p", start, start + MIN_SLICE_MICROS, Operation::BaseRollup).key;
            enqueue_with_input(&mut journal, &key, 282 * 1024 * 1024, footprint);
        }
        let shredded = |journal: &TaskJournal| pending_widths(journal, "p", 1).len();
        assert!(shredded(&journal) > 1_000, "precondition: the day is shredded to the floor");

        // One pass is enough because every child names the same file set.
        journal.coarsen_sealed_slices(now);
        assert!(shredded(&journal) <= 24, "a contiguous shredded day must collapse; {} units remain", shredded(&journal));
    }

    /// Fusion charges a file set once, and only when the members agree it IS
    /// one set. Two children over different files still sum — a fused unit
    /// would read both, and under-pricing that is how a split/fuse loop starts.
    #[test]
    fn fusion_charges_a_shared_file_set_once_and_disjoint_sets_twice() {
        let now = 10 * DAY_MICROS;
        let half = MAX_DECODED_BYTES / 2 + 1;
        let fuse = |footprints: [InputFootprint; 2]| {
            let (_dir, mut journal) = new_journal();
            for (slot, footprint) in footprints.into_iter().enumerate() {
                let slot = i64::try_from(slot).unwrap_or(0);
                let start = DAY_MICROS + slot * NORMAL_SLICE_MICROS;
                let key = task("p", start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup).key;
                enqueue_with_input(&mut journal, &key, half, footprint);
            }
            journal.coarsen_sealed_slices_reporting(now)
        };
        let shared = InputFootprint::new(["a.parquet", "b.parquet"], half);
        // Order-independent: a snapshot lists files in no fixed order, and two
        // units over the same partition must still recognise each other.
        assert_eq!(shared, InputFootprint::new(["b.parquet", "a.parquet"], half));
        assert_eq!(fuse([shared, shared]).fused, 2, "same files, one scan, one charge");
        let disjoint = fuse([shared, InputFootprint::new(["c.parquet"], half)]);
        assert_eq!((disjoint.fused, disjoint.over_budget > 0), (0, true), "different files must still sum");
    }

    /// A shredded day fuses in one pass once its summed estimate is capped by the
    /// real partition size — the sum counts the same files once per child.
    #[test]
    fn a_shredded_day_collapses_once_the_estimate_is_capped_by_its_partition() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        let prod_estimate = 282_280_533u64; // one 60-second slice, whole-file accounting
        enqueue_run(&mut journal, "p", DAY_MICROS, MIN_SLICE_MICROS, 1_440, prod_estimate, Operation::BaseRollup);
        let partition = 386_547_056u64; // 35 files, 0.36 GB — what the day actually holds
        let report = journal.coarsen_sealed_slices_capped(now, &|_, _, _| Some(partition));
        let remaining = pending_widths(&journal, "p", 1).len();
        assert!(
            remaining < 1440,
            "the shredded day must collapse once its estimate is bounded by the partition; {remaining} remain (fused={} over_budget={})",
            report.fused,
            report.over_budget
        );
        assert_eq!(remaining, 1, "and it should land as ONE day-wide unit, got {remaining}");
    }

    /// The partition cap only removes double-counting: a partition whose REAL size is
    /// over budget still cannot be scanned in one unit, so the day keeps its slices.
    #[test]
    fn the_partition_ceiling_does_not_fuse_a_genuinely_oversized_day() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;
        enqueue_run(&mut journal, "p", DAY_MICROS, NORMAL_SLICE_MICROS, 6, MAX_DECODED_BYTES / 2, Operation::BaseRollup);
        // The partition really is 4 GB; the sum was not double-counting here.
        journal.coarsen_sealed_slices_capped(now, &|_, _, _| Some(4 * 1024 * 1024 * 1024));
        let widths = pending_widths(&journal, "p", 1);
        assert_eq!(widths.len(), 6, "a genuinely oversized day must keep its slices, got {widths:?}");
        assert!(widths.iter().all(|w| *w < DAY_MICROS));
    }

    /// Removing a rollup spec must retire its queued work and touch nothing else;
    /// every `_v2` -> `_v3` rename otherwise leaves claimable no-op residue.
    #[test]
    fn removing_a_spec_retires_its_queued_work_and_nothing_else() -> anyhow::Result<()> {
        let (dir, mut journal) = new_journal();
        let tiered = |table: &str, slot: i64, operation| task_in(table, "p", slot * DAY_MICROS, (slot + 1) * DAY_MICROS, operation).key;
        let gone = tiered("src_rollup_dead_1h_v1", 1, Operation::DerivedRollup);
        let live = tiered("src_rollup_live_1m_v3", 2, Operation::BaseRollup);
        let raw = tiered("src", 3, Operation::Dedup);
        let done = tiered("src_rollup_dead_1h_v1", 4, Operation::DerivedRollup);
        for key in [&gone, &live, &raw, &done] {
            journal.enqueue(key.clone(), 0, 1, 0);
        }
        journal.complete(&done);
        journal.checkpoint()?;
        // A durable pause of the dropped tier, as a boot replays it from the WAL.
        let paused = serde_json::to_string(&JournalRecord::RollupPolicy { table: "src_rollup_dead_1h_v1".into(), policy: RollupBuildPolicy::Paused })?;
        fs::write(&journal.wal_path, format!("{}{paused}\n", String::from_utf8(fs::read(&journal.wal_path)?)?))?;
        let mut journal = TaskJournal::load(dir.path())?;

        let declared: HashSet<String> = ["src_rollup_live_1m_v3".to_owned()].into_iter().collect();
        assert_eq!(journal.retire_undeclared_tiers(&declared), 2, "exactly the undeclared tier's live work and its pause");
        journal.compact()?;
        assert!(TaskJournal::load(dir.path())?.snapshot.rollup_policies.is_empty(), "the dropped tier's pause is gone for good");
        assert_eq!(journal.state(&gone), None, "the undeclared tier's queued unit is gone");
        assert_eq!(journal.state(&live), Some(TaskState::Pending), "a declared tier is untouched");
        assert_eq!(journal.state(&raw), Some(TaskState::Pending), "a non-tier table is never considered");
        assert_eq!(journal.state(&done), Some(TaskState::Complete), "history is untouched");

        // An empty declared set is what an unloaded registry looks like, and it
        // must retire NOTHING — otherwise a startup ordering change silently
        // deletes the whole queue.
        assert_eq!(journal.retire_undeclared_tiers(&HashSet::new()), 0, "an empty registry must never retire anything");
        assert_eq!(journal.state(&live), Some(TaskState::Pending));
        Ok(())
    }

    /// The damage repair's cursor is a consumed-PREFIX index, per source, monotonic,
    /// and it survives a restart.
    #[test]
    fn the_damage_repair_cursor_is_a_per_source_prefix_that_survives_a_reload() {
        const DAMAGE: &str = TaskJournal::DAMAGE_REPAIR_MIGRATION;
        let (dir, mut journal) = new_journal();
        assert_eq!(journal.repair_cursor(DAMAGE, "otel_logs_and_spans"), 0, "an unconsumed list starts at the beginning");
        journal.advance_repair_cursor(DAMAGE, "otel_logs_and_spans", 24).expect("advance");
        assert_eq!(journal.repair_cursor(DAMAGE, "otel_metrics"), 0, "a different source is consumed independently");
        // Monotonic: `SourceCursor` replay folds with `max()`, and a pass
        // that resolved less than an earlier one must never rewind the list.
        journal.advance_repair_cursor(DAMAGE, "otel_logs_and_spans", 3).expect("advance");
        assert_eq!(journal.repair_cursor(DAMAGE, "otel_logs_and_spans"), 24);
        drop(journal);
        let reloaded = TaskJournal::load(dir.path()).expect("reload");
        assert_eq!(reloaded.repair_cursor(DAMAGE, "otel_logs_and_spans"), 24, "a restart resumes at the prefix, it does not start over");
    }

    /// A COMPLETE day unit must not block coarsening, or the queue fills with
    /// sub-day slices that can never collapse — while a SUPERSEDED one must block
    /// it, or the split is undone and the two fight forever.
    #[test]
    fn a_completed_day_unit_does_not_block_coarsening_but_a_superseded_one_does() {
        let (_dir, mut journal) = new_journal();
        let now = 10 * DAY_MICROS;

        // Day 2: a day unit that already ran to completion, plus fresh slices
        // minted by a later invalidation. These MUST collapse.
        let done = task("p", 2 * DAY_MICROS, 3 * DAY_MICROS, Operation::BaseRollup).key;
        journal.enqueue(done.clone(), 0, 0, 0);
        journal.complete(&done);
        assert_eq!(journal.state(&done), Some(TaskState::Complete), "precondition");
        enqueue_run(&mut journal, "p", 2 * DAY_MICROS, NORMAL_SLICE_MICROS, 6, 10, Operation::BaseRollup);

        // Day 6: a day unit SPLIT because it was too big. Its children must NOT
        // collapse, or the split is undone and the two fight forever.
        let parent = task("p", 6 * DAY_MICROS, 7 * DAY_MICROS, Operation::BaseRollup).key;
        journal.enqueue(parent.clone(), 0, 0, 0);
        journal.split_time_task(&parent, MAX_DECODED_BYTES.saturating_add(1), None, &[]);
        assert_eq!(journal.state(&parent), Some(TaskState::Superseded), "precondition");

        journal.coarsen_sealed_slices(now);

        assert_eq!(pending_widths(&journal, "p", 2), vec![DAY_MICROS], "a completed day must re-coarsen to one day unit, not stay as slices");
        assert!(pending_widths(&journal, "p", 6).iter().all(|w| *w < DAY_MICROS), "a SPLIT day's children must stay split — recoarsening them loops forever");
    }

    /// The sealed reservation yields while the frontier is behind (frontier lag is a
    /// per-query cost), and returns on its own once it is not — but never to zero.
    #[test]
    fn the_sealed_reservation_yields_while_the_frontier_is_behind() {
        let now = 10 * DAY_MICROS;
        let claims = |lag: u64| {
            let (_dir, mut journal) = new_journal();
            // One frontier slice (ends at `now`) and one sealed day, both eligible.
            let frontier = task("p", now - 600_000_000, now, Operation::BaseRollup).key.clone();
            let sealed = task("p", now - 5 * DAY_MICROS, now - 4 * DAY_MICROS, Operation::BaseRollup).key.clone();
            journal.enqueue(frontier, 0, 0, 0);
            journal.enqueue(sealed, 0, 0, 0);
            journal.frontier_lag_secs.store(lag, std::sync::atomic::Ordering::Relaxed);
            claims_matching(&mut journal, Operation::BaseRollup, now, 8, |claimed| !is_live_frontier(claimed.key.slice, now))
        };

        assert!(claims(0) > 0, "a keeping-up frontier must still leave sealed work its reserved share");
        assert!(
            claims(FRONTIER_LAG_BUDGET_SECS + 1) < claims(0),
            "past the lag budget the frontier must take a bigger share, because a frontier that never finishes today \
             guarantees tomorrow's yesterday is holed and coverage can never reach thirty contiguous days"
        );
        assert!(
            claims(FRONTIER_LAG_BUDGET_SECS + 1) > 0,
            "but sealed must keep SOME share: withdrawing it entirely stops the backfill that builds 30d coverage"
        );
    }

    /// Work INSIDE the horizon must keep a share against work past it: `starved`
    /// improves every day past `STARVATION_HORIZON_MICROS`, so an ancient unit
    /// otherwise wins every tick. The unit here is 20 days sealed on purpose —
    /// `window_turn` already covers the last 14, so a younger one proves nothing.
    #[test]
    fn work_inside_the_horizon_keeps_a_share_against_work_past_it() {
        let now = 100 * DAY_MICROS;
        let (_dir, mut journal) = new_journal();
        // Ancient: 60 days sealed, so `starved` has gained ~29 steps.
        let ancient = task("p", now - 61 * DAY_MICROS, now - 60 * DAY_MICROS, Operation::Dedup).key.clone();
        // 20 days sealed: past the 14-day query window and inside the horizon —
        // the band with no reservation of its own.
        let inside = task("p", now - 21 * DAY_MICROS, now - 20 * DAY_MICROS, Operation::Dedup).key.clone();
        journal.enqueue(ancient.clone(), 0, 0, 0);
        journal.enqueue(inside.clone(), 0, 0, 0);

        // Every claim is re-opened, so the ancient unit is always available to win again.
        let inside_claims = claims_matching(&mut journal, Operation::Dedup, now, 16, |claimed| claimed.key == inside);
        assert!(
            inside_claims > 0,
            "a unit inside the horizon must get a claim; without a reserved turn the past-horizon unit wins every tick \
             and the band holding most of the queue's bytes never moves"
        );
    }

    /// Among sealed work, a day-sized unit outranks yesterday's ten-minute leftovers
    /// even though those are newer: day units come from the backfill planner and are
    /// the only kind that advances the rollup horizon.
    #[test]
    fn sealed_backfill_units_outrank_yesterdays_fine_slices() {
        let (_dir, mut journal) = new_journal();
        // "Now" well past both, so everything is sealed rather than frontier.
        let now = 10 * DAY_MICROS;

        // Yesterday's fine-grained leftovers: newer, and far more numerous.
        enqueue_run(&mut journal, "p", 8 * DAY_MICROS, NORMAL_SLICE_MICROS, 12, 0, Operation::BaseRollup);
        // An older day, queued whole by the backfill planner.
        let coarse = task("p", 3 * DAY_MICROS, 4 * DAY_MICROS, Operation::BaseRollup);
        journal.enqueue(coarse.key.clone(), 0, 0, 0);

        let claimed = journal.claim_next(Operation::BaseRollup, now, true).expect("a sealed task is claimable");
        assert_eq!(
            claimed.key.slice.width(),
            DAY_MICROS,
            "the horizon-advancing day unit must be claimed before yesterday's ten-minute slices; got a {}s slice starting {}",
            claimed.key.slice.width() / 1_000_000,
            claimed.key.slice.start_micros / DAY_MICROS
        );
    }

    /// Classification is string-based because the DataFusion error arrives
    /// type-erased through delta-rs/anyhow; these strings are the contract. A slice
    /// must not shrink over a fault that has nothing to do with size, and a busy
    /// pool is not an oversized unit: splitting on a transient refusal multiplies
    /// the queue into shards that are each refused in turn.
    #[test_case::test_case("resource_admission" => true ; "a static over-budget estimate still splits")]
    #[test_case::test_case("resource_exhausted" => true ; "the worker canonical reason retains capacity semantics")]
    #[test_case::test_case("admission_busy" => false ; "a transient busy pool must back off, not multiply the queue")]
    #[test_case::test_case("admission_busy:state+state_waiter" => false ; "naming the refusing dimension keeps it transient")]
    #[test_case::test_case(
        "dedup: Not enough memory to continue external sort. Consider increasing the memory limit config: \
         'datafusion.runtime.memory_limit', or decreasing the config: 'datafusion.execution.sort_spill_reservation_bytes'."
        => true ; "the sort-OOM wording")]
    #[test_case::test_case("compaction: Resources exhausted: Additional allocation failed for ExternalSorter[1] with top memory consumers" => true ; "pool exhaustion")]
    #[test_case::test_case("Failed to allocate additional 16.1 MB for ExternalSorter[2] with 0.0 B already allocated" => true ; "the production fair-pool wording")]
    #[test_case::test_case("dedup: Object at location ... not found" => false ; "a missing object has nothing to do with size")]
    #[test_case::test_case("compaction: transaction failed: version 2667 already exists" => false ; "a commit conflict has nothing to do with size")]
    #[test_case::test_case("source_not_flushed" => false ; "a dependency failure has nothing to do with size")]
    fn capacity_failures_are_recognised_from_prod_text(failure: &str) -> bool {
        is_capacity_failure(failure)
    }

    /// There must be exactly ONE capacity classifier. A local copy that misses the
    /// sort-OOM wording is undetectable by behaviour tests (each classifier is
    /// self-consistent), so it is pinned at the source instead.
    #[test]
    fn no_second_capacity_classifier_exists() {
        for (name, source) in [("database/maintain.rs", include_str!("database/maintain.rs")), ("database/compact.rs", include_str!("database/compact.rs"))] {
            assert!(
                !source.contains(r#"contains("Resources exhausted")"#),
                "{name} classifies pool exhaustion locally — use `maintenance_coordinator::is_capacity_failure`, \
                 or it will miss the sort-OOM wording exactly as it did before 2026-09-03"
            );
        }
    }

    /// A slice too big for the pool — or for its deadline — fails identically every
    /// pass, so back off once (a squeeze may be transient) then shrink it. Byte-based
    /// splitting cannot catch the deadline case: a day-sized slice with modest bytes
    /// still pays one object-store round trip per file.
    #[test_case::test_case(false ; "a_unit_that_cannot_fit_bisects_instead_of_retrying_at_the_same_size")]
    #[test_case::test_case(true ; "a_unit_that_keeps_timing_out_bisects_instead_of_retrying_forever")]
    fn a_repeated_capacity_failure_bisects_instead_of_retrying_at_the_same_size(via_timeout: bool) {
        let (_dir, mut journal) = new_journal();
        let key = task("whale", 0, DAY_MICROS, Operation::Dedup).key;
        journal.enqueue(key.clone(), 0, 0, 0);
        let oom = "dedup: Not enough memory to continue external sort.".to_owned();

        // The first failure retries whole; the second says the slice does not fit.
        for attempt in 1..=2u32 {
            if via_timeout {
                assert!(journal.mark_running(&key));
                journal.abandon_running(&key, 0, None);
            } else {
                journal.retry_or_split(&key, oom.clone(), i64::from(attempt), attempt);
            }
            if attempt == 1 {
                assert_eq!(journal.state(&key), Some(TaskState::Retry), "one squeeze may be someone else's fault; retry it whole");
            }
        }

        assert_eq!(journal.state(&key), Some(TaskState::Superseded), "a repeat says the slice itself does not fit; the parent stays as an audit record");
        let widths: Vec<i64> = journal.tasks().filter(|t| t.state != TaskState::Superseded).map(|t| t.key.slice.width()).collect();
        assert!(!widths.is_empty(), "bisection must leave claimable children behind");
        assert!(widths.iter().all(|w| *w < DAY_MICROS), "bisection must leave SMALLER children; got widths {widths:?} still at the full day");
    }

    #[test_case::test_case(true, 0, None ; "timeout without a byte estimate")]
    #[test_case::test_case(true, MAX_DECODED_BYTES / 2, None ; "timeout below byte budget")]
    #[test_case::test_case(false, 0, None ; "capacity failure without a byte estimate")]
    #[test_case::test_case(false, 2 * MAX_DECODED_BYTES, None ; "capacity failure with an estimate")]
    #[test_case::test_case(true, 0, Some(2 * MAX_DECODED_BYTES) ; "timeout retains actual preflight")]
    #[test_case::test_case(false, 0, Some(MAX_DECODED_BYTES / 2) ; "capacity failure below byte budget retains actual preflight")]
    fn failure_driven_splits_do_not_fabricate_byte_measurements(via_timeout: bool, estimate: u64, preflight: Option<u64>) {
        let (dir, mut journal) = new_journal();
        let mut unit = task("p", 0, DAY_MICROS, Operation::Dedup);
        unit.estimated_decoded_bytes = estimate;
        let key = running_unit(&mut journal, unit, 2);
        if let Some(bytes) = preflight {
            journal.record_preflight(&key, None, bytes);
        }
        if via_timeout {
            journal.abandon_running(&key, 0, None);
        } else {
            journal.retry_or_split(&key, "Not enough memory to continue external sort".to_owned(), 0, 2);
        }
        journal.checkpoint().expect("persist split");
        let journal = TaskJournal::load(dir.path()).expect("reload split");
        assert_eq!(journal.state(&key), Some(TaskState::Superseded));
        let children: Vec<_> = journal.tasks().filter(|task| task.state == TaskState::Pending).collect();
        assert_eq!(children.len(), 2, "a repeated failure still bisects the task");
        assert_eq!(
            children.iter().map(|task| task.estimated_decoded_bytes).sum::<u64>(),
            preflight.unwrap_or(estimate),
            "bisection apportions the available input estimate"
        );
        assert!(
            children.iter().all(|task| task.parent_measured_bytes == preflight && task.preflight_decoded_bytes.is_none()),
            "only actual preflight evidence belongs on children; each child needs its own fresh preflight"
        );
    }

    /// Only capacity failures shrink. A missing object or a commit conflict says
    /// nothing about size, and splitting on it would shred a healthy slice.
    #[test]
    fn an_unrelated_failure_retries_whole_however_often_it_repeats() {
        let (_dir, mut journal) = new_journal();
        let key = task("steady", 0, DAY_MICROS, Operation::Dedup).key;
        journal.enqueue(key.clone(), 0, 0, 0);
        for attempts in 1..6 {
            journal.retry_or_split(&key, "dedup: object not found".to_owned(), i64::from(attempts), attempts);
            assert_eq!(journal.state(&key), Some(TaskState::Retry), "attempt {attempts} must not split");
        }
    }

    /// A derived unit must read the base files that hold its rows by OVERLAP, not
    /// containment: derived units are an hour wide and backfill writes day-wide base
    /// files, which no hour can contain.
    #[test]
    fn a_day_wide_base_file_feeds_every_hour_wide_derived_slice_inside_it() {
        const DAY: i64 = 1_785_628_800_000_000; // 2026-08-02T00:00Z
        const HOUR: i64 = 3_600_000_000;
        let day_file = (DAY, DAY + 86_400_000_000);

        for hour in 0..24 {
            let slice = TimeSlice::new(DAY + hour * HOUR, DAY + (hour + 1) * HOUR).expect("slice");
            assert!(slice.overlaps(day_file.0, day_file.1), "hour {hour} must read the day-wide base file that holds its rows");
            let contained = day_file.0 >= slice.start_micros && day_file.1 <= slice.end_micros;
            assert!(!contained, "containment is what broke: hour {hour} could never select a day-tagged file");
        }

        // Overlap must still EXCLUDE what it should: neighbouring days.
        let slice = TimeSlice::new(DAY, DAY + HOUR).expect("slice");
        assert!(!slice.overlaps(DAY - 86_400_000_000, DAY), "the previous day ends exactly at the boundary and must not be read");
        assert!(!slice.overlaps(DAY + 86_400_000_000, DAY + 2 * 86_400_000_000), "a later day must not be read");
        assert!(slice.overlaps(DAY, DAY + 600_000_000));
    }

    #[test]
    fn replanning_live_debt_reopens_one_idempotent_task() {
        let (_dir, mut journal) = new_journal();
        let key = task("p", 0, MIN_SLICE_MICROS, Operation::SealedConsolidation).key;
        journal.enqueue(key.clone(), 10, 20, 1);
        journal.complete(&key);
        journal.enqueue(key.clone(), 5, 30, 1);
        journal.enqueue(key.clone(), 5, 30, 1);
        let tasks = journal.tasks().collect::<Vec<_>>();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].state, TaskState::Pending);
        assert_eq!(tasks[0].deadline_micros, 5);
        assert_eq!(tasks[0].estimated_decoded_bytes, 30);
    }

    #[test_case::test_case(false, "otel_logs_and_spans_rollup_dashboard_1m_v4", "otel_logs_and_spans_rollup_dashboard_1h_v3"; "completed wide proof cannot override a pending repair")]
    #[test_case::test_case(true, "otel_logs_and_spans_rollup_dashboard_1m_v4", "otel_logs_and_spans_rollup_dashboard_1h_v3"; "late census proof cannot override a pending repair")]
    fn derived_rollup_claim_waits_for_complete_base_hour(cached_ranges: bool, base: &'static str, derived: &'static str) {
        let (_dir, mut journal) = new_journal();
        let unit =
            |table: &str, start, end, operation| task_in(table, "p", start, end, operation).tap_mut(|task| task.key.source = "otel_logs_and_spans".into());
        let base_keys: Vec<_> = (0..DERIVED_SLICE_MICROS)
            .step_by(NORMAL_SLICE_MICROS as usize)
            .map(|start| upserted(&mut journal, unit(base, start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup)))
            .collect();
        journal.upsert(unit(derived, 0, DERIVED_SLICE_MICROS, Operation::DerivedRollup));
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_none());
        let unrelated = upserted(&mut journal, unit("otel_logs_and_spans_rollup_routes_30m", 0, DERIVED_SLICE_MICROS, Operation::BaseRollup));
        journal.complete(&unrelated);
        assert!(
            journal.claim_next(Operation::DerivedRollup, 0, true).is_none(),
            "completed session output cannot satisfy the dashboard's minute-tier dependency"
        );
        for key in &base_keys {
            journal.complete(key);
        }
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_some());

        let wide = upserted(&mut journal, unit(base, 0, DERIVED_SLICE_MICROS, Operation::BaseRollup));
        journal.complete(&wide);
        for (table, derived) in [(base, false), (derived, true)] {
            journal
                .invalidate(Invalidation {
                    source_table: "otel_logs_and_spans",
                    source: "otel_logs_and_spans",
                    ..invalidation(table, 0, NORMAL_SLICE_MICROS, 0, derived)
                })
                .expect("reconcile one changed base interval");
        }
        if cached_ranges {
            journal.set_base_tier_ready(HashMap::from([(
                ("otel_logs_and_spans".into(), "p".into(), derived.into(), "1970-01-01".into()),
                vec![(0, DERIVED_SLICE_MICROS)],
            )]));
        }
        assert!(journal.claim_next(Operation::DerivedRollup, DAY_MICROS, true).is_none(), "stale evidence cannot override a pending base repair");
        assert!(journal.mark_running(&base_keys[0]));
        journal.rebuild_claimable();
        assert!(journal.claim_next(Operation::DerivedRollup, DAY_MICROS, true).is_none(), "running the repair does not make its output current");
        journal.complete(&base_keys[0]);
        assert!(journal.claim_next(Operation::DerivedRollup, DAY_MICROS, true).is_some(), "completed repair restores eligibility");
    }

    #[test]
    fn oversized_task_is_replaced_by_durable_time_children() {
        let (_dir, mut journal) = new_journal();
        let key = upserted(&mut journal, task("p", 0, NORMAL_SLICE_MICROS, Operation::BaseRollup));
        assert!(journal.split_time_task(&key, 2 * MAX_DECODED_BYTES, None, &[]));
        assert_eq!(journal.tasks().filter(|task| task.state == TaskState::Pending).count(), 2);
        assert_eq!(journal.state(&key), Some(TaskState::Superseded));
    }

    #[test]
    fn live_frontier_lag_prefers_pending_split_child_over_superseded_parent() {
        let now = 10 * DAY_MICROS;
        let (_dir, mut journal) = new_journal();
        let input = task("p", now - NORMAL_SLICE_MICROS, now, Operation::BaseRollup).tap_mut(|unit| unit.deadline_micros = now - 2 * 60 * 1_000_000);
        let key = upserted(&mut journal, input);
        assert!(journal.split_time_task(&key, 2 * MAX_DECODED_BYTES, None, &[]));
        assert_eq!(live_frontier_lag_secs(journal.tasks(), now), 2 * 60);
    }

    /// The dependency check reads only the parent slices that overlap, not the
    /// journal: the sim at 2x projects spent ~95% of its time walking every
    /// Complete and claimable BaseRollup task once per derived candidate.
    #[test]
    fn derived_dependency_check_visits_overlapping_parent_slices_only() {
        let (_dir, mut journal) = new_journal();
        let unit = |table: &str, project: &str, start, end, operation| {
            task_in(table, project, start, end, operation).tap_mut(|task| task.key.source = "otel_logs_and_spans".into())
        };
        let parent = "otel_logs_and_spans_rollup_dashboard_1m_v4";
        for n in 0..2_000i64 {
            let (project, start) = (format!("other{}", n % 50), (n / 50 + 2) * DAY_MICROS);
            journal
                .upsert(unit(parent, project.as_str(), start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup).tap_mut(|t| t.state = TaskState::Complete));
            journal.upsert(unit(parent, project.as_str(), start + NORMAL_SLICE_MICROS, start + 2 * NORMAL_SLICE_MICROS, Operation::BaseRollup));
            journal.upsert(unit(parent, "p", start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup).tap_mut(|t| t.state = TaskState::Complete));
        }
        let parents = DERIVED_SLICE_MICROS / NORMAL_SLICE_MICROS;
        for start in (0..DERIVED_SLICE_MICROS).step_by(NORMAL_SLICE_MICROS as usize) {
            journal.upsert(unit(parent, "p", start, start + NORMAL_SLICE_MICROS, Operation::BaseRollup).tap_mut(|t| t.state = TaskState::Complete));
        }
        journal.upsert(unit("otel_logs_and_spans_rollup_dashboard_1h_v3", "p", 0, DERIVED_SLICE_MICROS, Operation::DerivedRollup));
        DEPENDENCY_VISITS.set(0);
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_some(), "complete parents admit the derived unit");
        let visits = DEPENDENCY_VISITS.get();
        assert!(visits <= 4 * u64::try_from(parents).unwrap(), "visited {visits} tasks for {parents} overlapping parent slices");
    }

    /// Prod 2026-09-27: ~72 idle workers re-walked the claim list ~365 times a second
    /// under the journal mutex, and INSERTs committing the journal waited ~300 ms
    /// behind claims that found nothing.
    #[test]
    fn an_idle_claim_does_not_rewalk_until_the_queue_or_the_clock_changes() {
        let (_dir, mut journal) = new_journal();
        upserted(&mut journal, task("p", 0, 1, Operation::Dedup).tap_mut(|t| t.deadline_micros = 1_000));
        CLAIM_WALKS.set(0);
        assert!(journal.claim_next(Operation::Dedup, 0, true).is_none());
        assert!(journal.claim_next(Operation::Dedup, 999, true).is_none());
        assert_eq!(CLAIM_WALKS.get(), 1, "nothing changed, so nothing is re-walked");
        assert_eq!(journal.claim_next(Operation::Dedup, 1_000, true).expect("claimed the moment it is due").key.project_id, "p");
        assert!(journal.claim_next(Operation::Dedup, 1_001, true).is_none());
        upserted(&mut journal, task("q", 0, 1, Operation::Dedup));
        assert_eq!(journal.claim_next(Operation::Dedup, 1_002, true).expect("new work is claimed at once").key.project_id, "q");
    }

    #[test]
    fn completed_children_satisfy_a_larger_derived_dependency() {
        let (_dir, mut journal) = new_journal();
        let unit = |table, operation| task_in(table, "p", 0, NORMAL_SLICE_MICROS, operation).tap_mut(|task| task.key.source = "otel_logs_and_spans".into());
        let base_key = upserted(&mut journal, unit("otel_logs_and_spans_rollup_dashboard_1m_v4", Operation::BaseRollup));
        journal.upsert(unit("otel_logs_and_spans_rollup_dashboard_1h_v3", Operation::DerivedRollup));
        assert!(journal.split_time_task(&base_key, 2 * MAX_DECODED_BYTES, None, &[]));
        let children = journal
            .tasks()
            .filter(|task| task.key.operation == Operation::BaseRollup && task.state == TaskState::Pending)
            .map(|task| task.key.clone())
            .collect::<Vec<_>>();
        assert_eq!(children.len(), 2);
        for child in children {
            journal.complete(&child);
        }
        assert!(journal.claim_next(Operation::DerivedRollup, 0, true).is_some());
    }

    #[test]
    fn admission_is_all_or_nothing_and_keeps_memory_headroom() {
        let admission = AdmissionController::new(4, 1_000, 8, 2);
        let request = Resources { cpu: 2, decoded_bytes: 600, object_reads: 4, object_writes: 1, ..Resources::default() };
        let permit = admission.try_acquire(request).expect("first reservation");
        assert!(admission.try_acquire(request).is_none());
        assert_eq!(admission.utilization(), request);
        drop(permit);
        assert_eq!(admission.utilization(), Resources::default());
        assert!(admission.try_acquire(Resources { decoded_bytes: 751, ..Resources::default() }).is_none());
        assert!(admission.try_acquire(Resources { decoded_bytes: MAX_DECODED_BYTES + 1, ..Resources::default() }).is_none());
    }

    /// Rollup units allocate 20-30 GiB outside every pool; a new one must not
    /// start while the heap is already near the limit.
    #[test_case::test_case(AdmissionLane::Rollup, -1, 100 => true ; "rollup_below_the_threshold_admits")]
    #[test_case::test_case(AdmissionLane::Rollup, 0, 100 => false ; "rollup_at_the_threshold_refuses")]
    #[test_case::test_case(AdmissionLane::Rollup, 30, 100 => false ; "rollup_above_the_threshold_refuses")]
    #[test_case::test_case(AdmissionLane::Other, 30, 100 => true ; "other_lane_ignores_allocated_memory")]
    #[test_case::test_case(AdmissionLane::Rollup, 30, 0 => true ; "unmeasurable_limit_admits")]
    fn rollup_admission_refuses_above_allocated_memory_threshold(lane: AdmissionLane, offset: isize, limit_bytes: usize) -> bool {
        let at = (crate::config::ROLLUP_ALLOCATED_SHUT * 100.0).ceil() as usize;
        let memory = crate::config::MemorySnapshot { limit_bytes, jemalloc_allocated_bytes: at.saturating_add_signed(offset), ..Default::default() };
        let request = Resources { cpu: 1, decoded_bytes: 100, object_reads: 1, object_writes: 1, ..Resources::default() };
        AdmissionController::new(4, 1_000, 8, 2).try_acquire_for(request, lane, memory).is_some()
    }

    /// A `FLAG SET` CPU-token capacity binds at the next admission in both directions,
    /// even below the static base. Lowering it under the tokens already held keeps those
    /// permits and refuses new ones until usage drains beneath it.
    #[test]
    fn cpu_token_override_resizes_admission_at_runtime() {
        use crate::config::RuntimeFlag::TimefusionMaintenanceCpuTokens as Flag;
        let admission = AdmissionController::with_decoded_capacity(12, 16, MAX_DECODED_BYTES * 64, u64::MAX, 256, 256);
        let request = Resources { cpu: 1, decoded_bytes: 1, object_reads: 1, object_writes: 1, ..Resources::default() };
        let capacity = || crate::observability::maintenance_stats().maintenance_cpu_tokens_capacity.load(std::sync::atomic::Ordering::Relaxed);
        let mut held = Vec::new();
        let fill = |held: &mut Vec<AdmissionPermit>| {
            held.extend(std::iter::from_fn(|| admission.try_acquire_for(request, AdmissionLane::Rollup, crate::config::MemorySnapshot::unknown())));
            (held.len(), capacity())
        };
        assert_eq!(fill(&mut held), (16, 16));
        assert_eq!(admission.claim_budget(AdmissionLane::Rollup), 0);
        Flag.set_override(Some(40));
        assert_eq!(admission.claim_budget(AdmissionLane::Rollup), 24);
        assert_eq!(fill(&mut held), (40, 40));
        Flag.set_override(Some(8));
        assert_eq!(fill(&mut held), (40, 8), "held permits survive, nothing new is admitted");
        held.truncate(5);
        assert_eq!(fill(&mut held), (8, 8), "refills only up to the lowered capacity, below the static base of 12");
        Flag.set_override(None);
        assert_eq!(fill(&mut held), (16, 16));
    }

    #[test]
    fn pool_scoped_admission_uses_the_exact_pool_capacity() {
        let admission = AdmissionController::with_decoded_capacity(1, 4, 1_234, u64::MAX, 4, 4);
        assert_eq!(lock(&admission.0).capacity.decoded_bytes, 1_234, "a carved-out pool must not receive the cgroup constructor's second 25% haircut");
    }

    /// Priced against the prod 2026-09-27 `metrics_1m_v2` peaks (`heap_peak_delta_mb`,
    /// MiB); co-running units are summed, since the reading is process-wide.
    #[test_case::test_case(Some(1_058_336), 0, 43_474 ; "12h slice run alone")]
    #[test_case::test_case(Some(161_558 + 235_485 + 323_311), 0, 30_204 ; "three co-running slices")]
    #[test_case::test_case(Some(6 * 14_780), 0, 4_252 ; "six co-running ten-minute slices")]
    #[test_case::test_case(None, 1_448 << 20, 43_474 ; "12h slice with no prior publication")]
    #[test_case::test_case(None, (211 + 367 + 410) << 20, 30_204 ; "three slices with no prior publication")]
    fn rollup_state_price_tracks_measured_peaks(prior_rows: Option<u64>, input_bytes: u64, measured_mib: u64) {
        let ratio = rollup_state_bytes(1, prior_rows, input_bytes) as f64 / (measured_mib << 20) as f64;
        assert!((0.9..=1.5).contains(&ratio), "priced {ratio:.2}x the measured peak");
    }

    #[test_case::test_case(&[] => None ; "nothing published")]
    #[test_case::test_case(&[((-20, -10), 5)] => None ; "nothing overlapping")]
    #[test_case::test_case(&[((0, 12), 120), ((0, 12), 120)] => Some(120) ; "fragments of one slice count once")]
    #[test_case::test_case(&[((0, 6), 100)] => Some(200) ; "a half-covering prior extrapolates")]
    #[test_case::test_case(&[((0, 24), 240)] => Some(120) ; "a wider prior prorates")]
    fn prior_output_rows_extrapolates_by_density(published: &[((i64, i64), u64)]) -> Option<u64> {
        prior_output_rows(published.iter().copied(), TimeSlice::new(0, 12).unwrap())
    }

    #[test]
    fn state_contention_skips_repeated_planning_until_capacity_returns_or_the_estimate_expires() {
        let (_dir, mut journal) = new_journal();
        let op = Operation::BaseRollup;
        let key = upserted(&mut journal, task("p", 0, NORMAL_SLICE_MICROS, op));
        let now = DAY_MICROS;
        let pick = |journal: &mut TaskJournal, t, room| journal.claim_next_with_budget(op, t, true, ClaimBudget { cpu: 1, frontier: room, sealed: room });
        assert!(pick(&mut journal, now, 0).is_some(), "unpriced work still needs preflight");
        for (t, room) in [(now, 51), (now + STATE_WAITER_STALE_MICROS, 0)] {
            journal.note_state_refusal(&key, 51);
            journal.retry(&key, "admission_busy:state".into(), now);
            assert!(pick(&mut journal, now, 50).is_none());
            assert!(pick(&mut journal, t, room).is_some());
        }
    }

    /// Output state no pool tracks: big units must not be admitted together, one
    /// alone must not starve, and state-free units must not notice.
    #[test]
    fn rollup_state_admission_serializes_big_units_without_starving_them() {
        let admission = AdmissionController::with_decoded_capacity(8, 8, u64::MAX, 100, 8, 8);
        let unit = |state_bytes| Resources { cpu: 1, state_bytes, ..Resources::default() };
        let acquire = |state_bytes| admission.try_acquire_for(unit(state_bytes), AdmissionLane::Rollup, crate::config::MemorySnapshot::unknown());
        let first = acquire(60).expect("an empty pool admits");
        assert!(acquire(60).is_none(), "two units whose state exceeds capacity must not run together");
        assert!(acquire(0).is_some(), "a unit with no state is unaffected");
        assert!(acquire(500).is_none(), "an over-capacity unit waits while others hold state");
        drop(first);
        let alone = acquire(500).expect("and then runs alone rather than never");
        assert_eq!(admission.utilization().state_bytes, 90, "clamped to all but the frontier reserve");
        assert!(acquire(1).is_none());
        drop(alone);
        assert_eq!(admission.utilization(), Resources::default(), "the clamped charge is what is released");
    }

    /// Capacity 100, frontier reserve 10; `id` names the unit, `frontier` its class.
    fn state_pool() -> impl Fn(u64, u64, bool, i64) -> Result<AdmissionPermit, Refused> {
        let admission = AdmissionController::with_decoded_capacity(64, 64, u64::MAX, 100, 64, 64);
        move |state_bytes, id, frontier, now| {
            let unit = Resources { cpu: 1, state_bytes, ..Resources::default() };
            admission.acquire(unit, AdmissionLane::Rollup, crate::config::MemorySnapshot::unknown(), Some(StateRequester { id, frontier }), now)
        }
    }

    /// Small backfill units always fit in what is left, so without a claim the whale
    /// is admitted only when the pool happens to empty — in prod, never.
    #[test]
    fn a_state_waiter_drains_backfill_while_the_frontier_keeps_flowing() {
        let ask = state_pool();
        let held = ask(20, 1, false, 0).expect("an empty pool admits");
        assert_eq!(ask(500, 99, false, 0).err(), Some(Refused::STATE), "the whale waits, and claims the pool as it drains");
        assert_eq!(ask(20, 2, false, 1).err(), Some(Refused::STATE_WAITER), "backfill that fits still queues behind the claim");
        assert!(ask(0, 3, false, 1).is_ok(), "state-free units never notice");
        let frontier: Vec<_> = (10..12).map(|id| ask(5, id, true, 1).expect("frontier cells use what the claim leaves")).collect();
        assert_eq!(ask(5, 12, true, 1).err(), Some(Refused::STATE_WAITER), "but not the claim itself");
        drop(held);
        let _whale = ask(500, 99, false, 2).expect("the whale runs beside the frontier trickle");
        drop(frontier);
        assert!(ask(5, 13, true, 3).is_ok(), "the reservation cleared on admission and the reserve still serves the frontier");
        assert_eq!(ask(5, 4, false, 3).err(), Some(Refused::STATE), "while backfill cannot touch the reserve");
    }

    #[test]
    fn a_state_waiter_that_stops_retrying_lapses() {
        let ask = state_pool();
        let _held = ask(20, 1, false, 0).expect("an empty pool admits");
        assert_eq!(ask(500, 99, false, 0).err(), Some(Refused::STATE));
        assert_eq!(ask(500, 99, false, STATE_WAITER_STALE_MICROS).err(), Some(Refused::STATE), "a retry refreshes the claim");
        assert_eq!(ask(20, 2, false, STATE_WAITER_STALE_MICROS + 1).err(), Some(Refused::STATE_WAITER));
        assert!(ask(20, 2, false, 2 * STATE_WAITER_STALE_MICROS + 1).is_ok(), "a vanished waiter cannot block the lane");
    }

    #[test]
    fn a_refusal_names_its_dimensions() {
        let admission = AdmissionController::with_decoded_capacity(1, 1, u64::MAX, 100, 64, 64);
        let unit = |cpu, state_bytes| Resources { cpu, state_bytes, ..Resources::default() };
        let acquire = |resources| admission.acquire(resources, AdmissionLane::Rollup, crate::config::MemorySnapshot::unknown(), None, 0);
        let _held = acquire(unit(1, 50)).expect("an empty pool admits");
        let refusals = [unit(1, 0), unit(0, 50), unit(1, 50)].map(|r| acquire(r).err().map(|refused| refused.to_string()));
        assert_eq!(refusals, [Some("cpu".into()), Some("state".into()), Some("cpu+state".into())]);
    }

    /// THE correctness argument for `rank`'s memo, as one property.
    ///
    /// The cache is trusted on four witnesses — a time boundary, two bulk
    /// generations, and the task's own mutable inputs — and a memoised rank that
    /// outlives any of them would mis-order claims SILENTLY, which no example
    /// test reliably catches. So drive the journal through arbitrary
    /// interleavings of the things that move each witness and assert, after every
    /// one, that every cached rank still equals a freshly computed one.
    ///
    /// The time strategy straddles the boundaries deliberately: `slice.end + 24 h`
    /// (frontier), `+ 3 d` (starvation floor and the recency sign flip), and
    /// `+ 31 d` onward (the graded term's day steps).
    mod memoised_rank {
        use proptest::prelude::*;

        use super::*;

        /// One mutation of something `rank` reads.
        #[derive(Clone, Debug)]
        enum Step {
            Advance(i64),
            Claim(Operation),
            Complete(usize),
            Reinput(usize, u32),
            Holes(bool),
            Untagged(bool),
        }

        fn step() -> impl Strategy<Value = Step> {
            prop_oneof![
                // Hours, days and months, so every boundary is crossed by some run.
                prop::sample::select(vec![0, 3_600_000_000, DAY_MICROS, 3 * DAY_MICROS, 28 * DAY_MICROS, 400 * DAY_MICROS]).prop_map(Step::Advance),
                prop::sample::select(vec![Operation::Dedup, Operation::BaseRollup, Operation::SealedConsolidation]).prop_map(Step::Claim),
                (0usize..6).prop_map(Step::Complete),
                (0usize..6, 0u32..40).prop_map(|(unit, files)| Step::Reinput(unit, files)),
                any::<bool>().prop_map(Step::Holes),
                any::<bool>().prop_map(Step::Untagged),
            ]
        }

        /// Six units spread across operations and ages, so no run is all-frontier
        /// or all-sealed.
        fn seed(journal: &mut TaskJournal, now: i64) -> Vec<TaskKey> {
            let operations = [Operation::Dedup, Operation::BaseRollup, Operation::SealedConsolidation];
            (0..6)
                .map(|unit| {
                    let end = now - i64::from(unit) * 5 * DAY_MICROS;
                    let unit = task("p", end - DAY_MICROS, end, operations[unit as usize % operations.len()]);
                    let key = unit.key.clone();
                    journal.upsert(unit);
                    key
                })
                .collect()
        }

        /// Every memoised rank in the journal, recomputed and compared.
        fn assert_memo_is_transparent(journal: &TaskJournal, now: i64, after: &str) {
            for unit in &journal.snapshot.tasks {
                let memoised = journal.rank(unit, now);
                let (fresh, _) = journal.rank_uncached(unit, now);
                assert_eq!(memoised, fresh, "stale memo for {:?} at now={now} after {after}", unit.key);
            }
        }

        fn ranks_computed() -> u64 {
            crate::observability::maintenance_stats().maintenance_rank_computations.load(std::sync::atomic::Ordering::Relaxed)
        }

        /// The transparency property above passes VACUOUSLY for a memo that never
        /// hits, so pin both directions: no recomputation while every witness
        /// holds, and a recomputation the moment one moves.
        #[test]
        fn a_warm_rank_is_not_recomputed_until_a_witness_moves() {
            let (_dir, mut journal) = new_journal();
            let now = 500 * DAY_MICROS;
            let keys = seed(&mut journal, now);
            let unit = journal.task(&keys[0]).expect("seeded").clone();

            journal.rank(&unit, now);
            let warm = ranks_computed();
            for _ in 0..50 {
                journal.rank(&unit, now);
            }
            assert_eq!(ranks_computed(), warm, "an unchanged world must not recompute a single rank");

            // One step past the boundary the class itself promised.
            let (_, valid_until) = scheduling_class_until(&unit, now);
            journal.rank(&unit, valid_until);
            assert_eq!(ranks_computed(), warm + 1, "crossing `valid_until` must recompute");

            // And a bulk source moving invalidates without any time passing.
            let warm = ranks_computed();
            journal.set_tier_holes(HashSet::new());
            journal.rank(&unit, now);
            assert_eq!(ranks_computed(), warm + 1, "a bulk rank input moving must recompute");
        }

        proptest! {
            /// `valid_until` is the memo's whole safety argument: the class must be
            /// CONSTANT across `[now, valid_until)`, or a claim is ordered on a rank
            /// that stopped being true. Probes inside the promised interval.
            #[test]
            fn the_class_holds_for_exactly_as_long_as_it_promises(age_days in 0i64..400, operation in 0usize..3, probe in 0.0f64..1.0) {
                let operations = [Operation::Dedup, Operation::BaseRollup, Operation::SealedConsolidation];
                let now = 500 * DAY_MICROS;
                let end = now - age_days * DAY_MICROS;
                let unit = task("p", end - DAY_MICROS, end, operations[operation]);
                let (class, valid_until) = scheduling_class_until(&unit, now);
                prop_assert!(valid_until > now, "the boundary must advance, or the memo recomputes forever");
                // `i64::MAX` means "never changes again"; probe a long way out instead.
                let last = valid_until.min(now + 1000 * DAY_MICROS).saturating_sub(1);
                let at = now + ((last - now) as f64 * probe) as i64;
                prop_assert_eq!(scheduling_class_until(&unit, at).0, class, "class changed at {} inside its own validity window ending {}", at, valid_until);
            }
        }

        proptest! {
            #[test]
            fn a_memoised_rank_always_equals_a_freshly_computed_one(steps in prop::collection::vec(step(), 1..24)) {
                let (_dir, mut journal) = new_journal();
                let mut now = 500 * DAY_MICROS;
                let keys = seed(&mut journal, now);
                // Keyed off the KEY, not the journal, so it does not hold a borrow
                // across the mutations below. Same shape as `cell_of`.
                let date = |unit: &TaskKey| chrono::DateTime::from_timestamp_micros(unit.slice.start_micros).unwrap().date_naive().to_string();
                let cell = |unit: &TaskKey| (unit.source.clone(), unit.project_id.clone(), unit.physical_table.clone(), date(unit));

                for step in steps {
                    // Warm the memo first, so each step is mutating a POPULATED cache.
                    assert_memo_is_transparent(&journal, now, "warm-up");
                    let label = format!("{step:?}");
                    match step {
                        Step::Advance(by) => now += by,
                        Step::Claim(operation) => {
                            journal.claim_next(operation, now, true);
                        }
                        Step::Complete(unit) => {
                            journal.complete(&keys[unit]);
                        }
                        // `input.files` feeds `benefit`, and this writes it through
                        // `snapshot.tasks[index]` — one of the paths that bypasses
                        // `task_mut` and would defeat a hook-based invalidation.
                        Step::Reinput(unit, files) => {
                            let index = journal.task_indices[&keys[unit]];
                            journal.snapshot.tasks[index].input = Some(InputFootprint::new(["f"].iter(), u64::from(files)));
                            let _ = files;
                        }
                        Step::Holes(set) => {
                            let holes = if set { keys.iter().map(&cell).collect() } else { HashSet::new() };
                            journal.set_tier_holes(holes);
                        }
                        Step::Untagged(set) => {
                            let cells = if set { vec![(keys[0].project_id.clone(), date(&keys[0]))] } else { vec![] };
                            journal.set_untagged_cells(&keys[0].source, &keys[0].physical_table, cells);
                        }
                    }
                    assert_memo_is_transparent(&journal, now, &label);
                }
            }
        }
    }
}
