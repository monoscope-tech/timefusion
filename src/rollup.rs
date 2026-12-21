//! Schema-driven dashboard rollups: the aggregate SQL that builds them, the
//! conversion to the generated target schema, and read routing.

use crate::schema::{RollupMeasure, RollupSpec};
use crate::write::mem_buffer::strip_column_qualifiers;
use itertools::Itertools;
use std::collections::{HashMap, HashSet};
use std::hash::{Hash, Hasher};

/// Why a query cannot use a rollup. Variant names ARE the `rollup_misses`
/// telemetry labels (snake_case); the `serialize` overrides pin existing labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::EnumIter, strum::IntoStaticStr)]
#[strum(serialize_all = "snake_case")]
pub enum MissReason {
    UnsupportedShape,
    MissingProject,
    UnboundedTime,
    UnknownGroupBy,
    UnknownFilter,
    /// The residual row filter constrains columns no declared measure filters on.
    FilterNotEligible,
    /// NULL-guards on two different columns; a single count measure cannot express both.
    #[strum(serialize = "filter_multiple_null_guards")]
    FilterMultipleNullGuards,
    /// The measure's column and the query's NULL-guard column disagree, so the
    /// stored measure counts a different population.
    #[strum(serialize = "filter_null_guard_mismatch")]
    FilterNullGuardMismatch,
    MissingMeasure,
    #[strum(serialize = "non_decomposable")]
    NonDecomposableAggregate,
    /// A `time_bucket` width that is not a multiple of the grain.
    #[strum(serialize = "unaligned_bucket_width")]
    PartialBucket,
    /// No rollup was ever built for a date in the window.
    NotBuilt,
    /// A rollup exists for the date but the source has moved under it.
    StaleCoverage,
    /// Coverage cannot be established at all: buffered rows, or a window whose
    /// dates cannot be enumerated.
    IncompleteCoverage,
    /// The window is too narrow for any tier's grain to leave an interior.
    TinyInterior,
    /// Coverage left no whole interior bucket in a window wide enough to have one.
    EmptyInterior,
    /// Hybrid routing would create too many disjoint raw/rollup predicates.
    TooManyBranches,
    RewriteSchemaMismatch,
    /// An aggregate over a rollup-bearing table whose plan the matcher could not
    /// walk from the aggregate down to the scan (a node `source_and_filters`
    /// refuses). Counted only for tables that actually declare rollups.
    UnwalkableSource,
    /// Same refusal, but the aggregate sits over SEVERAL scans (a join, a
    /// union). A rollup answers from one source, so no definition can ever serve
    /// this — kept apart from `UnwalkableSource` so that number stays actionable.
    MultiScanSource,
    /// The cell is fresh, but its FILES do not carry a measure the query needs.
    /// Distinct from `StaleCoverage`: nothing moved, the build never wrote the column.
    MeasureNotStored,
    /// A base tier cell holding slices narrower than its grain, cut before units were
    /// held to the grain: each is a partial state the tier read's `(timestamp, id)`
    /// dedup cannot combine, so none proves coverage until a whole-grain rebuild.
    SubGrainSlices,
}

impl MissReason {
    pub fn label(self) -> &'static str {
        self.into()
    }

    /// Whether any build could serve the query. Shape declines — sub-grain windows,
    /// bucket widths finer than every grain, several scans — stay out of the hit rate.
    pub fn servable(self) -> bool {
        !matches!(self, Self::TinyInterior | Self::PartialBucket | Self::MultiScanSource)
    }
}

fn sql_literal(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}

/// Deterministic identity for one rollup generation.
///
/// Excludes the source fingerprint: independently replaceable slices of one date
/// must share a generation so a query can merge them. `measures` restricts the
/// spec to what the cell actually materialized before hashing (`None` = whole spec).
pub fn generation_id(spec: &RollupSpec, source: &str, project_id: &str, date: &str, measures: Option<&[String]>) -> String {
    generation_id_from(generation_prefix(spec, measures), source, project_id, date)
}

/// FNV state after the spec half of a generation id. It depends only on the spec and
/// the measure set, so a caller hashing many cells of one spec can compute it once.
pub(crate) fn generation_prefix(spec: &RollupSpec, measures: Option<&[String]>) -> u64 {
    let restricted = measures.map(|names| RollupSpec { measures: spec.measures.iter().filter(|m| names.contains(&m.name)).cloned().collect(), ..spec.clone() });
    let spec = restricted.as_ref().unwrap_or(spec);
    let mut hasher = fnv::FnvHasher::default();
    // Bump when source-read semantics change, not just the SQL spec; forces a rebuild.
    const MATERIALIZATION_VERSION: u8 = 1;
    MATERIALIZATION_VERSION.hash(&mut hasher);
    generation_render(spec).hash(&mut hasher);
    hasher.finish()
}

/// The id of one `(source, project, date)` cell from its spec's [`generation_prefix`].
pub(crate) fn generation_id_from(prefix: u64, source: &str, project_id: &str, date: &str) -> String {
    let mut hasher = fnv::FnvHasher::with_key(prefix);
    (source, project_id, date).hash(&mut hasher);
    format!("{:016x}", hasher.finish())
}

/// The spec as its generation hashes it: `Debug`, with an absent field added after the
/// first tiers shipped rendered as it was before it existed. A new field that changed
/// this string would orphan every tier's history at once (10-03: `unnest` did).
fn generation_render(spec: &RollupSpec) -> String {
    #[cfg(test)]
    GENERATION_RENDERS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    // `rows_with` came after every shipped tier, so its absence renders as nothing.
    let rendered =
        format!("{:?}", RollupSpec { backfill_days: legacy_backfill_days(spec.backfill_days), ..spec.clone() }).replacen(", rows_with: None }", " }", 1);
    match spec.unnest {
        None => rendered.replacen(", unnest: None }", " }", 1),
        Some(_) => rendered,
    }
}

#[cfg(test)]
pub(crate) static GENERATION_RENDERS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

/// `backfill_days` is a build horizon, not content. The endpoint tiers were built at 14
/// days and raised to 31 (10-09), so 31 renders as 14 and their history stays valid.
fn legacy_backfill_days(days: Option<u16>) -> Option<u16> {
    days.map(|days| if days == 31 { 14 } else { days })
}

/// SQL that builds one source `(project_id, date)` partition. Measure filters
/// go on each aggregate, never in the row `WHERE` — moving them would make
/// unrelated measures observe the wrong rows.
pub fn build_partition_sql(spec: &RollupSpec, source: &str, project_id: &str, date: &str) -> anyhow::Result<String> {
    build_partition_sql_from(spec, source, source, project_id, date)
}

/// One bit per hour of a UTC day. `ALL_HOURS` is the conservative value: every
/// invalidation means it unless the caller can prove a narrower set.
pub(crate) const ALL_HOURS: u32 = (1 << 24) - 1;

/// The inclusive timestamp bounds a file's Delta statistics claim.
///
/// Writers spell them either as epoch micros or RFC 3339, so both are accepted.
/// `None` means the file makes no claim — never treat that as an empty range.
pub(crate) fn stats_time_range(stats: &str) -> Option<(i64, i64)> {
    let value: serde_json::Value = serde_json::from_str(stats).ok()?;
    let parse_ts = |side: &str| -> Option<i64> {
        let v = value.get(side)?.get("timestamp")?;
        v.as_i64().or_else(|| chrono::DateTime::parse_from_rfc3339(v.as_str()?).ok().map(|t| t.timestamp_micros()))
    };
    Some((parse_ts("minValues")?, parse_ts("maxValues")?))
}

/// The hours of a partition-day a committed file can hold rows for, from its
/// Delta stats JSON. `None` when bounds are absent or fall entirely outside the
/// day — callers must fall back to `ALL_HOURS`, never to skipping work.
pub(crate) fn hours_from_stats_json(stats: &str, day_start_micros: i64) -> Option<u32> {
    let (lo, hi) = stats_time_range(stats)?;
    let (lo_h, hi_h) = ((lo - day_start_micros).div_euclid(HOUR_MICROS), (hi - day_start_micros).div_euclid(HOUR_MICROS));
    if hi_h < 0 || lo_h >= 24 || lo_h > hi_h {
        return None;
    }
    let mask = (lo_h.clamp(0, 23)..=hi_h.clamp(0, 23)).fold(0u32, |mask, hour| mask | 1 << hour);
    (mask != 0).then_some(mask)
}

const HOUR_MICROS: i64 = 3_600_000_000;

/// The `[start, end)` ranges `hours` marks on the day beginning at `day_start`,
/// with adjacent hours merged so a contiguous span costs one predicate.
pub(crate) fn dirty_ranges(day_start: i64, hours: u32) -> Vec<(i64, i64)> {
    crate::write::mem_buffer::merge_ranges(
        (0..24).filter(|hour| hours & (1 << hour) != 0).map(|hour| (day_start + hour * HOUR_MICROS, day_start + (hour + 1) * HOUR_MICROS)).collect(),
    )
}

/// `build_partition_sql`, but reading `from` instead of the raw source.
///
/// When `from` is a finer rollup the measures are re-aggregated as STATES, and
/// each measure's declared `filter` is NOT re-applied: the base row already had
/// it applied, and the filter's columns do not exist on the base table.
pub fn build_partition_sql_from(spec: &RollupSpec, source: &str, from: &str, project_id: &str, date: &str) -> anyhow::Result<String> {
    build_partition_sql_ranges(spec, source, from, "", project_id, date, &[])
}

/// The rollup PARTIAL for one batch of rows, aggregated in memory.
///
/// Uses the SAME SQL the rebuild does (`build_cohort_sql_range_mode`); a second
/// spelling of the aggregate is how a rollup silently disagrees with itself.
///
/// Computes a partial only — no commit, no invalidation, no identity.
/// **Appending one is NOT safe on its own**: a batch aggregated twice
/// over-counts permanently and `min`/`max` cannot be retracted. Any caller that
/// appends these must carry a batch identity and skip an already-landed one.
pub async fn rollup_partial_for_batches(
    ctx: &datafusion::prelude::SessionContext, spec: &RollupSpec, project_id: &str, date: &str, batches: &[arrow::record_batch::RecordBatch],
    window: (i64, i64),
) -> anyhow::Result<Vec<arrow::record_batch::RecordBatch>> {
    let Some(first) = batches.first() else { return Ok(Vec::new()) };
    let input = format!("__partial_input_{}", uuid::Uuid::new_v4().simple());
    ctx.register_table(input.as_str(), std::sync::Arc::new(datafusion::datasource::MemTable::try_new(first.schema(), vec![batches.to_vec()])?))?;
    let sql = build_cohort_sql_range_mode(spec, &input, std::slice::from_ref(&project_id.to_string()), date, window, false)?;
    let partial = ctx.sql(&sql).await?.collect().await?;
    let _ = ctx.deregister_table(input.as_str());
    Ok(partial)
}

/// One measure's projection in a rollup build, as `<expression> AS <name>`.
///
/// `derived` selects the tier-to-tier merge over the build-from-raw aggregate.
/// A derived merge applies no filter: the base tier already applied it, and
/// applying it again over an aggregated column is a different predicate.
fn measure_projection(spec: &RollupSpec, measure: &RollupMeasure, derived: bool) -> anyhow::Result<String> {
    let expression = match (derived, measure.agg.as_str(), measure.column.as_deref()) {
        (true, aggregate @ ("min" | "max"), _) => format!("{}({})", aggregate.to_uppercase(), measure.name),
        (true, aggregate @ ("tdigest" | "hll"), _) => format!("{aggregate}_merge(CAST({} AS BYTEA))", measure.name),
        // Order by the COMPANION, never the base tier's bucket timestamp: a bucket
        // whose filter matched nothing stores NULL for both, and `NULLS LAST` makes
        // it win only when nothing else matched.
        (true, "first", _) => format!(
            "first_value({} ORDER BY {} NULLS LAST)",
            measure.name,
            spec.first_companion(measure).ok_or_else(|| anyhow::anyhow!("`first` measure `{}` has no companion min(timestamp) measure", measure.name))?.name
        ),
        (true, _, _) => format!("SUM({})", measure.name),
        (false, "count", None) => "COUNT(*)".to_string(),
        (false, "count", Some(column)) => format!("COUNT({column})"),
        (false, "tdigest", Some(column)) => format!("percentile_agg(CAST({column} AS DOUBLE))"),
        (false, "hll", Some(column)) => format!("hll_agg({column})"),
        // The FILTER appended below applies to value and companion alike, so both
        // describe the SAME row.
        (false, "first", Some(column)) => format!("first_value({column} ORDER BY timestamp)"),
        (false, aggregate, Some(column)) => format!("{}({column})", aggregate.to_uppercase()),
        (false, aggregate, None) => return Err(anyhow::anyhow!("{} measure `{}` needs a source column", aggregate, measure.name)),
    };
    let filter = if derived { None } else { measure.filter.as_deref() };
    Ok(format!("{} AS {}", filtered(expression, filter), measure.name))
}

/// `<expression> FILTER (WHERE …)`, or the bare expression. The build side, the
/// raw leg and the `HAVING` guard must all render a filter identically.
fn filtered(expression: String, filter: Option<&str>) -> String {
    if let Some(filter) = filter { format!("{expression} FILTER (WHERE {filter})") } else { expression }
}

/// The bucketed `timestamp`, dimensions and measures a rollup build selects,
/// plus the `, dim…` fragment its carried-forward leg reuses. The only spelling
/// of the bucket-floor formula.
fn bucketed_projection(spec: &RollupSpec, derived: bool) -> anyhow::Result<(String, String)> {
    let grain = spec.grain_micros().ok_or_else(|| anyhow::anyhow!("invalid rollup grain `{}`", spec.grain))?;
    let dimensions = spec.dimensions.join(", ");
    let select_dimensions = if dimensions.is_empty() { String::new() } else { format!(", {dimensions}") };
    let measures = spec.measures.iter().map(|measure| measure_projection(spec, measure, derived)).collect::<anyhow::Result<Vec<_>>>()?.join(", ");
    let projection = format!(
        "to_timestamp_micros(CAST(FLOOR(EXTRACT(EPOCH FROM timestamp) * 1000000 / {grain}) AS BIGINT) * {grain}) AS timestamp{select_dimensions}, {measures}"
    );
    Ok((select_dimensions, projection))
}

/// The partition's rows, rebuilt over `ranges` only and carried forward verbatim
/// from `target` everywhere else. Empty `ranges` means the whole day, from scratch.
/// `from`, exploded by the spec's [`crate::schema::RollupUnnest`] when it builds from raw rows.
fn unnested(spec: &RollupSpec, from: &str, derived: bool) -> String {
    match (&spec.unnest, derived) {
        (Some(unnest), false) => format!("(SELECT *, unnest(array_distinct({})) AS {} FROM {from})", quoted(&unnest.column), quoted(&unnest.dimension)),
        _ => from.to_string(),
    }
}

pub(crate) fn build_partition_sql_ranges(
    spec: &RollupSpec, source: &str, from: &str, target: &str, project_id: &str, date: &str, ranges: &[(i64, i64)],
) -> anyhow::Result<String> {
    let (select_dimensions, projection) = bucketed_projection(spec, from != source)?;
    let source = &unnested(spec, from, from != source);
    let group_by = (1..=1 + spec.dimensions.len()).join(", ");

    let partition = format!("project_id = {} AND date = {}", sql_literal(project_id), sql_literal(date));
    let rebuilt = format!("SELECT {projection} FROM {source} WHERE {partition}{}", rows_with(spec, from != source));
    if ranges.is_empty() {
        return Ok(format!("{rebuilt} GROUP BY {group_by}"));
    }
    // Half-open bounds, and the SAME range list drives both legs: the rebuilt and
    // carried-forward hours must partition the day exactly or a bucket is double
    // counted or dropped.
    let dirty =
        ranges.iter().map(|(start, end)| format!("(timestamp >= to_timestamp_micros({start}) AND timestamp < to_timestamp_micros({end}))")).join(" OR ");
    let carried = spec.measures.iter().map(|measure| &measure.name).join(", ");
    Ok(format!(
        "{rebuilt} AND ({dirty}) GROUP BY {group_by} \
         UNION ALL SELECT timestamp{select_dimensions}, {carried} FROM {target} WHERE {partition} AND NOT ({dirty})"
    ))
}

pub(crate) fn build_cohort_sql_range_mode(
    spec: &RollupSpec, from: &str, project_ids: &[String], date: &str, (start, end): (i64, i64), derived: bool,
) -> anyhow::Result<String> {
    if project_ids.is_empty() {
        anyhow::bail!("rollup cohort has no projects");
    }
    let (_, projection) = bucketed_projection(spec, derived)?;
    let group_by = (1..=2 + spec.dimensions.len()).join(", ");
    let projects = project_ids.iter().map(|project| sql_literal(project)).join(", ");
    Ok(format!(
        "SELECT project_id, {projection} \
         FROM {} WHERE project_id IN ({projects}) AND date = {} AND timestamp >= to_timestamp_micros({start}) AND timestamp < to_timestamp_micros({end}){} \
         GROUP BY {group_by}",
        unnested(spec, from, derived),
        sql_literal(date),
        rows_with(spec, derived)
    ))
}

/// The ` AND col IS NOT NULL` a raw build reads under [`RollupSpec::rows_with`]. A derived
/// build reads its base tier, which already applied it.
fn rows_with(spec: &RollupSpec, derived: bool) -> String {
    spec.rows_with.as_deref().filter(|_| !derived).map_or_else(String::new, |column| format!(" AND {} IS NOT NULL", quoted(column)))
}

/// FROZEN HASH: this IS the persisted bucket id in rollup slices, so changing
/// the hasher orphans every rollup ever written.
fn generated_bucket_id(bucket: i64, grain: i64, generation: &str, dimensions: &[datafusion::scalar::ScalarValue]) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (bucket, grain, generation).hash(&mut hasher);
    dimensions.len().hash(&mut hasher);
    dimensions.iter().for_each(|dimension| format!("{dimension:?}").hash(&mut hasher));
    format!("{bucket}-{:016x}", hasher.finish())
}

/// Convert aggregate batches into rows for the generated rollup schema.
///
/// The aggregate output carries `timestamp`, the configured dimensions and the
/// measures; remaining target fields are identity or partition fields. Arrays
/// are cast only at the target boundary so digest state and non-string
/// dimensions keep their types.
pub fn to_rollup_batches(
    spec: &RollupSpec, source: &str, project_id: &str, date: &str, generation: &str, aggregated: &[arrow::record_batch::RecordBatch],
) -> anyhow::Result<Vec<arrow::record_batch::RecordBatch>> {
    shape_batches(spec, source, project_id, date, generation, aggregated, false)
}

fn shape_batches(
    spec: &RollupSpec, source: &str, project_id: &str, date: &str, generation: &str, aggregated: &[arrow::record_batch::RecordBatch], merged: bool,
) -> anyhow::Result<Vec<arrow::record_batch::RecordBatch>> {
    use arrow::{
        array::{Array, ArrayRef, Date32Array, StringViewBuilder, TimestampMicrosecondArray},
        compute::kernels::cast::cast,
        datatypes::DataType,
    };
    use datafusion::{common::Result as DFResult, scalar::ScalarValue};
    use std::sync::Arc;

    let target = spec.table_name(source);
    let schema = crate::schema::get_schema(&target).ok_or_else(|| anyhow::anyhow!("{target} schema missing"))?.schema_ref();
    let epoch = chrono::NaiveDate::from_ymd_opt(1970, 1, 1).ok_or_else(|| anyhow::anyhow!("invalid Unix epoch date"))?;
    let date_days = chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d")?.signed_duration_since(epoch).num_days();
    let date_days = i32::try_from(date_days).map_err(|_| anyhow::anyhow!("rollup date `{date}` is outside Date32"))?;
    let grain = spec.grain_micros().ok_or_else(|| anyhow::anyhow!("invalid rollup grain `{}`", spec.grain))?;
    let now = crate::support::now_micros();

    aggregated
        .iter()
        .filter(|batch| batch.num_rows() > 0)
        .map(|batch| {
            let rows = batch.num_rows();
            let timestamp = batch.column_by_name("timestamp").ok_or_else(|| anyhow::anyhow!("rollup aggregate is missing timestamp"))?;
            let timestamp = cast(timestamp, &DataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, Some("UTC".into())))?;
            let timestamps = timestamp
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| anyhow::anyhow!("rollup aggregate timestamp cannot cast to microseconds"))?;
            anyhow::ensure!(timestamps.null_count() == 0, "rollup aggregate timestamp is null");
            let dimension_columns = spec
                .dimensions
                .iter()
                .map(|name| -> anyhow::Result<_> {
                    let col = batch.column_by_name(name).ok_or_else(|| anyhow::anyhow!("rollup aggregate is missing dimension `{name}`"))?;
                    // Bucket ids include the Arrow type. Skipping the merge must preserve its target-schema cast.
                    Ok(if merged { cast(col, schema.field_with_name(name)?.data_type())? } else { Arc::clone(col) })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            let mut ids = StringViewBuilder::with_capacity(rows);
            for row in 0..rows {
                let values = dimension_columns.iter().map(|column| ScalarValue::try_from_array(column, row)).collect::<DFResult<Vec<_>>>()?;
                ids.append_value(generated_bucket_id(timestamps.value(row), grain, generation, &values));
            }

            let columns = schema
                .fields()
                .iter()
                .map(|field| -> anyhow::Result<ArrayRef> {
                    let array: ArrayRef = match field.name().as_str() {
                        "project_id" => ScalarValue::new_utf8view(project_id).to_array_of_size(rows)?,
                        "timestamp" => Arc::clone(&timestamp),
                        "date" => Arc::new(Date32Array::from_value(date_days, rows)),
                        "id" => Arc::new(ids.finish()),
                        "updated_at" => Arc::new(TimestampMicrosecondArray::from_value(now, rows).with_timezone("UTC")),
                        "deleted" => ScalarValue::Boolean(Some(false)).to_array_of_size(rows)?,
                        "rollup_generation" => ScalarValue::new_utf8view(generation).to_array_of_size(rows)?,
                        name if spec.measures.iter().any(|measure| measure.name == name) => {
                            batch.column_by_name(name).cloned().ok_or_else(|| anyhow::anyhow!("rollup aggregate is missing `{name}`"))?
                        }
                        name if let Some(i) = spec.dimensions.iter().position(|dimension| dimension == name) => Arc::clone(&dimension_columns[i]),
                        name => anyhow::bail!("generated rollup schema has unsupported field `{name}`"),
                    };
                    Ok(if array.data_type() == field.data_type() { array } else { cast(&array, field.data_type())? })
                })
                .collect::<anyhow::Result<Vec<_>>>()?;
            Ok(arrow::record_batch::RecordBatch::try_new(Arc::clone(&schema), columns)?)
        })
        .collect()
}

/// Split a cohort aggregate by its output `project_id` and shape each project
/// with its own generation. The aggregate must retain `project_id` as a group
/// key; synthesizing it from the cohort request would mix tenant identities.
pub(crate) fn to_rollup_batches_by_project(
    spec: &RollupSpec, source: &str, date: &str, generations: &HashMap<String, String>, aggregated: &[arrow::record_batch::RecordBatch], merged: bool,
) -> anyhow::Result<HashMap<String, Vec<arrow::record_batch::RecordBatch>>> {
    let mut grouped: HashMap<String, Vec<arrow::record_batch::RecordBatch>> = HashMap::new();
    for batch in aggregated {
        for (project, slice) in crate::database::partition_projects(batch.clone(), None)? {
            let generation = generations.get(&project).ok_or_else(|| anyhow::anyhow!("cohort output contains unexpected project `{project}`"))?;
            let shaped = shape_batches(spec, source, &project, date, generation, &[slice], merged)?;
            grouped.entry(project).or_default().extend(shaped);
        }
    }
    Ok(grouped)
}

/// How a measure's per-leg partial states combine into the query's answer.
///
/// Serves both shapes: over measure columns when the rollup answers alone, and
/// over the union's state aliases when a raw leg is present. Sound only because
/// every variant is associative over a *partition* of the row set, which
/// [`interior`] guarantees.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Merge {
    Count,
    Sum,
    Min,
    Max,
    Avg,
    TDigest,
    /// A distinct-count sketch. Like `TDigest`, the query's output IS the folded
    /// state; `distinct_count` reads the number out of it above the aggregate.
    Hll,
    /// A sketch built on the tier's copy of a DIMENSION rather than read from a
    /// stored measure. A sketch ignores multiplicity, so the tier's rows (one per
    /// value present) sketch to exactly the raw one.
    DimensionHll,
    /// Earliest value in the window. Two states — value and the timestamp of the
    /// row it came from — since "earliest" is not recoverable from the value alone.
    First,
    /// An apdex numerator, `sum(CASE WHEN d <= a THEN 1.0 WHEN d <= b THEN 0.5 ELSE 0 END)`
    /// with `a <= b`, from the cumulative counts `d <= a` and `d <= b`: `0.5·both`, since
    /// the satisfied band lies inside the tolerating one.
    Apdex,
}

impl Merge {
    /// State columns consumed, in order. `Avg` carries sum and count apart —
    /// an average is not a state, and the union would average two averages.
    const fn arity(self) -> usize {
        if matches!(self, Self::Avg | Self::First | Self::Apdex) { 2 } else { 1 }
    }

    /// The associative operator that folds one state column across legs.
    const fn partial_op(self) -> &'static str {
        match self {
            Self::Min => "MIN",
            Self::Max => "MAX",
            Self::TDigest => "tdigest_merge",
            Self::Hll | Self::DimensionHll => "hll_merge",
            // Exhaustive on purpose: a new state-carrying variant must name its
            // operator rather than silently folding with SUM.
            Self::Count | Self::Sum | Self::Avg | Self::First | Self::Apdex => "SUM",
        }
    }

    /// One partial-state expression per stored column, for the rollup leg.
    /// `First` is the exception: the value is picked BY the companion timestamp,
    /// and the companion is minimised.
    fn partial_states(self, columns: &[String]) -> Vec<String> {
        match (self, columns) {
            (Self::First, [value, at]) => vec![format!("first_value({value} ORDER BY {at} NULLS LAST)"), format!("MIN({at})")],
            // Same `arity()` contract `sql` enforces: folding a mis-arity First into SUM would
            // silently produce a different aggregate.
            (Self::First, _) => unreachable!("first needs (value, companion), got {}", columns.len()),
            (Self::DimensionHll, _) => columns.iter().map(|column| format!("hll_agg({column})")).collect(),
            _ => columns.iter().map(|column| format!("{}({column})", self.partial_op())).collect(),
        }
    }

    /// Combine `states` into the query's output value.
    fn sql(self, states: &[String]) -> String {
        match (self, states) {
            (Self::Count, [count]) => format!("COALESCE(SUM({count}), 0)"),
            (Self::Apdex, [satisfied, tolerated]) => format!("(0.5 * CAST(SUM({satisfied}) AS DOUBLE) + 0.5 * CAST(SUM({tolerated}) AS DOUBLE))"),
            // CAST the dividend, not the result: both states are Int64, so
            // dividing first truncates.
            (Self::Avg, [sum, count]) => {
                format!("CASE WHEN COALESCE(SUM({count}), 0) = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(SUM({sum}) AS DOUBLE) / CAST(SUM({count}) AS DOUBLE) END")
            }
            // Single-state variants fold with the same operator the rollup leg used.
            (Self::Sum | Self::Min | Self::Max | Self::TDigest | Self::Hll | Self::DimensionHll, [state]) => format!("{}({state})", self.partial_op()),
            // `NULLS LAST`: a leg that matched nothing contributes a NULL pair
            // and must lose to any leg that matched something.
            (Self::First, [value, at]) => format!("first_value({value} ORDER BY {at} NULLS LAST)"),
            // `arity()` fixes the state count per variant.
            _ => unreachable!("merge {self:?} built with {} states", states.len()),
        }
    }

    /// The answer straight off tier rows, when the rollup owns the whole window.
    fn rollup_sql(self, columns: &[String]) -> String {
        if self == Self::DimensionHll { self.partial_states(columns).concat() } else { self.sql(columns) }
    }
}

/// One output aggregate, resolved against the declared rollup.
#[derive(Debug)]
struct RoutedMeasure {
    alias: String,
    merge: Merge,
    /// Rollup-table measure columns, one per state, in `merge` order.
    measures: Vec<String>,
    /// Raw-leg aggregate SQL, one per state, in `merge` order.
    raw: Vec<String>,
}

/// A sliver of certified interior is worse than the raw plan it replaces: the
/// union costs a second scan, a second aggregation and a barrier.
const MIN_INTERIOR_FRACTION: i64 = 5;
const MIN_INTERIOR_BUCKETS: i64 = 2;

pub(crate) const fn floor_grain(value: i64, grain: i64) -> i64 {
    value - value.rem_euclid(grain)
}

pub(crate) const fn ceil_grain(value: i64, grain: i64) -> i64 {
    let remainder = value.rem_euclid(grain);
    if remainder == 0 { value } else { value + (grain - remainder) }
}

/// The grain-aligned `[a, b)` the rollup leg may own inside `[lo, hi)`, or
/// `None` when the raw plan should be left alone.
///
/// `horizon` is the exclusive bound of the certified, buffer-free prefix. Both
/// endpoints snap to a grain boundary: a rollup row is indivisible, so off-grain
/// the legs double count a bucket or drop one, undetectably.
#[cfg(test)]
pub(crate) fn interior(lo: i64, hi: i64, grain: i64, horizon: i64) -> Option<(i64, i64)> {
    interiors(lo, hi, grain, horizon, &[(lo, hi)]).into_iter().next()
}

/// Every grain-aligned range the rollup may own inside `[lo, hi)`.
///
/// `covered` is the set of ranges whose coverage was proved current, ascending;
/// `horizon` caps them all, because a row still in the MemBuffer is missing from
/// EVERY rollup partition regardless of which dates are certified. Taking a set
/// rather than a prefix keeps one stale day from discarding every day after it.
pub(crate) fn interiors(lo: i64, hi: i64, grain: i64, horizon: i64, covered: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let capped = hi.min(horizon);
    let ranges: Vec<(i64, i64)> = covered
        .iter()
        .filter_map(|(start, end)| {
            let (start, end) = (ceil_grain((*start).max(lo), grain), floor_grain((*end).min(capped), grain));
            debug_assert!(start.rem_euclid(grain) == 0 && end.rem_euclid(grain) == 0, "interior endpoints must be grain-aligned");
            // A run too short to hold whole buckets goes back to the raw leg.
            (end.saturating_sub(start) >= MIN_INTERIOR_BUCKETS.saturating_mul(grain)).then_some((start, end))
        })
        .collect();
    // The floor applies to the TOTAL, not to each run, and is measured against
    // the window the QUERY asked for, never the horizon-capped one.
    let total: i64 = ranges.iter().map(|(start, end)| end - start).sum();
    if total < hi.saturating_sub(lo) / MIN_INTERIOR_FRACTION { Vec::new() } else { ranges }
}

/// The upper bound of a window the query left open. `i64::MAX` so it compares
/// above every real timestamp and `complement` needs no special case; `range_sql`
/// renders that one range without an upper bound.
pub(crate) const OPEN_END: i64 = i64::MAX;

/// The `num_records` sum over only the files lying wholly below `bound` — the
/// read half of `TAG_SOURCE_ROWS_BELOW`.
///
/// THE RULE MUST MATCH `partition_stats_bounded` EXACTLY: a file is excluded iff
/// its max timestamp is KNOWN and reaches the bound. A file with no statistics is
/// therefore counted on BOTH sides, and the two still agree; a straddler is
/// excluded wholesale on both sides for the same reason. Symmetry is the whole
/// soundness argument, so any drift between the two rules is a correctness bug,
/// not a tuning one.
pub(crate) fn rows_below(files: &[(Option<i64>, i64)], bound: i64) -> Option<u64> {
    u64::try_from(files.iter().filter(|(max_ts, _)| !max_ts.is_some_and(|hi| hi >= bound)).map(|(_, rows)| rows).sum::<i64>()).ok()
}

/// A row witness re-stamped across a landed rewrite of `inputs` into `outputs`,
/// over the partition as it now stands (`live`), all counted by [`rows_below`]
/// (`bound = i64::MAX` is the whole partition). `Some` only when `held` proves
/// the state WITHOUT the rewrite — `live` minus `outputs` plus `inputs` — so a
/// witness taken after the commit is never carried twice and a stale one never
/// turns valid.
pub(crate) fn carried_witness(
    held: u64, live: &[(Option<i64>, i64)], inputs: &[(Option<i64>, i64)], outputs: &[(Option<i64>, i64)], bound: i64,
) -> Option<u64> {
    let [now, inputs, outputs] = [live, inputs, outputs].map(|files| rows_below(files, bound));
    (i128::from(held) == i128::from(now?) + i128::from(inputs?) - i128::from(outputs?)).then_some(now?)
}

/// May a date's slice coverage be read from the tier at all?
///
/// `witnesses` is each covering slice's record of how many rows the DATE
/// partition held when it was built; `current` is how many it holds now. Both
/// must be `PartitionStats::rows` (the add-action `num_records` sum). Witnesses
/// are never SUMMED — each is a snapshot of the WHOLE date — and equality is
/// two-sided. A slice with no witness is refused.
pub(crate) fn slice_coverage_agrees(witnesses: &[Option<u64>], current: Option<u64>) -> bool {
    let files = current.map(|rows| [SourceFile { min_ts: None, max_ts: None, rows }]);
    let source = LiveSource { files: files.as_ref().map(|files| &files[..]), logical: None };
    !witnesses.is_empty() && witnesses.iter().all(|witness| verify_slice_witness(witness.map(SliceWitness::Physical), source) == WitnessVerdict::Valid)
}

/// One live file of a rollup SOURCE partition, as the Delta add-actions describe
/// it — not [`LiveFile`], which is a file of the tier the source feeds.
///
/// `min_ts`/`max_ts` are `None` when the file carries no timestamp statistic.
/// That is not "spans nothing": it cannot be placed relative to a slice bound,
/// so a bounded witness must refuse rather than guess.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SourceFile {
    pub min_ts: Option<i64>,
    /// INCLUSIVE, like a Delta file statistic and unlike `TimeSlice::end`.
    pub max_ts: Option<i64>,
    /// The add action's `num_records` — PHYSICAL, so it counts tombstones and
    /// superseded merge-on-read versions.
    pub rows: u64,
}

/// What a rollup slice recorded about its source partition at build time.
///
/// Versioned because the shapes are not comparable: a witness recorded under one
/// variant can only ever be re-proved under the same variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SliceWitness {
    /// v1, what `TAG_SOURCE_ROWS` holds: the WHOLE partition's `num_records` sum,
    /// unbounded — any ingest anywhere in the day moves it.
    Physical(u64),
    /// v2: `num_records` summed over the live files lying WHOLLY BELOW the
    /// slice's `covered_through`, so ingest past the bound does not perturb it.
    #[allow(dead_code)]
    PhysicalBelow { rows: u64, bound: i64 },
    /// v3: the exact LOGICAL row count of `[lo, hi)` — deduped and
    /// tombstone-aware. Invariant under rewrites that preserve logical content.
    #[allow(dead_code)]
    Logical { rows: u64, lo: i64, hi: i64 },
}

/// The live facts a witness may be re-proved against.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LiveSource<'a> {
    /// The source partition's live files. `None` when the Delta log could not be
    /// read, which is an absence of evidence, never a disagreement.
    pub files: Option<&'a [SourceFile]>,
    /// `(lo, hi, rows)` — an exact logical row count and the range it was taken
    /// over, when a logical-count index is resident and current for this
    /// partition. `None` when there is no index to ask.
    pub logical: Option<(i64, i64, u64)>,
}

/// Three-valued on purpose. `Stale` is a proven disagreement; `Unverifiable` is
/// an absence of evidence. Both keep the range off the tier, but they demand
/// opposite work: `Stale` needs a rebuild, `Unverifiable` needs the evidence to
/// exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WitnessVerdict {
    Valid,
    Stale,
    Unverifiable,
}

/// Re-prove one slice's witness against the source partition as it stands now.
///
/// Straddle rule, the soundness argument for `PhysicalBelow`: Delta statistics
/// are per FILE, so a file with rows on both sides of the bound cannot be split
/// by arithmetic and poisons the whole witness.
pub(crate) fn verify_slice_witness(witness: Option<SliceWitness>, source: LiveSource<'_>) -> WitnessVerdict {
    let verdict = |expected: u64, actual: u64| if expected == actual { WitnessVerdict::Valid } else { WitnessVerdict::Stale };
    let (Some(witness), Some(files)) = (witness, source.files) else { return WitnessVerdict::Unverifiable };
    match witness {
        SliceWitness::Physical(rows) => verdict(rows, files.iter().fold(0, |sum, file| sum.saturating_add(file.rows))),
        SliceWitness::PhysicalBelow { rows, bound } => files
            .iter()
            .try_fold(0u64, |below, file| match (file.min_ts, file.max_ts) {
                (Some(min_ts), Some(max_ts)) if !(min_ts < bound && max_ts >= bound) => {
                    Ok(if max_ts < bound { below.saturating_add(file.rows) } else { below })
                }
                _ => Err(WitnessVerdict::Unverifiable),
            })
            .map_or_else(std::convert::identity, |below| verdict(rows, below)),
        // The range must match: a count over a DIFFERENT window is not evidence.
        SliceWitness::Logical { rows, lo, hi } => match source.logical {
            Some((live_lo, live_hi, live)) if (live_lo, live_hi) == (lo, hi) => verdict(rows, live),
            _ => WitnessVerdict::Unverifiable,
        },
    }
}

/// `[lo, hi)` minus `ranges` — the raw leg's share.
///
/// `ranges` must be ascending and disjoint (`interiors` guarantees it). Bounds
/// are half-open and come from the SAME list that drives the rollup leg, so the
/// two partition `[lo, hi)` exactly.
pub(crate) fn complement(lo: i64, hi: i64, ranges: &[(i64, i64)]) -> Vec<(i64, i64)> {
    // The `(hi, hi)` sentinel emits the trailing gap.
    ranges
        .iter()
        .chain(std::iter::once(&(hi, hi)))
        .scan(lo, |cursor, &(start, end)| {
            let gap = (*cursor < start).then_some((*cursor, start));
            *cursor = (*cursor).max(end);
            Some(gap)
        })
        .flatten()
        .collect()
}

/// [`complement`] for a coverage set that is neither sorted nor disjoint —
/// slice coverage arrives in hash order and its ranges overlap freely.
pub(crate) fn uncovered(lo: i64, hi: i64, mut ranges: Vec<(i64, i64)>) -> Vec<(i64, i64)> {
    ranges.retain_mut(|range| {
        *range = (range.0.max(lo), range.1.min(hi));
        range.0 < range.1
    });
    ranges.sort_unstable();
    complement(lo, hi, &ranges)
}

pub(crate) fn hybrid_branch_count(lo: i64, hi: i64, ranges: &[(i64, i64)]) -> usize {
    ranges.len().saturating_add(complement(lo, hi, ranges).len())
}

/// Which projects the ROLLUP leg may answer for, and which must be read raw
/// across the whole window because their coverage was not proved. Splitting
/// rather than intersecting keeps one uncovered project from sending every
/// other project to a raw scan.
#[derive(Debug, Default)]
pub(crate) struct ProjectSplit {
    /// `None` means every project the query reads — the pinned case, or a
    /// cross-project query where all of them proved coverage.
    pub covered: Option<Vec<String>>,
    /// Read raw over the WHOLE window. Disjoint from `covered` by construction.
    pub raw_only: Vec<String>,
}

/// A generation may supply states only for the source interval that proved it.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct GenerationRange {
    pub project: String,
    pub date: String,
    pub generation: String,
    pub range: (i64, i64),
}

/// Coalesce proof fragments without granting coverage across a hole or identity.
pub(crate) fn merge_generation_ranges(mut ranges: Vec<GenerationRange>) -> Vec<GenerationRange> {
    ranges.sort_unstable();
    // dedup_by passes the later element first; extend the retained range in place.
    ranges.dedup_by(|right, left| {
        if left.project == right.project && left.date == right.date && left.generation == right.generation && right.range.0 <= left.range.1 {
            left.range.1 = left.range.1.max(right.range.1);
            true
        } else {
            false
        }
    });
    ranges
}

#[derive(Debug)]
pub(crate) struct RoutedRollup {
    pub source: String,
    /// The project the query pinned with `project_id = '…'`, or `None` when it
    /// GROUPS BY project_id instead. `None` means the rewrite reads every
    /// project's rollup rows, so coverage must hold for every project with
    /// source data in the window.
    pub project_id: Option<String>,
    pub lo: i64,
    pub hi: i64,
    /// The query gave no upper bound and `hi` is a plan-time stand-in. The
    /// interior may use it; the trailing raw range may NOT, or the rewrite drops
    /// every row after it — the newest rows.
    open_end: bool,
    pub period_edges: Vec<(i64, i64)>,
    pub grain: i64,
    pub target: String,
    /// The `Aggregate` node this route replaces, verbatim; the caller substitutes
    /// the rewrite for exactly this node and leaves nodes above it alone.
    pub matched: datafusion::logical_expr::LogicalPlan,
    /// A `COUNT` over the promoted row filter, carried through the legs but NOT
    /// selected: it only powers the `HAVING` that reproduces group elimination.
    guard: Option<RoutedMeasure>,
    row_filters: Vec<String>,
    /// `row_filters` as the RAW source spells them: an unnest tier's `dim = x` is
    /// `array_has(column, x)` there, since the element dimension is no source column.
    raw_row_filters: Vec<String>,
    /// What the raw legs read: the source, or for a query that unnests, the source with
    /// one row per element so its element dimension is a column there too.
    raw_from: String,
    /// `(expression, output alias)`. Every expression is valid, and means the
    /// same thing, on BOTH tables — which is what lets the union share them.
    groups: Vec<(String, String)>,
    measures: Vec<RoutedMeasure>,
}

/// Quote a SQL identifier, escaping embedded `"` by doubling it.
pub(crate) fn quoted(alias: &str) -> String {
    format!("\"{}\"", alias.replace('"', "\"\""))
}

/// How a slice input collapses duplicate rows: `keys` identify a row, the
/// greatest `tiebreak` wins, and a true `tombstone` drops it.
pub(crate) struct SliceDedup<'a> {
    pub keys: &'a [String],
    pub tiebreak: Option<&'a str>,
    pub tombstone: Option<&'a str>,
}

/// Certified input still contains winning tombstones, unlike unversioned input.
pub(crate) enum SliceInput<'a> {
    Unversioned,
    Deduplicate(SliceDedup<'a>),
    Certified { tombstone: Option<&'a str> },
}

/// The identity a generated rollup tier is physically written with.
///
/// Partitions really do hold several versions of one `id`; the query path
/// collapses them via `DedupExec`. A maintenance read registers the tier
/// directly rather than through the routing table, so it must spell the same
/// identity out.
pub(crate) fn rollup_tier_dedup(schema: &crate::schema::TableSchema) -> Option<(Vec<String>, &'static str, Option<&str>)> {
    let has = |name: &str| schema.fields.iter().any(|field| field.name == name);
    (has("timestamp") && has("id") && has("updated_at"))
        .then(|| (vec!["timestamp".to_owned(), "id".to_owned()], "updated_at", schema.tombstone_column.as_deref()))
}

/// A live tier file, as the publish path's replace-set sees it. `slice` is
/// `None` for a file carrying no `timefusion.slice_*` tags — e.g. one a
/// delta-rs OPTIMIZE rewrote, which keeps only its own `sort_by` tag.
pub(crate) struct LiveFile<'a> {
    pub slice: Option<(i64, i64)>,
    pub project: Option<&'a str>,
    pub partition: Option<(&'a str, &'a str)>,
    /// Inclusive timestamp bounds from the file's own Delta statistics, which
    /// survive tag loss.
    pub stats: Option<(i64, i64)>,
}

/// The publication a replace-set is being computed for.
pub(crate) struct SlicePublish<'a> {
    pub project_id: &'a str,
    pub date: &'a str,
    pub slice: (i64, i64),
    pub rows: u64,
    /// Tagged slice ranges LIVE in this partition once this commit lands, this
    /// slice included. Their union proves an untagged file redundant when no
    /// single slice contains it.
    pub covered: &'a [(i64, i64)],
}

/// Whether this publication retires `file`.
///
/// A TAGGED file is retired when this slice CONTAINS it (containment, not
/// equality). An UNTAGGED file is retired only when this partition provably
/// reproduces it, by any of three proofs, cheapest first:
///
/// - the slice spans a WHOLE partition day;
/// - the file's own statistics place it inside this slice;
/// - the union of live tagged slices covers the file's statistics range — the
///   only proof that reaches a day split into slices none of which contains it.
///
/// All three require `rows > 0` (an empty rebuild means the untagged file may be
/// the only copy) and the file to be in this very partition.
pub(crate) fn slice_retires(file: &LiveFile<'_>, publish: &SlicePublish<'_>) -> bool {
    let (start, end) = publish.slice;
    match file.slice {
        // A file straddling the slice boundaries would otherwise stay live forever: its
        // overlap makes the cell unreadable, so the census re-mints the day, and neither
        // half contains it. Its own output proof does not change that (prod 2026-09-27:
        // proven 09-18 files looped seven days). It goes once the other live slices
        // reproduce its range.
        Some((file_start, file_end)) => {
            file.project == Some(publish.project_id)
                && ((file_start >= start && file_end <= end)
                    || (file_start < end
                        && file_end > start
                        && ranges_cover(
                            &publish.covered.iter().copied().filter(|range| *range != (file_start, file_end)).collect_vec(),
                            (file_start, file_end - 1),
                        )))
        }
        None => {
            publish.rows > 0
                && file.partition == Some((publish.project_id, publish.date))
                && (spans_whole_day(start, end) || file.stats.is_some_and(|(lo, hi)| (lo >= start && hi < end) || ranges_cover(publish.covered, (lo, hi))))
        }
    }
}

/// How many obsolete-generation refusals a derived unit must actually pay for.
///
/// A derived unit refuses a base file whose materialization generation is not
/// current. Demanding a rebuild for EVERY refusal livelocks when the refused
/// span is already reproduced by the selected files.
///
/// `refused` spans are INCLUSIVE of both ends (matching [`ranges_cover`]);
/// `None` is a file that will not say what it holds, and always counts.
///
/// ```
/// # use timefusion::rollup::unreproduced_refusals as unpaid;
/// const H: i64 = 3_600_000_000;
/// // One stale DAY-wide file over a day published as two halves: both halves
/// // are selected and tile the day, so refusing it costs nothing.
/// assert_eq!(unpaid(&[Some((0, 24 * H - 1))], &[(0, 12 * H), (12 * H, 24 * H)]), 0);
/// // A real hole: the selected files stop at noon, the refusal reaches past it.
/// assert_eq!(unpaid(&[Some((0, 24 * H - 1))], &[(0, 12 * H)]), 1);
/// // A gap anywhere in the middle is still a hole.
/// assert_eq!(unpaid(&[Some((0, 24 * H - 1))], &[(0, 6 * H), (7 * H, 24 * H)]), 1);
/// // A file that cannot say what it holds always counts — never assume empty.
/// assert_eq!(unpaid(&[None], &[(0, 24 * H)]), 1);
/// // Nothing selected reproduces nothing.
/// assert_eq!(unpaid(&[Some((0, H))], &[]), 1);
/// // Counts the refusals that are unpaid, not whether any refusal happened.
/// assert_eq!(unpaid(&[Some((0, H)), Some((20 * H, 30 * H))], &[(0, 24 * H)]), 1);
/// ```
pub fn unreproduced_refusals(refused: &[Option<(i64, i64)>], selected: &[(i64, i64)]) -> u64 {
    refused.iter().filter(|span| !span.is_some_and(|span| ranges_cover(selected, span))).count() as u64
}

/// Whether the union of `ranges` covers every instant in `[lo, hi]`.
///
/// `hi` is INCLUSIVE — it is a row's timestamp, straight from file statistics —
/// while a slice's end is exclusive, so a range must reach strictly past `hi`.
pub(crate) fn ranges_cover(ranges: &[(i64, i64)], (lo, hi): (i64, i64)) -> bool {
    // No range can reach strictly past `i64::MAX`, so that bound is never covered.
    let Some(bound) = hi.checked_add(1) else { return false };
    let clamped = ranges.iter().map(|&(start, end)| (start.max(lo).min(bound), end.max(lo).min(bound))).sorted().collect_vec();
    complement(lo, bound, &clamped).is_empty()
}

/// The sub-ranges of `untagged` that no live tagged slice covers — the exact
/// work that would close proof C for this partition. A partition with no tagged
/// ranges yields the untagged spans themselves.
///
/// Ends are EXCLUSIVE here, but a file's statistics `hi` is a row timestamp, so
/// callers pass `hi + 1`.
pub(crate) fn uncovered_gaps(untagged: &[(i64, i64)], tagged: &[(i64, i64)]) -> Vec<(i64, i64)> {
    let covered = tagged.iter().copied().sorted().collect_vec();
    // Clamping to the span keeps `complement`'s precondition (ascending, inside
    // `[lo, hi)`) while leaving the gap set unchanged.
    let gaps = untagged
        .iter()
        .flat_map(|&(lo, hi)| {
            let clamped = covered.iter().map(|&(start, end)| (start.max(lo).min(hi), end.max(lo).min(hi))).collect_vec();
            complement(lo, hi, &clamped)
        })
        .collect();
    // Adjacent holes are ONE hole, else a day tiled by many files yields a unit
    // per file. The coordinator still bisects a merged hole that does not fit.
    crate::write::mem_buffer::merge_ranges(gaps)
}

/// The units `enqueue_untagged_rebuilds` should actually queue for one
/// partition: gaps snapped to the claimable floor, then merged.
///
/// ALIGN, then merge — the order matters. Gaps come from row statistics, so two
/// holes either side of one file's last row are milliseconds apart: too little
/// to matter, too much for `merge_ranges` to bridge.
///
/// Where a live tagged slice already CONTAINS a gap, that slice is queued
/// instead; publishing the contained span would be refused by `covered_by_wider`.
pub(crate) fn rebuild_slices(gaps: Vec<(i64, i64)>, tagged: &[(i64, i64)], day_start: i64, day_end: i64) -> Vec<(i64, i64)> {
    let floor = crate::maintenance_coordinator::MIN_SLICE_MICROS;
    let aligned = gaps
        .into_iter()
        .filter_map(|(start, end)| {
            let (start, end) = tagged
                .iter()
                .filter(|(covering_start, covering_end)| *covering_start <= start && *covering_end >= end)
                .min_by_key(|(covering_start, covering_end)| covering_end - covering_start)
                .copied()
                .unwrap_or((start, end));
            // Clamp to the partition: a slice overrunning the day would select
            // another partition's files.
            let start = start.max(day_start).div_euclid(floor) * floor;
            let end = end.min(day_end).saturating_add(floor - 1).div_euclid(floor) * floor;
            (end > start).then_some((start.max(day_start), end.min(day_end)))
        })
        .collect();
    crate::write::mem_buffer::merge_ranges(aligned)
}

/// A slice covering exactly one UTC calendar day — the partition granularity.
const fn spans_whole_day(start: i64, end: i64) -> bool {
    start.rem_euclid(crate::maintenance_coordinator::DAY_MICROS) == 0 && end.saturating_sub(start) == crate::maintenance_coordinator::DAY_MICROS
}

/// The declared measures a build actually MATERIALIZES, for `TAG_MEASURES`.
///
/// A measure counts only if it survives both ways of becoming an all-NULL
/// column: a missing INPUT (`slice_input_sql` projects `NULL AS …`) and a
/// missing TARGET column (`cast_record_batch` drops it).
///
/// On the DERIVED side a schema check is not enough — hence `base_evidence`: a
/// derived cell may claim a measure only if every base cell it read proved it.
pub(crate) fn materialized_measures(
    spec: &RollupSpec, derived: bool, present: &HashSet<String>, target: &arrow::datatypes::Schema, base_evidence: Option<&HashSet<String>>,
) -> Vec<String> {
    spec.measures
        .iter()
        .filter(|measure| {
            let input = if derived { Some(measure.name.as_str()) } else { measure.column.as_deref() };
            input.is_none_or(|column| present.contains(column))
                && (!derived || base_evidence.is_none_or(|proven| proven.contains(&measure.name)))
                && target.column_with_name(&measure.name).is_some()
        })
        .map(|measure| measure.name.clone())
        .collect()
}

/// What the base cells feeding a derived slice ALL prove they hold, for
/// `materialized_measures`.
///
/// `None` per cell is a cell with no `TAG_MEASURES` evidence, resolved as
/// `measures_available(None)` does — everything except
/// `MEASURES_ABSENT_FROM_LEGACY_CELLS`, since "proves nothing" would zero the
/// intersection for every derived cell over a legacy base.
///
/// `None` overall means no base cell overlapped the slice; vacuously permissive
/// because the base-coverage gate already retries on a real hole.
pub(crate) fn base_measure_evidence<'a>(spec: &RollupSpec, cells: impl Iterator<Item = Option<&'a HashSet<String>>>) -> Option<HashSet<String>> {
    cells.map(|held| held_measures(spec, held)).reduce(|left, right| &left & &right)
}

/// What a cell's evidence proves it holds; `None` is a legacy cell, resolved as
/// `measures_available(None)` does.
fn held_measures(spec: &RollupSpec, held: Option<&HashSet<String>>) -> HashSet<String> {
    held.cloned().unwrap_or_else(|| {
        spec.measures.iter().map(|measure| measure.name.clone()).filter(|name| !MEASURES_ABSENT_FROM_LEGACY_CELLS.contains(&name.as_str())).collect()
    })
}

/// Whether a cell lacks any of `wanted` — the census re-mints such a cell,
/// since nothing else rebuilds one whose input never moves.
pub(crate) fn measures_short<'a>(spec: &RollupSpec, held: Option<&HashSet<String>>, mut wanted: impl Iterator<Item = &'a String>) -> bool {
    let held = held_measures(spec, held);
    wanted.any(|name| !held.contains(name))
}

/// A series key shared by both identities keeps all versions of a point and
/// every point in its aggregate together. Other groups can cross shards and
/// need a second aggregate over their partial states.
pub(crate) fn slice_shards(source: &crate::schema::TableSchema, spec: &RollupSpec, derived: bool, shards: u64) -> (impl Iterator<Item = String>, bool) {
    let has_series = |keys: &[String]| keys.iter().any(|key| key == "series_id");
    let by_series = !derived && has_series(&source.dedup_keys) && has_series(&spec.dimensions);
    let key = if by_series {
        "series_id".to_owned()
    } else {
        let keys = if derived || source.dedup_keys.is_empty() {
            ["project_id", "timestamp"].into_iter().chain(spec.dimensions.iter().map(String::as_str)).collect_vec()
        } else {
            source.dedup_keys.iter().map(String::as_str).collect_vec()
        };
        let columns = keys.into_iter().map(|name| format!("CAST({} AS VARCHAR)", quoted(name))).join(", ");
        format!("concat_ws(chr(31), {columns})")
    };
    let predicates =
        (0..shards).map(move |i| if shards == 1 { String::new() } else { format!(" AND hash_bucket(arrow_cast({key}, 'Utf8View'), {shards}) = {i}") });
    (predicates, shards > 1 && !by_series)
}

/// The SELECT a rollup slice reads its input through, collapsing duplicates
/// when `input` requires winner selection.
///
/// `schema` describes whatever is registered as `raw` — for a DERIVED tier that
/// is the BASE TIER, not the raw source. Unversioned input emits a bare
/// `SELECT *`, so the aggregate above would SUM a tier's superseded versions.
///
/// `present` is the PHYSICAL column set of the registered provider, not the
/// synthesized schema; a column it lacks is projected NULL.
pub(crate) fn slice_input_sql(
    schema: &crate::schema::TableSchema, input: SliceInput<'_>, raw: &str, project_id: &str, (start, end): (i64, i64), shard_predicate: &str,
    present: Option<&HashSet<String>>,
) -> String {
    let window = format!(
        "WHERE project_id = {} AND timestamp >= to_timestamp_micros({start}) AND timestamp < to_timestamp_micros({end}){shard_predicate}",
        sql_literal(project_id)
    );
    let projected = |field: &crate::schema::FieldDef| match present {
        Some(present) if !present.contains(&field.name) => format!("NULL AS {}", quoted(&field.name)),
        _ => quoted(&field.name),
    };
    let missing = |name: &str| present.is_some_and(|present| !present.contains(name));
    let (dedup, clean_tombstone) = match input {
        SliceInput::Unversioned => (None, None),
        SliceInput::Deduplicate(dedup) => (Some(dedup), None),
        SliceInput::Certified { tombstone } => (None, tombstone),
    };
    let Some(dedup) = dedup.filter(|dedup| !dedup.keys.is_empty()) else {
        // `SELECT *` returns only what the provider has, so it cannot stand in
        // once anything is missing.
        let sql = match schema.fields.iter().any(|field| missing(&field.name)) {
            true => format!("SELECT {} FROM {raw} {window}", schema.fields.iter().map(&projected).join(", ")),
            false => format!("SELECT * FROM {raw} {window}"),
        };
        return match clean_tombstone.filter(|field| !missing(field)) {
            Some(field) => format!("SELECT * FROM ({sql}) WHERE COALESCE({}, false) = false", quoted(field)),
            None => sql,
        };
    };
    // The WHERE pins `project_id`, and the provider serves it dictionary-encoded:
    // read through the sort, every merge re-interleaves its dictionaries.
    let inner = schema
        .fields
        .iter()
        .map(|field| match field.name == "project_id" {
            true => format!("{} AS {}", sql_literal(project_id), quoted(&field.name)),
            false => projected(field),
        })
        .join(", ");
    let columns = schema.fields.iter().map(|field| quoted(&field.name)).join(", ");
    let keys = dedup.keys.iter().map(|field| quoted(field)).join(", ");
    let order = dedup.tiebreak.map_or_else(|| keys.clone(), |field| format!("{} DESC NULLS LAST", quoted(field)));
    let tombstone = dedup.tombstone.map_or_else(String::new, |field| format!(" AND COALESCE({}, false) = false", quoted(field)));
    format!(
        "SELECT {columns} FROM (SELECT {inner}, ROW_NUMBER() OVER (PARTITION BY {keys} ORDER BY {order}) AS __tf_rn FROM {raw} \
         {window}) WHERE __tf_rn = 1{tombstone}"
    )
}

/// Measures a cell WITHOUT `TAG_MEASURES` is known not to hold, and is refused for.
///
/// A bridge for cells written before `TAG_MEASURES` existed. ADD AN ENTRY
/// whenever a measure is declared on a spec before the cells predating it are
/// rebuilt; delete the constant once every cell carries the tag.
const MEASURES_ABSENT_FROM_LEGACY_CELLS: [&str; 8] = [
    "duration_digest",
    "service_name_hll",
    "rum_pageview_count",
    "rum_error_count",
    "rum_session_count",
    "rum_session_hll",
    "rum_pageview_duration_count",
    "rum_pageview_duration_digest",
];

impl RoutedRollup {
    pub(crate) fn interiors(&self, horizon: i64, covered: &[(i64, i64)]) -> Vec<(i64, i64)> {
        let select = |ranges: &[(i64, i64)]| interiors(self.lo, self.hi, self.grain, horizon, ranges);
        if self.period_edges.is_empty() { select(covered) } else { select(&uncovered_gaps(covered, &self.period_edges)) }
    }

    /// Every tier column this rewrite reads a state out of, the `HAVING` guard
    /// included — a cell missing the guard drops groups, not just a column.
    pub(crate) fn needed_measure_columns(&self) -> impl Iterator<Item = &str> {
        self.measures
            .iter()
            .chain(self.guard.iter())
            .filter(|measure| measure.merge != Merge::DimensionHll)
            .flat_map(|measure| measure.measures.iter().map(String::as_str))
    }

    /// Whether a cell whose materialized measures are `have` may serve this
    /// query. `None` is a legacy cell carrying no `TAG_MEASURES`.
    pub(crate) fn measures_available(&self, have: Option<&HashSet<String>>) -> bool {
        match have {
            Some(have) => self.needed_measure_columns().all(|column| have.contains(column)),
            None => self.needed_measure_columns().all(|column| !MEASURES_ABSENT_FROM_LEGACY_CELLS.contains(&column)),
        }
    }

    /// A half-open range predicate. Only `>=`/`<` are emitted: an inclusive bound
    /// on either side of a shared boundary double counts a whole bucket.
    /// `OPEN_END` is a sentinel, not a timestamp — it renders as no upper bound.
    fn range_sql(&(start, end): &(i64, i64)) -> String {
        let upper = if end == OPEN_END { String::new() } else { format!(" AND timestamp < to_timestamp_micros({end})") };
        format!("(timestamp >= to_timestamp_micros({start}){upper})")
    }

    /// `GROUP BY 1, 2, …`, positional so it is valid whether the select list
    /// carries synthetic leg aliases or the query's own names.
    fn group_by(&self) -> String {
        if self.groups.is_empty() { String::new() } else { format!(" GROUP BY {}", (1..=self.groups.len()).join(", ")) }
    }

    /// One partial-aggregate SELECT over `ranges`. Aliases are synthetic
    /// (`__g0`, `__s1_0`) so a query alias can never collide with a state column.
    fn leg(&self, table: &str, ranges: &[(i64, i64)], extra: &str, projects: &str) -> String {
        let select = self
            .groups
            .iter()
            .enumerate()
            .map(|(index, (expression, _))| format!("{expression} AS __g{index}"))
            .chain(self.measures.iter().chain(self.guard.iter()).enumerate().flat_map(|(index, measure)| {
                let states = if table == self.target { measure.merge.partial_states(&measure.measures) } else { measure.raw.clone() };
                states.into_iter().enumerate().map(move |(state, sql)| format!("{sql} AS __s{index}_{state}"))
            }))
            .join(", ");
        let ranges = ranges.iter().map(Self::range_sql).join(" OR ");
        let filters = if table == self.target { &self.row_filters } else { &self.raw_row_filters };
        let row_filters = filters.iter().map(|filter| format!(" AND ({filter})")).collect::<String>();
        let group_by = self.group_by();
        format!("SELECT {select} FROM {table} WHERE {projects}({ranges}){extra}{row_filters}{group_by}")
    }

    /// `project_id IN (…) AND `, or `project_id = '…' AND ` when the split names
    /// no subset. Empty only when the query groups by project_id AND every
    /// project proved coverage.
    fn projects_in(&self, projects: Option<&[String]>) -> String {
        match projects {
            Some(list) => format!("project_id IN ({}) AND ", list.iter().map(|p| sql_literal(p)).join(", ")),
            None => self.project_id.as_deref().map_or_else(String::new, |project| format!("project_id = {} AND ", sql_literal(project))),
        }
    }

    /// The rewrite. `interiors` are the grain-aligned ranges the rollup leg owns;
    /// the raw leg owns their complement, so together they partition `[lo, hi)`
    /// with no gap and no overlap.
    pub fn sql(&self, generations: &[GenerationRange], interiors: &[(i64, i64)], split: &ProjectSplit) -> String {
        let predicate = generations
            .iter()
            .map(|GenerationRange { project, date, generation, range }| {
                let prefix = if self.project_id.is_none() { format!("project_id = {} AND ", sql_literal(project)) } else { String::new() };
                // States use bucket starts, even when a source slice starts
                // inside a bucket. `interiors` still excludes incomplete buckets.
                let buckets = Self::range_sql(&(floor_grain(range.0, self.grain), range.1));
                format!("({prefix}date = {} AND rollup_generation = {} AND {buckets})", sql_literal(date), sql_literal(generation))
            })
            .join(" OR ");
        let generations = format!(" AND ({})", if generations.is_empty() { "FALSE" } else { &predicate });
        // An open-ended window's raw leg must run to the sentinel, not the
        // stand-in `hi`, or the rewrite answers without the newest rows.
        let end = if self.open_end { OPEN_END } else { self.hi };
        let fringes = complement(self.lo, end, interiors);
        let rollup_projects = self.projects_in(split.covered.as_deref());
        // Unproved projects are read raw across the WHOLE window; with the covered
        // projects' interior and fringes that partitions (project x time) exactly.
        let raw_only_leg = (!split.raw_only.is_empty()).then(|| self.leg(&self.raw_from, &[(self.lo, end)], "", &self.projects_in(Some(&split.raw_only))));
        if fringes.is_empty() && raw_only_leg.is_none() {
            // Single leg: the rollup rows ARE the partial states.
            let select = self
                .groups
                .iter()
                .map(|(expression, alias)| format!("{expression} AS {}", quoted(alias)))
                .chain(self.measures.iter().map(|measure| format!("{} AS {}", measure.merge.rollup_sql(&measure.measures), quoted(&measure.alias))))
                .join(", ");
            let row_filters = self.row_filters.iter().map(|filter| format!(" AND ({filter})")).collect::<String>();
            let group_by = self.group_by();
            let having = self.guard.as_ref().map_or_else(String::new, |guard| format!(" HAVING {} > 0", guard.merge.sql(&guard.measures)));
            return format!(
                "SELECT {select} FROM {} WHERE {rollup_projects}({}){generations}{row_filters}{group_by}{having}",
                self.target,
                interiors.iter().map(Self::range_sql).join(" OR "),
            );
        }
        let outer = self
            .groups
            .iter()
            .enumerate()
            .map(|(index, (_, alias))| format!("__g{index} AS {}", quoted(alias)))
            .chain(self.measures.iter().enumerate().map(|(index, measure)| {
                let states = (0..measure.merge.arity()).map(|state| format!("__s{index}_{state}")).collect::<Vec<_>>();
                format!("{} AS {}", measure.merge.sql(&states), quoted(&measure.alias))
            }))
            .join(", ");
        let group_by = self.group_by();
        let having =
            self.guard.as_ref().map_or_else(String::new, |guard| format!(" HAVING {} > 0", guard.merge.sql(&[format!("__s{}_0", self.measures.len())])));
        // One raw leg PER fringe: scan pruners bound by the hull of a leg's time
        // filters, and fringes ORed into one leg span every interior between them.
        let legs = std::iter::once(self.leg(&self.target, interiors, &generations, &rollup_projects))
            .chain(fringes.iter().map(|fringe| self.leg(&self.raw_from, std::slice::from_ref(fringe), "", &rollup_projects)))
            .chain(raw_only_leg)
            .join(" UNION ALL ");
        format!("SELECT {outer} FROM ({legs}) AS rollup_union{group_by}{having}")
    }
}

fn unaliased(expr: &datafusion::logical_expr::Expr) -> &datafusion::logical_expr::Expr {
    match expr {
        datafusion::logical_expr::Expr::Alias(alias) => unaliased(&alias.expr),
        datafusion::logical_expr::Expr::Cast(cast) => unaliased(&cast.expr),
        expr => expr,
    }
}

/// The `CASE WHEN <probed> IS NOT NULL THEN <then> …` shape DataFusion's
/// simplifier leaves where the query said `coalesce`, as `(<probed>, <then>)`.
/// The single spelling of the shape; how narrowly `probed` is accepted is the
/// caller's decision.
fn null_guard_case(case: &datafusion::logical_expr::Case) -> Option<(&datafusion::logical_expr::Expr, &datafusion::logical_expr::Expr)> {
    let [(when, then)] = &case.when_then_expr[..] else { return None };
    case.expr.is_none().then_some(())?;
    let datafusion::logical_expr::Expr::IsNotNull(probed) = when.as_ref() else { return None };
    Some((probed.as_ref(), then.as_ref()))
}

/// A retained dimension filter can prove a COALESCE fallback unreachable.
/// Only top-level AND terms establish this fact; an OR or a nullable comparison
/// must keep its fallback and decline if that column is absent from the rollup.
fn simplify_filtered_group(
    expression: &datafusion::logical_expr::Expr, predicates: &[datafusion::logical_expr::Expr], dimensions: &[String],
) -> datafusion::common::Result<datafusion::logical_expr::Expr> {
    use datafusion::{
        common::tree_node::{Transformed, TreeNode},
        logical_expr::{Expr, Operator, utils::split_conjunction},
    };
    let non_null: std::collections::HashSet<_> = predicates
        .iter()
        .flat_map(split_conjunction)
        .filter_map(|term| match term {
            Expr::IsNotNull(expr) => match expr.as_ref() {
                Expr::Column(column) => Some(column.name.as_str()),
                _ => None,
            },
            Expr::BinaryExpr(binary) if binary.op == Operator::Eq => match (binary.left.as_ref(), binary.right.as_ref()) {
                (Expr::Column(column), Expr::Literal(value, _)) | (Expr::Literal(value, _), Expr::Column(column)) if !value.is_null() => {
                    Some(column.name.as_str())
                }
                _ => None,
            },
            _ => None,
        })
        .filter(|column| dimensions.iter().any(|dimension| dimension == column))
        .collect();
    expression
        .clone()
        .transform_up(|node| {
            let replacement = match &node {
                Expr::ScalarFunction(function) if function.name() == "coalesce" => {
                    function.args.first().filter(|first| column_name(first).is_some_and(|column| non_null.contains(column))).cloned()
                }
                Expr::Case(case) => null_guard_case(case)
                    .filter(|&(probed, _)| matches!(probed, Expr::Column(column) if non_null.contains(column.name.as_str())))
                    .map(|(_, then)| then.clone()),
                _ => None,
            };
            Ok(replacement.map_or_else(|| Transformed::no(node), Transformed::yes))
        })
        .map(|result| result.data)
}

/// Epoch extraction, optionally under an integer cast. Keep the function's SQL
/// name so rewrites preserve numeric EXTRACT versus floating date_part semantics.
///
/// Only `EPOCH` qualifies: every other field (`hour`, `dow`, …) is many-to-one
/// over buckets and would merge groups the raw path keeps apart. Only integer
/// casts qualify, being the ones whose SQL spelling reproduces exactly.
fn epoch_of(expr: &datafusion::logical_expr::Expr) -> Option<(&datafusion::logical_expr::Expr, Option<&'static str>, &str)> {
    use datafusion::logical_expr::Expr;
    let expr = if let Expr::Alias(alias) = expr { alias.expr.as_ref() } else { expr };
    let (expr, cast) = match expr {
        Expr::Cast(inner) => (
            inner.expr.as_ref(),
            Some(match inner.field.data_type() {
                arrow::datatypes::DataType::Int32 => "INT",
                arrow::datatypes::DataType::Int64 => "BIGINT",
                _ => return None,
            }),
        ),
        expr => (expr, None),
    };
    let Expr::ScalarFunction(function) = unaliased(expr) else { return None };
    (matches!(function.name(), "date_part" | "timefusion_extract_epoch")
        && function.args.len() == 2
        && string_literal(&function.args[0]).is_some_and(|field| field.eq_ignore_ascii_case("EPOCH")))
    .then(|| (&function.args[1], cast, function.name()))
}

fn column_name(expr: &datafusion::logical_expr::Expr) -> Option<&str> {
    match unaliased(expr) {
        datafusion::logical_expr::Expr::Column(column) => Some(&column.name),
        _ => None,
    }
}

fn string_literal(expr: &datafusion::logical_expr::Expr) -> Option<&str> {
    match unaliased(expr) {
        datafusion::logical_expr::Expr::Literal(
            datafusion::scalar::ScalarValue::Utf8(Some(value)) | datafusion::scalar::ScalarValue::Utf8View(Some(value)),
            _,
        ) => Some(value),
        _ => None,
    }
}

/// The literal that `column = '…'` compares against, in either operand order;
/// `None` for any other shape (including `column = other_column`).
fn eq_literal<'a>(expr: &'a datafusion::logical_expr::Expr, column: &str) -> Option<&'a str> {
    use datafusion::logical_expr::{Expr, Operator};
    let Expr::BinaryExpr(binary) = unaliased(expr) else { return None };
    (binary.op == Operator::Eq)
        .then_some([(&binary.left, &binary.right), (&binary.right, &binary.left)])?
        .into_iter()
        .find_map(|(name, value)| (column_name(name) == Some(column)).then(|| string_literal(value)).flatten())
}

/// A timestamp bound in microseconds, whatever precision the literal carries.
///
/// Sub-microsecond bounds must round UP: that is exact for both ends of a
/// half-open window on a microsecond-typed column; flooring shifts the window.
fn timestamp_literal(expr: &datafusion::logical_expr::Expr) -> Option<i64> {
    use datafusion::scalar::ScalarValue;
    let ceil_div = |value: i64, per_micro: i64| value.checked_add(per_micro - 1).map(|v| v.div_euclid(per_micro));
    match unaliased(expr) {
        datafusion::logical_expr::Expr::Literal(value, _) => match value {
            ScalarValue::TimestampMicrosecond(Some(value), _) | ScalarValue::Int64(Some(value)) => Some(*value),
            ScalarValue::TimestampNanosecond(Some(value), _) => ceil_div(*value, 1_000),
            ScalarValue::TimestampMillisecond(Some(value), _) => value.checked_mul(1_000),
            ScalarValue::TimestampSecond(Some(value), _) => value.checked_mul(1_000_000),
            _ => None,
        },
        _ => None,
    }
}

/// First microsecond of the new period and the same expression for both legs.
fn period_group(expr: &datafusion::logical_expr::Expr) -> Option<(i64, String)> {
    use datafusion::{
        logical_expr::{Expr, Operator},
        scalar::ScalarValue,
    };
    if let Expr::Alias(alias) = expr {
        return period_group(&alias.expr);
    }
    let Expr::Case(case) = expr else { return None };
    let [(when, then)] = case.when_then_expr.as_slice() else { return None };
    let Expr::BinaryExpr(test) = when.as_ref() else { return None };
    if case.expr.is_some() || test.op != Operator::Gt || !matches!(test.left.as_ref(), Expr::Column(c) if c.name == "timestamp") {
        return None;
    }
    let Expr::Literal(ScalarValue::TimestampMicrosecond(Some(at), _), _) = test.right.as_ref() else { return None };
    let cut = at.checked_add(1)?;
    let label = |e: &Expr| match e {
        Expr::Literal(_, _) => string_literal(e).map(sql_literal),
        _ => None,
    };
    Some((cut, format!("CASE WHEN timestamp >= to_timestamp_micros({cut}) THEN {} ELSE {} END", label(then)?, label(case.else_expr.as_deref()?)?)))
}

/// A pushable filter as `(tier SQL, raw-source SQL)`; they differ only for an unnest tier.
fn dimension_filter_sql(expr: &datafusion::logical_expr::Expr, spec: &RollupSpec) -> Option<(String, String)> {
    // Membership of the unnested column is equality on the element dimension.
    if let Some(unnest) = &spec.unnest
        && let Some(crate::tantivy::histogram::Membership::Contains { column, value }) = crate::tantivy::planner::membership(expr)
        && column == unnest.column
    {
        let value = sql_literal(&value);
        return Some((format!("{} = {value}", unnest.dimension), format!("array_has({}, {value})", quoted(&unnest.column))));
    }
    dimension_filter_sql_over(expr, &spec.dimensions).map(|sql| (sql.clone(), sql))
}

fn dimension_filter_sql_over(expr: &datafusion::logical_expr::Expr, dimensions: &[String]) -> Option<String> {
    use datafusion::{
        logical_expr::{Expr, Operator},
        scalar::ScalarValue,
    };

    // Render through the INNER value's `Display`; `ScalarValue`'s own spells its type.
    macro_rules! display_arms {
        ($($variant:ident),+) => {
            |value: &ScalarValue| match value {
                ScalarValue::Utf8(Some(value)) | ScalarValue::Utf8View(Some(value)) => Some(sql_literal(value)),
                $(ScalarValue::$variant(Some(value)) => Some(value.to_string()),)+
                ScalarValue::Null => Some("NULL".to_string()),
                _ => None,
            }
        };
    }
    let literal = display_arms!(Boolean, Int8, Int16, Int32, Int64, UInt8, UInt16, UInt32, UInt64, Float32, Float64);
    let operator = |operator| match operator {
        Operator::Eq => Some("="),
        Operator::NotEq => Some("<>"),
        Operator::Lt => Some("<"),
        Operator::LtEq => Some("<="),
        Operator::Gt => Some(">"),
        Operator::GtEq => Some(">="),
        Operator::And => Some("AND"),
        Operator::Or => Some("OR"),
        _ => None,
    };
    match unaliased(expr) {
        Expr::Column(column) if dimensions.iter().any(|dimension| dimension == &column.name) => Some(column.name.clone()),
        Expr::Literal(value, _) => literal(value),
        Expr::BinaryExpr(binary) => Some(format!(
            "{} {} {}",
            dimension_filter_sql_over(&binary.left, dimensions)?,
            operator(binary.op)?,
            dimension_filter_sql_over(&binary.right, dimensions)?
        )),
        Expr::IsNull(expr) => Some(format!("{} IS NULL", dimension_filter_sql_over(expr, dimensions)?)),
        Expr::IsNotNull(expr) => Some(format!("{} IS NOT NULL", dimension_filter_sql_over(expr, dimensions)?)),
        Expr::InList(list) => Some(format!(
            "{} {}IN ({})",
            dimension_filter_sql_over(&list.expr, dimensions)?,
            if list.negated { "NOT " } else { "" },
            list.list.iter().map(|item| dimension_filter_sql_over(item, dimensions)).collect::<Option<Vec<_>>>()?.join(", ")
        )),
        _ => None,
    }
}

fn canonical(expr: &datafusion::logical_expr::Expr) -> String {
    use datafusion::logical_expr::{Expr, Operator};
    match unaliased(expr) {
        Expr::Column(column) => column.name.clone(),
        // The three string scalars must collapse to ONE spelling, or identical
        // predicates spelled `Utf8`/`Utf8View` fail to match.
        Expr::Literal(value, _) => match value {
            datafusion::scalar::ScalarValue::Utf8(value)
            | datafusion::scalar::ScalarValue::Utf8View(value)
            | datafusion::scalar::ScalarValue::LargeUtf8(value) => format!("Str({value:?})"),
            _ => format!("{:?}", canonical_operands(expr.clone())),
        },
        Expr::BinaryExpr(binary) if matches!(binary.op, Operator::And | Operator::Or) => {
            let mut operands: Vec<&Expr> = Vec::new();
            fn collect<'a>(expr: &'a Expr, operator: Operator, operands: &mut Vec<&'a Expr>) {
                match unaliased(expr) {
                    Expr::BinaryExpr(binary) if binary.op == operator => {
                        collect(&binary.left, operator, operands);
                        collect(&binary.right, operator, operands);
                    }
                    expr => operands.push(expr),
                }
            }
            collect(expr, binary.op, &mut operands);
            if binary.op == Operator::And {
                strip_index_hints(&mut operands);
            }
            // Idempotence at EVERY level, and `exactly_one` so `((X))` == `(X)`.
            let separator = if binary.op == Operator::And { " AND " } else { " OR " };
            operands.into_iter().map(canonical).sorted().dedup().exactly_one().unwrap_or_else(|mut terms| format!("({})", terms.join(separator)))
        }
        Expr::BinaryExpr(binary) => format!("({} {:?} {})", canonical(&binary.left), binary.op, canonical(&binary.right)),
        Expr::IsNotNull(expr) => format!("{} IS NOT NULL", canonical(expr)),
        Expr::ScalarFunction(function) => format!("{}({})", function.name(), function.args.iter().map(canonical).join(",")),
        // Anything else (the CASE `coalesce` simplifies into, LIKE) by its debug form, minus what differs
        // between a parameterized query and the declared filter for the same predicate.
        expr => format!("{:?}", canonical_operands(expr.clone())),
    }
}

/// Erase spellings of one predicate that compare equal: column qualifiers, the string literal
/// type, and integer width. A bound `$1 = 0` beside an Int32 column stays Int32 while the
/// declared filter's `0` is Int64 and widens the column (10-08: every error-rate widget missed).
fn canonical_operands(expr: datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    use datafusion::{
        common::tree_node::{Transformed, TreeNode},
        logical_expr::{Cast, Expr},
        scalar::ScalarValue,
    };
    expr.transform_up(|expr| {
        Ok(match expr {
            Expr::Column(column) => Transformed::yes(Expr::Column(datafusion::common::Column::from_name(column.name))),
            Expr::Cast(Cast { expr, field }) if field.data_type().is_integer() && matches!(*expr, Expr::Column(_)) => Transformed::yes(*expr),
            Expr::Literal(ScalarValue::Utf8View(value) | ScalarValue::LargeUtf8(value), metadata) => {
                Transformed::yes(Expr::Literal(ScalarValue::Utf8(value), metadata))
            }
            Expr::Literal(value, metadata) if value.data_type().is_integer() => match value.cast_to(&datafusion::arrow::datatypes::DataType::Int64) {
                Ok(widened) => Transformed::yes(Expr::Literal(widened, metadata)),
                Err(_) => Transformed::no(Expr::Literal(value, metadata)),
            },
            expr => Transformed::no(expr),
        })
    })
    .map_or_else(|_| unreachable!("the closure never fails"), |transformed| transformed.data)
}

/// Drop tantivy `text_match` accelerators from one AND level. They are added
/// beside the predicate they accelerate and carry no semantics, but the query
/// side and the declared measure filter do not receive the same hints.
///
/// Only a hint on a column this AND level already compares is dropped, so a
/// `text_match` the USER wrote against another column is preserved.
fn strip_index_hints(operands: &mut Vec<&datafusion::logical_expr::Expr>) {
    use datafusion::logical_expr::{Expr, Operator};
    fn hint_column(expr: &Expr) -> Option<String> {
        match unaliased(expr) {
            Expr::ScalarFunction(function) if crate::tantivy::udf::is_search_predicate(function.name()) => {
                column_name(function.args.first()?).map(str::to_string)
            }
            // The IN-list spelling is an OR subtree of per-item `text_match`
            // calls; only an OR whose EVERY leaf hints the same column is a hint.
            Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
                let (left, right) = (hint_column(&binary.left)?, hint_column(&binary.right)?);
                (left == right).then_some(left)
            }
            _ => None,
        }
    }
    let compared: std::collections::HashSet<String> = operands
        .iter()
        .filter(|operand| hint_column(operand).is_none())
        .flat_map(|operand| operand.column_refs().into_iter().map(|column| column.name.clone()))
        .collect();
    operands.retain(|operand| hint_column(operand).is_none_or(|column| !compared.contains(&column)));
}

/// [`strip_index_hints`] at every AND level below an OR: the HTTP scope arrives as
/// `(kind = 'server' AND text_match(kind, 'server')) OR name = …`, which as written is
/// no dimension filter.
fn without_index_hints(expr: &datafusion::logical_expr::Expr) -> datafusion::logical_expr::Expr {
    use datafusion::logical_expr::{
        BinaryExpr, Expr, Operator,
        utils::{conjunction, split_conjunction},
    };
    match unaliased(expr) {
        Expr::BinaryExpr(BinaryExpr { left, op: Operator::Or, right }) => without_index_hints(left).or(without_index_hints(right)),
        Expr::BinaryExpr(BinaryExpr { op: Operator::And, .. }) => {
            let operands: Vec<Expr> = split_conjunction(expr).into_iter().map(without_index_hints).collect();
            let mut kept: Vec<&Expr> = operands.iter().collect();
            strip_index_hints(&mut kept);
            conjunction(kept.into_iter().cloned()).unwrap_or_else(|| expr.clone())
        }
        _ => expr.clone(),
    }
}

/// `CASE WHEN c <= a THEN 1.0 WHEN c <= b THEN 0.5 ELSE 0 END` over one column with `a <= b`,
/// as its two bands: the shape whose sum is an apdex numerator ([`Merge::Apdex`]).
fn apdex_case(expr: &datafusion::logical_expr::Expr) -> Option<(&datafusion::logical_expr::Expr, &datafusion::logical_expr::Expr)> {
    use datafusion::{
        arrow::datatypes::DataType,
        logical_expr::{Expr, Operator},
        scalar::ScalarValue,
    };
    let number = |expr: &Expr| match unaliased(expr) {
        Expr::Literal(value, _) => match value.cast_to(&DataType::Float64).ok()? {
            ScalarValue::Float64(Some(value)) => Some(value),
            _ => None,
        },
        _ => None,
    };
    let band = |expr: &Expr| match unaliased(expr) {
        Expr::BinaryExpr(binary) if binary.op == Operator::LtEq => Some((column_name(&binary.left)?.to_string(), number(&binary.right)?)),
        _ => None,
    };
    let Expr::Case(case) = unaliased(expr) else { return None };
    let [(satisfied, one), (tolerated, half)] = case.when_then_expr.as_slice() else { return None };
    let ((column, a), (other, b)) = (band(satisfied)?, band(tolerated)?);
    (case.expr.is_none()
        && column == other
        && a <= b
        && number(one) == Some(1.0)
        && number(half) == Some(0.5)
        && case.else_expr.as_deref().and_then(number) == Some(0.0))
    .then_some((satisfied.as_ref(), tolerated.as_ref()))
}

fn canonical_and<'a>(expressions: impl IntoIterator<Item = &'a datafusion::logical_expr::Expr>) -> String {
    use datafusion::logical_expr::{Expr, Operator, utils::split_binary};
    // `X AND X` must canonicalize to `X`: a pushed-down predicate is collected
    // both from the Filter node and from the TableScan. Absorption too: when one
    // conjunct's disjuncts are a subset of another's, it implies the other, which
    // drops out, as the optimizer drops it from a declared filter. A measure
    // counting pageviews under a browser scope that already admits every pageview
    // is otherwise unmatchable.
    let conjuncts: Vec<(String, std::collections::BTreeSet<String>)> = expressions
        .into_iter()
        .map(|expr| {
            let disjuncts = match unaliased(expr) {
                Expr::BinaryExpr(binary) if binary.op == Operator::Or => split_binary(expr, Operator::Or).into_iter().map(canonical).collect(),
                _ => std::collections::BTreeSet::from([canonical(expr)]),
            };
            (canonical(expr), disjuncts)
        })
        .collect();
    let implied = |(canonical, disjuncts): &(String, std::collections::BTreeSet<String>)| {
        conjuncts.iter().any(|(other, stronger)| stronger.is_subset(disjuncts) && (stronger != disjuncts || other < canonical))
    };
    conjuncts.iter().filter(|conjunct| !implied(conjunct)).map(|(canonical, _)| canonical).sorted().dedup().join(" AND ")
}

fn parse_bucket_micros(value: &str) -> Option<i64> {
    let mut parts = value.split_whitespace();
    let value = parts.next()?.parse::<i64>().ok()?;
    let unit = match parts.next()?.trim_end_matches('s') {
        "sec" => "second",
        "min" => "minute",
        "hr" => "hour",
        unit => unit,
    };
    value.checked_mul(unit_micros(unit)?)
}

fn unit_micros(unit: &str) -> Option<i64> {
    match unit {
        "second" => Some(1_000_000),
        "minute" => Some(60_000_000),
        "hour" => Some(3_600_000_000),
        "day" => Some(86_400_000_000),
        _ => None,
    }
}

/// The scanned table, or a description of the node that stopped the walk.
pub(crate) fn source_and_filters(plan: &datafusion::logical_expr::LogicalPlan, filters: &mut Vec<datafusion::logical_expr::Expr>) -> Result<String, String> {
    use datafusion::logical_expr::{Expr, LogicalPlan};
    match plan {
        // Only a rename-free projection may be walked through, or the matcher
        // reads a declared dimension off the wrong source column.
        LogicalPlan::Projection(projection) if projection.expr.iter().all(|expr| matches!(expr, Expr::Column(_))) => {
            source_and_filters(&projection.input, filters)
        }
        LogicalPlan::Filter(filter) => {
            filters.push(filter.predicate.clone());
            source_and_filters(&filter.input, filters)
        }
        LogicalPlan::TableScan(scan) => {
            filters.extend(scan.filters.clone());
            Ok(scan.table_name.table().to_string())
        }
        // Name only the exprs that disqualified the projection; `display()` on a
        // wide `SELECT *` node is a multi-KB log line.
        LogicalPlan::Projection(projection) => {
            Err(truncated(&format!("Projection: {}", projection.expr.iter().filter(|expr| !matches!(expr, Expr::Column(_))).take(4).join(", "))))
        }
        // A derived table or CTE. An alias re-qualifies but never renames, and
        // the chain admitted here holds exactly ONE TableScan, so a bare
        // `Column::name` still identifies one column.
        LogicalPlan::SubqueryAlias(alias) => {
            let source = source_and_filters(&alias.input, filters)?;
            // Unqualify so the whole chain has one spelling; otherwise the same
            // conjunct arrives twice and `canonical_and`'s dedup cannot cancel it.
            filters.iter_mut().for_each(|filter| {
                if let Ok(stripped) = strip_column_qualifiers(filter.clone()) {
                    *filter = stripped;
                }
            });
            Ok(source)
        }
        plan => Err(truncated(&plan.display().to_string())),
    }
}

/// One bounded log field: node descriptions are attacker-free but unbounded.
fn truncated(text: &str) -> String {
    const LIMIT: usize = 240;
    text.char_indices().nth(LIMIT).map_or_else(|| text.to_string(), |(cut, _)| format!("{}…", &text[..cut]))
}

/// Undo DataFusion's common-subexpression extraction, for MATCHING only:
/// substitutes each `__common_expr_N` back so the group expression again
/// resembles a dimension. Deliberately narrow — only CSE's own aliases are
/// inlined, and the rebuilt aggregate must keep the same field names and types.
pub(crate) fn inline_common_exprs(aggregate: &datafusion::logical_expr::Aggregate) -> Option<datafusion::logical_expr::Aggregate> {
    use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan};

    const CSE_PREFIX: &str = "__common_expr_";

    // CSE stacks one projection per nesting level (`coalesce(coalesce(x::text, …), …)`
    // defines `__common_expr_1` from `__common_expr_2`), so peel every one of them. A
    // rename or a computed projection declines, as in `source_and_filters`.
    let mut definitions = HashMap::new();
    let mut input = &aggregate.input;
    while let LogicalPlan::Projection(projection) = input.as_ref()
        && projection.expr.iter().any(|expr| matches!(expr, Expr::Alias(alias) if alias.name.starts_with(CSE_PREFIX)))
    {
        for expr in &projection.expr {
            match expr {
                Expr::Alias(alias) if alias.name.starts_with(CSE_PREFIX) => {
                    definitions.insert(alias.name.clone(), alias.expr.as_ref().clone());
                }
                Expr::Column(_) => {}
                _ => return None,
            }
        }
        input = &projection.input;
    }
    (!definitions.is_empty()).then_some(())?;
    // One pass per level resolves an alias defined via another; a shape still naming a
    // CSE alias after that is half-substituted and declines.
    let inline = |expr: &Expr| {
        (0..=definitions.len())
            .try_fold(expr.clone(), |expr, _| substituted(expr, &definitions).ok())
            .filter(|inlined| !inlined.column_refs().iter().any(|column| column.name.starts_with(CSE_PREFIX)))
    };
    let group_expr = aggregate.group_expr.iter().map(inline).collect::<Option<Vec<_>>>()?;
    let aggr_expr = aggregate.aggr_expr.iter().map(inline).collect::<Option<Vec<_>>>()?;
    Aggregate::try_new(input.clone(), group_expr, aggr_expr).ok().filter(|rebuilt| rebuilt.schema.has_equivalent_names_and_types(&aggregate.schema).is_ok())
}

/// `expr` with every column `definitions` names replaced by its definition.
fn substituted(
    expr: datafusion::logical_expr::Expr, definitions: &HashMap<String, datafusion::logical_expr::Expr>,
) -> datafusion::common::Result<datafusion::logical_expr::Expr> {
    use datafusion::common::tree_node::{Transformed, TreeNode};
    use datafusion::logical_expr::Expr;
    expr.transform_up(|node| {
        Ok(match &node {
            Expr::Column(column) => definitions.get(&column.name).map_or(Transformed::no(node), |definition| Transformed::yes(definition.clone())),
            _ => Transformed::no(node),
        })
    })
    .map(|transformed| transformed.data)
}

/// An aggregate over a derived table that unnests one list column — monoscope's
/// `WITH served AS (SELECT unnest(hashes) AS hash, … FROM src WHERE …) SELECT hash, … GROUP BY …` —
/// restated over the source, each element becoming the column its unnest tier names.
/// Returns the restated aggregate, the source, the unnested column and every filter, those
/// above the unnest restated over the element. For MATCHING only, as `inline_common_exprs`.
pub(crate) fn inline_unnest_source(
    aggregate: &datafusion::logical_expr::Aggregate,
) -> Option<(datafusion::logical_expr::Aggregate, String, String, Vec<datafusion::logical_expr::Expr>)> {
    use datafusion::common::{Column, ScalarValue};
    use datafusion::logical_expr::{Aggregate, Expr, LogicalPlan, LogicalPlanBuilder, lit};

    let below_alias = match aggregate.input.as_ref() {
        LogicalPlan::SubqueryAlias(alias) => alias.input.as_ref(),
        plan => plan,
    };
    let LogicalPlan::Projection(outer) = below_alias else { return None };
    let (mut node, mut above) = (outer.input.as_ref(), Vec::new());
    while let LogicalPlan::Filter(filter) = node {
        above.push(filter.predicate.clone());
        node = filter.input.as_ref();
    }
    let LogicalPlan::Unnest(unnest) = node else { return None };
    let ([(_, list)], [exec], true) = (unnest.list_type_columns.as_slice(), unnest.exec_columns.as_slice(), unnest.struct_type_columns.is_empty()) else {
        return None;
    };
    let LogicalPlan::Projection(inner) = unnest.input.as_ref() else { return None };
    (list.depth == 1).then_some(())?;
    let mut predicates = Vec::new();
    let source = source_and_filters(&inner.input, &mut predicates).ok()?;
    let mut definitions = HashMap::new();
    let mut column = None;
    for expr in &inner.expr {
        match expr {
            Expr::Alias(alias) if alias.name == exec.name => column = Some(column_name(&alias.expr)?.to_string()),
            Expr::Alias(alias) => drop(definitions.insert(alias.name.clone(), alias.expr.as_ref().clone())),
            Expr::Column(_) => {}
            _ => return None,
        }
    }
    let column = column?;
    let dimension = crate::schema::get_schema(&source)?
        .rollups
        .iter()
        .find_map(|spec| spec.unnest.as_ref().filter(|unnest| unnest.column == column).map(|unnest| unnest.dimension.clone()))?;
    definitions.insert(list.output_column.name.clone(), Expr::Column(Column::from_name(&dimension)));
    let inline = |expr: &Expr, definitions: &HashMap<String, Expr>| {
        substituted(expr.clone(), definitions).and_then(|inlined| strip_column_qualifiers(inlined.unalias_nested().data)).ok()
    };
    for expr in &outer.expr {
        match expr {
            Expr::Alias(alias) => {
                let inlined = inline(&alias.expr, &definitions)?;
                definitions.insert(alias.name.clone(), inlined);
            }
            Expr::Column(_) => {}
            _ => return None,
        }
    }
    predicates.extend(above.iter().map(|predicate| inline(predicate, &definitions)).collect::<Option<Vec<_>>>()?);
    let element = unnest.schema.field_with_unqualified_name(&list.output_column.name).ok()?.data_type().clone();
    let columns = inner.input.schema().columns().into_iter().map(Expr::Column);
    let input = LogicalPlanBuilder::from(inner.input.as_ref().clone())
        .project(columns.chain([lit(ScalarValue::try_from(&element).ok()?).alias(&dimension)]))
        .and_then(LogicalPlanBuilder::build)
        .ok()?;
    let restate = |exprs: &[Expr], offset: usize| {
        exprs
            .iter()
            .enumerate()
            .map(|(index, expr)| inline(expr, &definitions).map(|inlined| inlined.alias(aggregate.schema.field(offset + index).name())))
            .collect()
    };
    let (group_expr, aggr_expr): (Option<Vec<_>>, Option<Vec<_>>) =
        (restate(&aggregate.group_expr, 0), restate(&aggregate.aggr_expr, aggregate.group_expr.len()));
    let restated = Aggregate::try_new(std::sync::Arc::new(input), group_expr?, aggr_expr?).ok()?;
    Some((restated, source, column, predicates))
}

/// Every table `plan` scans, in walk order. Diagnostics only: the COUNT is what
/// separates a shape a rollup could plausibly serve from one it structurally
/// cannot, since a rollup answers from a single source.
fn scanned_tables(plan: &datafusion::logical_expr::LogicalPlan) -> Vec<String> {
    match plan {
        datafusion::logical_expr::LogicalPlan::TableScan(scan) => vec![scan.table_name.table().to_string()],
        plan => plan.inputs().into_iter().flat_map(scanned_tables).collect(),
    }
}

/// Does this predicate constrain ONLY `project_id`/`timestamp` — the two the
/// probe injects to satisfy the scan admission guard?
fn is_probe_scaffolding(expr: &datafusion::logical_expr::Expr) -> bool {
    let columns = expr.column_refs();
    !columns.is_empty() && columns.iter().all(|column| matches!(column.name.as_str(), "project_id" | "timestamp"))
}

/// Canonicalized declared filters, keyed by (source, spec, measure). Safe to
/// memoize for the process: the canonical form depends only on the declared
/// filter text and the schema's coercion rules.
static MEASURE_FILTERS: std::sync::OnceLock<dashmap::DashMap<(String, String, String), String>> = std::sync::OnceLock::new();

async fn measure_filters<'a>(
    session: &datafusion::execution::context::SessionState, source: &str, spec: &'a RollupSpec, project_id: &str, lo: i64, hi: i64,
) -> Result<Vec<(&'a RollupMeasure, String)>, MissReason> {
    let cache = MEASURE_FILTERS.get_or_init(dashmap::DashMap::new);
    let mut filters = Vec::with_capacity(spec.measures.len());
    for measure in &spec.measures {
        let key = (source.to_string(), spec.name.clone().unwrap_or_default(), measure.name.clone());
        if let Some(cached) = cache.get(&key) {
            filters.push((measure, cached.clone()));
            continue;
        }
        let filter = match &measure.filter {
            None => String::new(),
            // Must go through the SAME pipeline as the query side (optimize, then
            // split into conjuncts) or the two strings can never be equal.
            Some(filter) => {
                // `SELECT timestamp`, never `SELECT *`: `*` expands to a
                // projection `source_and_filters` refuses to walk. The project
                // and time bounds satisfy the scan admission guard and are
                // stripped back out below.
                let probe = format!(
                    "SELECT timestamp FROM {source} WHERE project_id = {} AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi}) AND ({filter})",
                    sql_literal(project_id)
                );
                // A failure here disqualifies every filtered measure, so the spec
                // stops routing at all — log it rather than discarding the error.
                let planned = async { session.optimize(&session.create_logical_plan(&probe).await?) }.await;
                let plan = planned.map_err(|error| {
                    tracing::warn!(event = "rollup_measure_probe_failed", source, measure = %measure.name, probe, %error, "a declared measure filter could not be planned");
                    MissReason::UnknownFilter
                })?;
                let mut filters = Vec::new();
                source_and_filters(&plan, &mut filters).map_err(|node| {
                    tracing::warn!(event = "rollup_measure_probe_unwalkable", source, measure = %measure.name, node, plan = %plan.display_indent(), "a declared measure filter planned to a shape the matcher cannot read");
                    MissReason::UnknownFilter
                })?;
                // The same hint stripping the query side gets: the probe puts the filter in a WHERE,
                // where tantivy adds accelerators (a routing hint on an indexed column such as
                // `status_code`) the query's aggregate FILTER never carries.
                let unhinted: Vec<_> = filters.iter().flat_map(datafusion::logical_expr::utils::split_conjunction).map(without_index_hints).collect();
                let mut terms: Vec<_> = unhinted.iter().filter(|term| !is_probe_scaffolding(term)).collect();
                strip_index_hints(&mut terms);
                canonical_and(terms)
            }
        };
        cache.insert(key, filter.clone());
        filters.push((measure, filter));
    }
    Ok(filters)
}

/// The outermost `Aggregate` of each independent branch, wherever the optimizer
/// put it. Nothing above one is inspected or rebuilt — each rewrite is substituted
/// in place. Do not match a fixed grammar of parent nodes; the shape above depends
/// on the analyzer rules.
///
/// An aggregate directly over another never reaches the scan, so the inner one is
/// matched: that is how `count(DISTINCT d)` plans (an outer `count` over a
/// group-by on `d`), and the group-by is what the rollup can answer. Each input of
/// a join or union is its own branch: a per-series rate joined to its series'
/// attributes routes both aggregates.
fn outermost_aggregates(plan: &datafusion::logical_expr::LogicalPlan) -> Vec<&datafusion::logical_expr::LogicalPlan> {
    use datafusion::logical_expr::LogicalPlan;
    match plan {
        LogicalPlan::Aggregate(aggregate) if matches!(aggregate.input.as_ref(), LogicalPlan::Aggregate(_)) => outermost_aggregates(&aggregate.input),
        LogicalPlan::Aggregate(_) => vec![plan],
        // Unique: `substitute` replaces every occurrence of a matched node at once.
        plan => plan.inputs().into_iter().flat_map(outermost_aggregates).unique().collect(),
    }
}

/// Every rollup that could serve each independent aggregate, best first per
/// aggregate and grouped by `matched`. The caller picks: only it knows which tiers
/// are actually built for the dates in the window.
pub(crate) async fn match_aggregates(
    plan: &datafusion::logical_expr::LogicalPlan, session: &datafusion::execution::context::SessionState,
) -> Result<Vec<RoutedRollup>, MissReason> {
    use datafusion::logical_expr::LogicalPlan;

    // Read paths only: the whole-tree search would otherwise reach an aggregate
    // nested inside a DML statement or an EXPLAIN, which may not be rewritten.
    if matches!(
        plan,
        LogicalPlan::Dml(_) | LogicalPlan::Ddl(_) | LogicalPlan::Copy(_) | LogicalPlan::Explain(_) | LogicalPlan::Analyze(_) | LogicalPlan::Statement(_)
    ) {
        return Ok(Vec::new());
    }
    match_branches(plan, session).await
}

/// The routes of every branch's aggregate.
async fn match_branches(
    plan: &datafusion::logical_expr::LogicalPlan, session: &datafusion::execution::context::SessionState,
) -> Result<Vec<RoutedRollup>, MissReason> {
    any_branch(futures::future::join_all(outermost_aggregates(plan).into_iter().map(|matched| Box::pin(match_aggregate(matched, session)))).await)
}

/// Every branch's answers: a declining branch stays raw, so only a decline of
/// every branch is a miss (the first one's).
pub(crate) fn any_branch<T>(branches: impl IntoIterator<Item = Result<Vec<T>, MissReason>>) -> Result<Vec<T>, MissReason> {
    let (found, misses): (Vec<_>, Vec<_>) = branches.into_iter().partition_result();
    match misses.into_iter().next() {
        Some(miss) if found.iter().all(Vec::is_empty) => Err(miss),
        _ => Ok(found.into_iter().flatten().collect()),
    }
}

async fn match_aggregate(
    matched: &datafusion::logical_expr::LogicalPlan, session: &datafusion::execution::context::SessionState,
) -> Result<Vec<RoutedRollup>, MissReason> {
    use datafusion::logical_expr::LogicalPlan;
    let LogicalPlan::Aggregate(original) = matched else { unreachable!("outermost_aggregates returns Aggregates") };
    // Match against the pre-CSE shape where there is one; `matched` stays the
    // node actually in the tree, which is what the rewrite substitutes for.
    let inlined = inline_common_exprs(original);
    let aggregate = inlined.as_ref().unwrap_or(original);
    let shape = || matched.display_indent_schema().to_string().lines().take(6).join(" | ");
    let mut predicates = Vec::new();
    let unnested_source = || inline_unnest_source(aggregate);
    let (source, unnested, restated) = match source_and_filters(&aggregate.input, &mut predicates) {
        Ok(source) => (source, None, None),
        Err(_) if let Some((restated, source, column, filters)) = unnested_source() => {
            predicates = filters;
            (source, Some(column), Some(restated))
        }
        // An aggregate over a window over the aggregate a rollup CAN answer (a
        // per-series counter rate summed across series): route the inner ones, the
        // window and this aggregate then run over their rewrites.
        Err(_) if !outermost_aggregates(&original.input).is_empty() => return match_branches(&original.input, session).await,
        Err(node) => {
            // Count this only when a rollup-bearing table sits underneath; an
            // aggregate over `pg_catalog` alone was never a candidate.
            let scans = scanned_tables(&aggregate.input);
            if let Some(table) = scans.iter().find(|table| crate::schema::get_schema(table).is_some_and(|schema| !schema.rollups.is_empty())) {
                let reason = if scans.len() == 1 { MissReason::UnwalkableSource } else { MissReason::MultiScanSource };
                crate::observability::record_rollup_miss(reason);
                // An unwalkable shape is rare and actionable, so it always warns; a
                // multi-scan one is a recurring raw-only job, so it samples.
                if reason == MissReason::UnwalkableSource || crate::observability::sample_rollup_miss(reason.label()) {
                    tracing::warn!(
                        event = "rollup_declined_shape",
                        source = %table,
                        reason = reason.label(),
                        scans = scans.len(),
                        node,
                        inlined_cse = inlined.is_some(),
                        plan = %shape(),
                        "the matcher could not walk from the aggregate down to the scan"
                    );
                }
            }
            return Ok(Vec::new());
        }
    };
    let aggregate = restated.as_ref().unwrap_or(aggregate);
    let Some(schema) = crate::schema::get_schema(&source).filter(|schema| !schema.rollups.is_empty()) else { return Ok(Vec::new()) };

    // Coarsest grain first (strictly fewer rows for the same answer). At one grain a
    // tier whose dimensions strictly contain another's is its replacement, so it goes
    // first and the replaced tier serves only when it declines; other ties break toward
    // the tier declared first. Not toward fewer dimensions: dimension COUNT says nothing
    // about cardinality (endpoints_1m's name x status out-rows dashboard_1m_v4's four).
    let supersedes = |spec: &crate::schema::RollupSpec| {
        schema.rollups.iter().any(|other| {
            other.grain_micros() == spec.grain_micros()
                && other.dimensions.len() < spec.dimensions.len()
                && other.dimensions.iter().all(|d| spec.dimensions.contains(d))
        })
    };
    let candidates = schema
        .rollups
        .iter()
        .enumerate()
        .sorted_by_key(|(declared, spec)| (std::cmp::Reverse(spec.grain_micros().unwrap_or(0)), !supersedes(spec), *declared))
        .map(|(_, spec)| spec);
    let (mut miss, mut grain_miss) = (None, None);
    let mut routes = Vec::new();
    for spec in candidates {
        match route_with_spec(spec, &source, &schema.table_name, &predicates, aggregate, unnested.as_deref(), session).await {
            // The rewrite replaces the node that is IN the tree, never the
            // inlined stand-in — `substitute` finds it by structural equality.
            Ok(route) => routes.push(RoutedRollup { matched: matched.clone(), ..route }),
            // Grain-only disqualifications are held back so they cannot mask an
            // actionable declared-schema gap; still reported if every spec
            // declined that way. A grain miss is only reached AFTER the filter was
            // accepted, so it outranks another spec's filter miss.
            Err(reason @ (MissReason::PartialBucket | MissReason::TinyInterior)) => grain_miss = Some(reason),
            // A query not guarding a `rows_with` tier's column was never its candidate: that
            // tier's refusal would only mask why the tiers that could serve it declined.
            Err(MissReason::FilterNotEligible) if spec.rows_with.is_some() => {}
            // "This tier's columns don't cover the query" is the least actionable reason, so
            // another tier's (a near miss, a missing measure) is never overwritten by it.
            Err(MissReason::FilterNotEligible | MissReason::UnknownGroupBy) if miss.is_some() => {}
            Err(reason) => miss = Some(reason),
        }
    }
    // EVERY viable spec, not just the best on paper: coverage is per (spec,
    // date) and known only to the caller.
    if !routes.is_empty() {
        return Ok(routes);
    }
    let reason = match (miss, grain_miss) {
        (Some(MissReason::UnknownFilter | MissReason::FilterNotEligible), Some(grain)) => grain,
        (miss, grain) => miss.or(grain).unwrap_or(MissReason::UnsupportedShape),
    };
    let shape = shape();
    match reason {
        MissReason::UnsupportedShape => {
            tracing::warn!(event = "rollup_declined_shape", source, reason = reason.label(), plan = %shape, "no declared rollup can serve this aggregate")
        }
        // The two largest miss families, otherwise invisible: sampled so the filters no
        // declared tier serves can be named from logs without flooding them.
        MissReason::UnknownFilter | MissReason::FilterNotEligible if crate::observability::sample_rollup_miss(reason.label()) => {
            tracing::info!(event = "rollup_declined_shape", source, reason = reason.label(), plan = %shape, "no declared rollup can serve this aggregate")
        }
        _ => tracing::debug!(event = "rollup_declined_shape", source, reason = reason.label(), plan = %shape, "no declared rollup can serve this aggregate"),
    }
    Err(reason)
}

/// Narrow `[lo, hi)` by one conjunct that bounds `timestamp`.
///
/// `Ok(false)`: the term says nothing about `timestamp`. `Err`: it bounds
/// `timestamp` unreadably, which must never be ignored — a dropped bound widens
/// the window and would serve rows the query excluded.
fn narrow_timestamp(term: &datafusion::logical_expr::Expr, lo: &mut Option<i64>, hi: &mut Option<i64>) -> Result<bool, MissReason> {
    use datafusion::logical_expr::{Expr, Operator};
    // Bounds only ever tighten: max on the inclusive start, min on the exclusive end.
    let narrow = |bound: &mut Option<i64>, value: i64, tighten: fn(i64, i64) -> i64| *bound = Some(bound.map_or(value, |current| tighten(current, value)));
    // The exclusive end of an INCLUSIVE bound (`BETWEEN`, `<=`).
    let exclusive = |value: i64| value.checked_add(1).ok_or(MissReason::UnboundedTime);
    match term {
        Expr::Between(between) if !between.negated && column_name(&between.expr) == Some("timestamp") => {
            let (Some(lower), Some(upper)) = (timestamp_literal(&between.low), timestamp_literal(&between.high)) else {
                return Err(MissReason::UnboundedTime);
            };
            narrow(lo, lower, i64::max);
            narrow(hi, exclusive(upper)?, i64::min);
        }
        Expr::BinaryExpr(binary) if column_name(&binary.left) == Some("timestamp") => {
            let Some(value) = timestamp_literal(&binary.right) else { return Err(MissReason::UnboundedTime) };
            match binary.op {
                Operator::GtEq => narrow(lo, value, i64::max),
                Operator::Gt => narrow(lo, exclusive(value)?, i64::max),
                Operator::Lt => narrow(hi, value, i64::min),
                Operator::LtEq => narrow(hi, exclusive(value)?, i64::min),
                _ => return Err(MissReason::UnknownFilter),
            }
        }
        // `date_trunc(unit, timestamp) = X` bounds the window exactly as
        // `timestamp >= X AND timestamp < X + width(unit)` does.
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq => {
            let Some((width, start)) = [(&binary.left, &binary.right), (&binary.right, &binary.left)]
                .into_iter()
                .find_map(|(truncated, literal)| Some((date_trunc_width(truncated)?, timestamp_literal(literal)?)))
            else {
                return Ok(false);
            };
            // No timestamp truncates to an unaligned instant, so this is
            // unsatisfiable rather than a window.
            if start.rem_euclid(width) != 0 {
                return Err(MissReason::UnknownFilter);
            }
            let end = start.checked_add(width).ok_or(MissReason::UnboundedTime)?;
            narrow(lo, start, i64::max);
            narrow(hi, end, i64::min);
        }
        _ => return Ok(false),
    }
    Ok(true)
}

/// The fixed width in microseconds of `date_trunc(unit, timestamp)`.
///
/// Only epoch-aligned, constant-width units qualify: `month`/`quarter`/`year`
/// have no fixed width, and `week` truncates to Monday while the epoch was a
/// Thursday, so the caller's alignment test would be wrong.
fn date_trunc_width(expr: &datafusion::logical_expr::Expr) -> Option<i64> {
    let datafusion::logical_expr::Expr::ScalarFunction(function) = unaliased(expr) else { return None };
    if !function.name().eq_ignore_ascii_case("date_trunc") || function.args.len() != 2 || column_name(&function.args[1]) != Some("timestamp") {
        return None;
    }
    let unit = string_literal(&function.args[0])?.to_ascii_lowercase();
    unit_micros(unit.strip_suffix('s').unwrap_or(&unit))
}

/// The half-open `[lo, hi)` microsecond window `predicate` confines `timestamp`
/// to, or `None` when it does not bound it on both sides. Only conjuncts narrow;
/// a disjunction leaves the window open, the safe direction for every caller.
pub(crate) fn timestamp_window(predicate: &datafusion::logical_expr::Expr) -> Option<(i64, i64)> {
    let (mut lo, mut hi) = (None, None);
    // An unreadable bound is not "no bound": treat it as unbounded.
    for term in datafusion::logical_expr::utils::split_conjunction(predicate) {
        narrow_timestamp(term, &mut lo, &mut hi).ok()?;
    }
    lo.zip(hi).filter(|(lo, hi)| lo < hi)
}

/// One output aggregate: the rollup-leg measure columns plus the raw-leg SQL,
/// one entry per state, in `merge` order. The raw leg reproduces each measure's
/// DECLARED filter text verbatim — exact, since the query's filter canonicalizes
/// to the same predicate. `COUNT(col)` whenever the measure carries a column:
/// `COUNT(*)` would keep an all-null bucket the rollup leg's `HAVING` drops.
fn routed_measure(alias: String, merge: Merge, resolved: &[&RollupMeasure]) -> RoutedMeasure {
    let raw = |measure: &RollupMeasure| {
        let expression = match (merge, measure.column.as_deref()) {
            (Merge::TDigest, Some(column)) => format!("percentile_agg(CAST({column} AS DOUBLE))"),
            (Merge::Hll, Some(column)) => format!("hll_agg({column})"),
            // Only the value state needs the ordered spelling; the companion is an ordinary `min`.
            (Merge::First, Some(column)) if measure.agg == "first" => format!("first_value({column} ORDER BY timestamp)"),
            (_, None) => "COUNT(*)".to_string(),
            (_, Some(column)) => format!("{}({column})", measure.agg.to_uppercase()),
        };
        filtered(expression, measure.filter.as_deref())
    };
    let measures = resolved.iter().map(|measure| measure.name.clone()).collect();
    RoutedMeasure { alias, merge, measures, raw: resolved.iter().copied().map(raw).collect() }
}

/// Resolve one query against one declared rollup spec. Every output is aliased
/// with the aggregate's OWN field name — the untouched nodes above reference it.
async fn route_with_spec(
    spec: &RollupSpec, source: &str, table_name: &str, predicates: &[datafusion::logical_expr::Expr], aggregate: &datafusion::logical_expr::Aggregate,
    unnested: Option<&str>, session: &datafusion::execution::context::SessionState,
) -> Result<RoutedRollup, MissReason> {
    use datafusion::logical_expr::{Expr, utils::split_conjunction};

    let mut project_id = None;
    let (mut lo, mut hi) = (None, None);
    let mut row_filters = Vec::new();
    let mut raw_row_filters = Vec::new();
    let mut promotable: Vec<&Expr> = Vec::new();
    // `col IS NOT NULL`, held apart from `promotable` and resolved as the guard.
    let mut null_guards: Vec<&str> = Vec::new();
    // Strip tantivy hints BEFORE classifying, or a hint is orphaned into
    // `promotable` once the predicate it accelerates is consumed as a dimension
    // filter, leaving a term no declared measure can match.
    let unhinted: Vec<Expr> = predicates.iter().flat_map(split_conjunction).map(without_index_hints).collect();
    let mut terms: Vec<&Expr> = unhinted.iter().collect();
    strip_index_hints(&mut terms);
    // A query that unnests reads one row per element, as only the tier unnesting the same
    // column stores them; any other tier counts source rows.
    if unnested.is_some() && spec.unnest.as_ref().map(|unnest| unnest.column.as_str()) != unnested {
        return Err(MissReason::FilterNotEligible);
    }
    // Over an unnest, a membership the element filter implies (`hashes && L` beside
    // `hash IN V`, V ⊆ L) admits no element the element filter does not.
    if let Some(unnest) = spec.unnest.as_ref().filter(|_| unnested.is_some()) {
        let pinned: Vec<HashSet<String>> = terms.iter().filter_map(|term| element_values(term, &unnest.dimension)).collect();
        terms.retain(|term| !any_member_of(term, &unnest.column).is_some_and(|any_of| pinned.iter().any(|values| values.is_subset(&any_of))));
        // Any other is a row-level condition the per-element rows cannot express.
        if terms.iter().any(|term| crate::tantivy::planner::membership(term).is_some_and(|membership| membership.columns().contains(unnest.column.as_str()))) {
            return Err(MissReason::FilterNotEligible);
        }
    }
    // An unnest tier holds each row once PER ELEMENT: summed across elements it counts
    // a row with two hashes twice and one with none never, so it answers only a query
    // pinning one element — or one that unnests itself.
    if let Some(unnest) = spec.unnest.as_ref().filter(|_| unnested.is_none())
        && !terms.iter().any(|term| {
            matches!(crate::tantivy::planner::membership(term), Some(crate::tantivy::histogram::Membership::Contains { column, .. }) if column == unnest.column)
        })
    {
        return Err(MissReason::FilterNotEligible);
    }
    for term in terms {
        if narrow_timestamp(term, &mut lo, &mut hi)? {
            continue;
        }
        // A predicate we can push into the rollup scan is a dimension filter; one
        // we cannot may NOT be answered by a measure pre-filtered the same way,
        // because the raw query also eliminates the groups where nothing matched
        // and re-aggregating resurrects them as 0/NULL rows.
        match (eq_literal(term, "project_id"), dimension_filter_sql(term, spec)) {
            // Two different literals cannot both hold; never keep the last.
            (Some(value), _) if project_id.as_deref().is_some_and(|current| current != value) => return Err(MissReason::MissingProject),
            (Some(value), _) => project_id = Some(value.to_string()),
            (None, Some((filter, raw))) => {
                row_filters.push(filter);
                raw_row_filters.push(raw);
            }
            // `col IS NOT NULL` over a non-dimension is expressed exactly by a
            // `count(col)` measure, so it becomes the guard.
            (None, None) => match unaliased(term) {
                Expr::IsNotNull(inner) if let Some(column) = column_name(inner) => null_guards.push(column),
                _ => promotable.push(term),
            },
        }
    }
    // The guard is a single measure, so two guarded columns must fail closed
    // rather than guard on one and ignore the other.
    if !null_guards.iter().all_equal() {
        return Err(MissReason::FilterMultipleNullGuards);
    }
    // The tier holds only `rows_with` rows, so it answers only a query guarding the same
    // column. That guard is then a row filter both legs apply — the build already did, the
    // raw edges re-apply it — not the count-guard a bare `col IS NOT NULL` otherwise needs,
    // so measures over other columns, `count(*)` and `first_value` stay exact under it.
    let null_guard = match (spec.rows_with.as_deref(), null_guards.first().copied()) {
        (Some(column), Some(guarded)) if guarded == column => {
            raw_row_filters.push(format!("{} IS NOT NULL", quoted(column)));
            None
        }
        (Some(_), _) => return Err(MissReason::FilterNotEligible),
        (None, guard) => guard,
    };
    // A query that neither pins nor groups by project_id would fold every tenant
    // into one row.
    if project_id.is_none() && !aggregate.group_expr.iter().any(|expr| column_name(expr) == Some("project_id")) {
        return Err(MissReason::MissingProject);
    }
    // With no upper bound, `now` closes the window for the interior arithmetic
    // ONLY; `open_end` tells `sql` to leave the trailing raw range unbounded so
    // rows past `now` are still returned.
    let open_end = hi.is_none();
    let (lo, hi) = lo.zip(hi.or_else(|| Some(crate::support::now_micros()))).filter(|(lo, hi)| lo < hi).ok_or(MissReason::UnboundedTime)?;
    let grain = spec.grain_micros().ok_or(MissReason::UnsupportedShape)?;
    // A grain too coarse for the window yields no usable interior. Reject here
    // rather than at interior(), or a 1h tier shadows the 1m tier that CAN serve
    // a 10-minute window; re-checked after promotion so a residual filter is
    // reported as the more actionable diagnosis.
    let too_narrow = hi.saturating_sub(lo) < grain.saturating_mul(MIN_INTERIOR_BUCKETS);
    if too_narrow && promotable.is_empty() {
        return Err(MissReason::TinyInterior);
    }
    // Scaffolding the canonicalizer strips back out; any value satisfies the scan
    // admission guard's shape check.
    let probe_project = project_id.as_deref().unwrap_or("rollup-probe");
    let configured_filters = measure_filters(session, source, spec, probe_project, lo, hi).await?;
    let declared_measure = |aggregate: &str, column: Option<&str>, filter: &str| {
        configured_filters
            .iter()
            .find(|(measure, declared)| measure.agg == aggregate && measure.column.as_deref() == column && declared.as_str() == filter)
            .map(|(measure, _)| *measure)
    };

    // ROW-FILTER PROMOTION. A residual predicate is normally fatal, but when it
    // canonicalizes to exactly a DECLARED measure filter, a `HAVING` over a count
    // sharing that filter reproduces the raw query's group elimination exactly.
    // Without a null guard the count must have NO column (`count(col)` skips
    // nulls); with one, a single `{count, col, filter}` lookup covers the whole
    // conjunction — guarding on two counts separately is weaker than the raw query.
    let promoted = (!promotable.is_empty()).then(|| canonical_and(promotable.iter().copied()));
    let guard = match (promoted.as_deref(), null_guard) {
        (None, None) => None,
        (promoted, column) => Some(declared_measure("count", column, promoted.unwrap_or_default()).ok_or_else(|| {
            let declared = || {
                configured_filters
                    .iter()
                    .filter(|(measure, _)| measure.agg == "count" && measure.column.as_deref() == column)
                    .map(|(measure, filter)| format!("{}={filter}", measure.name))
                    .join(" | ")
            };
            // A residual constraining columns no declared filter mentions was
            // never a candidate, so it gets its own reason rather than inflating
            // `unknown_filter`.
            let guard_column_declared = column.is_some_and(|column| configured_filters.iter().any(|(measure, _)| measure.column.as_deref() == Some(column)));
            if !guard_column_declared
                && !promotable
                    .iter()
                    .flat_map(|expr| expr.column_refs())
                    .any(|column| configured_filters.iter().any(|(_, filter)| filter.contains(column.name.as_str())))
            {
                tracing::debug!(
                    event = "rollup_promotion_not_eligible",
                    source,
                    spec = spec.name.as_deref().unwrap_or_default(),
                    promoted = promoted.unwrap_or_default(),
                    null_guard = column.unwrap_or_default(),
                    "a residual row filter constrains columns no declared measure uses"
                );
                return MissReason::FilterNotEligible;
            }
            // A near-miss: the residual names the same columns a declared measure
            // filters on, yet did not match.
            if crate::observability::sample_rollup_miss("promotion_unmatched") {
                tracing::warn!(
                    event = "rollup_promotion_unmatched",
                    source,
                    spec = spec.name.as_deref().unwrap_or_default(),
                    promoted = promoted.unwrap_or_default(),
                    null_guard = column.unwrap_or_default(),
                    declared = %declared(),
                    "a residual row filter matched no declared count measure"
                );
            }
            MissReason::UnknownFilter
        })?),
    };

    if too_narrow {
        return Err(MissReason::TinyInterior);
    }

    // `project_id` is the partition column rather than a declared dimension, but
    // it groups exactly like one.
    let is_dimension = |column: &str| column == "project_id" || spec.dimensions.iter().any(|dimension| dimension == column);
    let mut period_edges = Vec::new();
    let groups = aggregate
        .group_expr
        .iter()
        .enumerate()
        .map(|(index, expression)| {
            let alias = aggregate.schema.field(index).name();
            let simplified = simplify_filtered_group(expression, predicates, &spec.dimensions).map_err(|_| MissReason::UnsupportedShape)?;
            let expression = &simplified;
            // `extract(epoch from time_bucket(w, timestamp))::integer` is injective
            // on the bucket, so only the spelling differs. The wrapper must be
            // REPRODUCED, not dropped: the rewrite has to match the aggregate's
            // schema types.
            let epoch_wrapped = epoch_of(expression);
            // A width that is not a whole number of grains makes one rollup row
            // straddle two output buckets; no state can be split.
            let whole_grains = |width: i64| if width < grain || width % grain != 0 { Err(MissReason::PartialBucket) } else { Ok(()) };
            let unparsed = || -> Result<String, MissReason> {
                let bare = strip_column_qualifiers(expression.clone().unalias()).map_err(|_| MissReason::UnsupportedShape)?;
                datafusion::sql::unparser::expr_to_sql(&bare).map(|sql| sql.to_string()).map_err(|_| MissReason::UnsupportedShape)
            };
            let expression = match epoch_wrapped.map_or_else(|| unaliased(expression), |(inner, _, _)| inner) {
                Expr::Column(column) if is_dimension(&column.name) => column.name.clone(),
                Expr::ScalarFunction(function)
                    if function.name().eq_ignore_ascii_case("time_bucket")
                        && function.args.len() == 2
                        && column_name(&function.args[1]) == Some("timestamp") =>
                {
                    let (width, interval) = match unaliased(&function.args[0]) {
                        Expr::Literal(datafusion::scalar::ScalarValue::IntervalMonthDayNano(Some(i)), _) => {
                            crate::read::functions::interval_to_micros(i.months, i.days, i.nanoseconds)
                                .ok()
                                .map(|width| (width, format!("{} seconds", width / 1_000_000)))
                        }
                        other => string_literal(other).and_then(|interval| Some((parse_bucket_micros(interval)?, interval.to_owned()))),
                    }
                    .ok_or(MissReason::UnsupportedShape)?;
                    whole_grains(width)?;
                    format!("time_bucket({}, timestamp)", sql_literal(&interval))
                }
                // `floor(extract(epoch from timestamp) / N)` reads only the N-second bucket, and a
                // grain-aligned bucket start lies in the same one as each of its rows when N is
                // a whole number of grains — so it means the same on both tables.
                other if let Some(seconds) = epoch_bucket_seconds(other) => {
                    whole_grains(seconds.checked_mul(1_000_000).ok_or(MissReason::UnsupportedShape)?)?;
                    unparsed()?
                }
                Expr::Case(_) if let Some((cut, group)) = period_group(expression) => {
                    // A stored grain spanning both periods cannot be assigned to either one.
                    let offset = cut.rem_euclid(grain);
                    let start = cut.saturating_sub(offset);
                    period_edges.push((start, if offset == 0 { cut } else { start.saturating_add(grain) }));
                    group
                }
                // A deterministic expression over declared dimensions only (say
                // `COALESCE(dim, lit)`) is a function of them, so partitioning by
                // them refines it and re-aggregating decomposable states over a
                // refinement equals aggregating the raw rows.
                // A bare column that is not a declared dimension keeps its own
                // reason — it is the one shape an operator can act on.
                Expr::Column(_) => return Err(MissReason::UnknownGroupBy),
                // Rendered with its outer cast, which `unaliased` peeled but the schema keeps.
                other if !other.is_volatile() && other.column_refs().iter().all(|column| is_dimension(&column.name)) => unparsed()?,
                _ => return Err(MissReason::UnsupportedShape),
            };
            // Only the bucket may wear the epoch wrapper; a dimension grouped by
            // `extract(epoch …)` is nonsense and must not be silently accepted.
            let expression = match epoch_wrapped {
                Some((_, cast, function)) if expression.starts_with("time_bucket(") => match cast {
                    Some(sql_type) => format!("CAST({function}('EPOCH', {expression}) AS {sql_type})"),
                    None => format!("{function}('EPOCH', {expression})"),
                },
                Some(_) => return Err(MissReason::UnsupportedShape),
                None => expression,
            };
            Ok((expression, alias.to_string()))
        })
        .collect::<Result<Vec<_>, MissReason>>()?;

    let measures = aggregate
        .aggr_expr
        .iter()
        .enumerate()
        .map(|(index, expression)| {
            let alias = aggregate.schema.field(aggregate.group_expr.len() + index).name().to_string();
            let Expr::AggregateFunction(function) = unaliased(expression) else { return Err(MissReason::NonDecomposableAggregate) };
            // An ORDER BY inside an aggregate makes it depend on row order, which no
            // partial state can carry — except `first_value(x ORDER BY timestamp)`,
            // which orders by the axis the rollup buckets on, so a (value,
            // timestamp) pair merges associatively.
            let ordered_by_timestamp = function.func.name().eq_ignore_ascii_case("first_value")
                && matches!(
                    function.params.order_by.as_slice(),
                    [sort] if column_name(&sort.expr) == Some("timestamp") && sort.asc
                );
            if function.params.distinct || (!function.params.order_by.is_empty() && !ordered_by_timestamp) {
                return Err(MissReason::NonDecomposableAggregate);
            }
            // The promoted conjuncts join the aggregate's own, so the pair resolves
            // to the measure declared as exactly that conjunction.
            let conjuncts = || function.params.filter.iter().flat_map(|filter| split_conjunction(filter.as_ref())).chain(promotable.iter().copied());
            let filter = canonical_and(conjuncts());
            let name = function.func.name().to_ascii_lowercase();
            if name == "sum"
                && let Some((satisfied, tolerated)) = function.params.args.first().and_then(apdex_case)
            {
                let count = |band| declared_measure("count", null_guard, &canonical_and(conjuncts().chain([band])));
                let resolved = count(satisfied).zip(count(tolerated)).ok_or(MissReason::MissingMeasure)?;
                return Ok(routed_measure(alias, Merge::Apdex, &[resolved.0, resolved.1]));
            }
            // Measures are declared over a bare column or none; `count(<expr>)`
            // skips the rows where `<expr>` is NULL, so only a non-null literal
            // (`count(*)`) may read the row count.
            let column = match function.params.args.first().map(unaliased) {
                None => None,
                Some(Expr::Literal(value, _)) if !value.is_null() => None,
                Some(arg) => Some(column_name(arg).ok_or(MissReason::MissingMeasure)?.to_string()),
            };
            // Under `col IS NOT NULL`, `count(*) ≡ count(col)`. The guard is set
            // aside rather than pushed, so neither leg re-applies it and the
            // rewritten measure skips exactly the rows the predicate excluded.
            let column = if name == "count" && column.is_none() { null_guard.map(str::to_string) } else { column };
            if null_guard.is_some() && column.as_deref() != null_guard {
                return Err(MissReason::FilterNullGuardMismatch);
            }
            let measure = |aggregate: &str, column: Option<&str>| declared_measure(aggregate, column, &filter);
            let one = |aggregate: &str| measure(aggregate, column.as_deref()).map(|measure| vec![measure]);
            let (merge, resolved) = match name.as_str() {
                "count" => (Merge::Count, one("count")),
                "sum" => (Merge::Sum, one("sum")),
                "min" => (Merge::Min, one("min")),
                "max" => (Merge::Max, one("max")),
                "avg" => (Merge::Avg, measure("sum", column.as_deref()).zip(measure("count", column.as_deref())).map(|(sum, count)| vec![sum, count])),
                "percentile_agg" => (Merge::TDigest, one("tdigest")),
                // Like `percentile_agg`: the aggregate yields the STATE and the
                // scalar reading a number out of it sits above, untouched.
                "hll_agg" => match (one("hll"), column) {
                    // No stored sketch, but over an unfiltered dimension the tier's values rebuild it.
                    (None, Some(column)) if filter.is_empty() && is_dimension(&column) => {
                        return Ok(RoutedMeasure { alias, merge: Merge::DimensionHll, raw: vec![format!("hll_agg({column})")], measures: vec![column] });
                    }
                    (resolved, _) => (Merge::Hll, resolved),
                },
                // A PAIR like `avg`: the stored value plus the companion
                // `min(timestamp)` saying which row it came from. Declines under a
                // null guard — the guard reaches neither leg and `first_value`
                // does not skip nulls.
                "first_value" if null_guard.is_none() => {
                    (Merge::First, measure("first", column.as_deref()).zip(measure("min", Some("timestamp"))).map(|(first, at)| vec![first, at]))
                }
                _ => return Err(MissReason::NonDecomposableAggregate),
            };
            let resolved = resolved.ok_or(MissReason::MissingMeasure)?;
            debug_assert_eq!(resolved.len(), merge.arity(), "{merge:?} resolved the wrong number of measures");
            Ok(routed_measure(alias, merge, &resolved))
        })
        .collect::<Result<Vec<_>, MissReason>>()?;

    let guard = guard.map(|measure| routed_measure("__guard".to_string(), Merge::Count, &[measure]));

    Ok(RoutedRollup {
        source: source.to_string(),
        project_id,
        lo,
        hi,
        open_end,
        period_edges,
        grain,
        target: spec.table_name(table_name),
        matched: datafusion::logical_expr::LogicalPlan::Aggregate(aggregate.clone()),
        guard,
        row_filters,
        raw_row_filters,
        raw_from: match (unnested, &spec.unnest) {
            (Some(column), Some(unnest)) => format!("(SELECT *, unnest({}) AS {} FROM {source}) AS __elements", quoted(column), quoted(&unnest.dimension)),
            _ => source.to_string(),
        },
        groups,
        measures,
    })
}

/// `N` of `floor(date_part('epoch', timestamp) / N)`, a whole number of seconds.
fn epoch_bucket_seconds(expr: &datafusion::logical_expr::Expr) -> Option<i64> {
    use datafusion::{
        logical_expr::{Expr, Operator},
        scalar::ScalarValue,
    };
    let Expr::ScalarFunction(floor) = unaliased(expr) else { return None };
    let ("floor", [Expr::BinaryExpr(divide)]) = (floor.name(), floor.args.as_slice()) else { return None };
    let Expr::ScalarFunction(part) = unaliased(&divide.left) else { return None };
    let [unit, column] = part.args.as_slice() else { return None };
    if !matches!(part.name(), "date_part" | "timefusion_extract_epoch") {
        return None;
    }
    (divide.op == Operator::Divide && string_literal(unit)?.eq_ignore_ascii_case("epoch") && column_name(column) == Some("timestamp")).then_some(())?;
    match unaliased(&divide.right) {
        Expr::Literal(ScalarValue::Float64(Some(n)), _) if n.fract() == 0.0 && *n >= 1.0 => Some(*n as i64),
        Expr::Literal(ScalarValue::Int64(Some(n)), _) if *n >= 1 => Some(*n),
        Expr::Literal(value @ (ScalarValue::Decimal128(..) | ScalarValue::Decimal256(..)), _) => {
            let ScalarValue::Int64(Some(n)) = value.cast_to(&arrow::datatypes::DataType::Int64).ok()? else { return None };
            (n >= 1 && ScalarValue::Int64(Some(n)).cast_to(&value.data_type()).ok()? == *value).then_some(n)
        }
        _ => None,
    }
}

/// The values `term` restricts `column` to: `column = v`, ORs of those, or `column IN (…)`.
fn element_values(term: &datafusion::logical_expr::Expr, column: &str) -> Option<HashSet<String>> {
    use datafusion::logical_expr::{Expr, Operator};
    match unaliased(term) {
        Expr::BinaryExpr(binary) if binary.op == Operator::Or => {
            Some(element_values(&binary.left, column)?.into_iter().chain(element_values(&binary.right, column)?).collect())
        }
        Expr::BinaryExpr(binary) if binary.op == Operator::Eq && column_name(&binary.left) == Some(column) => {
            string_literal(&binary.right).map(|v| HashSet::from([v.to_string()]))
        }
        Expr::InList(list) if !list.negated && column_name(&list.expr) == Some(column) => {
            list.list.iter().map(|item| string_literal(item).map(str::to_string)).collect()
        }
        _ => None,
    }
}

/// The values of which `term` requires `column` to hold at least one, when it says only that.
fn any_member_of(term: &datafusion::logical_expr::Expr, column: &str) -> Option<HashSet<String>> {
    use crate::tantivy::histogram::Membership;
    fn any_of(membership: Membership, column: &str) -> Option<HashSet<String>> {
        match membership {
            Membership::Contains { column: member, value } if member == column => Some(HashSet::from([value])),
            Membership::Or(left, right) => Some(any_of(*left, column)?.into_iter().chain(any_of(*right, column)?).collect()),
            _ => None,
        }
    }
    any_of(crate::tantivy::planner::membership(term)?, column)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::{
        array::{Array, BinaryArray, Int64Array, StringArray, StringViewArray, TimestampMicrosecondArray},
        datatypes::{DataType, Field, Schema, TimeUnit},
        record_batch::RecordBatch,
    };
    use datafusion::common::tree_node::TreeNode as _;
    use std::sync::Arc;

    const SOURCE: &str = "otel_logs_and_spans";

    /// `uncovered` must accept unsorted, overlapping coverage — callers pass
    /// `DashMap` iteration order and republish one range at several widths.
    #[test]
    fn uncovered_tolerates_unsorted_overlapping_coverage() {
        for (covered, want) in [
            (vec![], vec![(0, 100)]),
            (vec![(0, 100)], vec![]),
            (vec![(50, 100), (0, 60)], vec![]),
            (vec![(0, 25)], vec![(25, 100)]),
            (vec![(25, 50), (75, 100)], vec![(0, 25), (50, 75)]),
            (vec![(-30, -10)], vec![(0, 100)]),
            (vec![(150, 200)], vec![(0, 100)]),
            (vec![(-10, 25), (75, 120)], vec![(25, 75)]),
            (vec![(150, 200), (0, 100)], vec![]),
        ] {
            assert_eq!(uncovered(0, 100, covered.clone()), want, "coverage {covered:?}");
        }
    }

    /// `MissReason::label` feeds the `rollup_misses` counter: a telemetry contract.
    #[test]
    fn miss_reason_labels_are_the_prod_telemetry_contract() {
        use strum::IntoEnumIterator as _;
        assert_eq!(
            MissReason::iter().map(MissReason::label).collect::<Vec<_>>(),
            [
                "unsupported_shape",
                "missing_project",
                "unbounded_time",
                "unknown_group_by",
                "unknown_filter",
                "filter_not_eligible",
                "filter_multiple_null_guards",
                "filter_null_guard_mismatch",
                "missing_measure",
                "non_decomposable",
                "unaligned_bucket_width",
                "not_built",
                "stale_coverage",
                "incomplete_coverage",
                "tiny_interior",
                "empty_interior",
                "too_many_branches",
                "rewrite_schema_mismatch",
                "unwalkable_source",
                "multi_scan_source",
                "measure_not_stored",
                "sub_grain_slices",
            ]
        );
    }

    use crate::maintenance_coordinator::DAY_MICROS;
    /// Any day-aligned instant; `slice_retires` takes the partition date as a label.
    const DAY: i64 = 20_683 * DAY_MICROS;
    const HOUR: i64 = HOUR_MICROS;

    /// A file is retired only when this partition provably reproduces it.
    #[test_case::test_case(Some((DAY, DAY + HOUR)), None, (DAY, DAY + DAY_MICROS), &[], 9, true; "tagged file contained by the slice")]
    #[test_case::test_case(Some((DAY - HOUR, DAY + DAY_MICROS)), None, (DAY, DAY + DAY_MICROS), &[], 9, false; "tagged file wider than the slice")]
    #[test_case::test_case(None, None, (DAY, DAY + DAY_MICROS), &[], 9, true; "untagged, whole-day slice needs no stats")]
    #[test_case::test_case(None, None, (DAY, DAY + HOUR), &[], 9, false; "untagged, sub-day slice with no stats proves nothing")]
    #[test_case::test_case(None, Some((DAY, DAY + HOUR - 1)), (DAY, DAY + HOUR), &[], 9, true; "untagged, stats inside a sub-day slice")]
    #[test_case::test_case(None, Some((DAY, DAY + HOUR)), (DAY, DAY + HOUR), &[], 9, false; "untagged, stats touch the exclusive end")]
    #[test_case::test_case(None, Some((DAY, DAY + HOUR - 1)), (DAY, DAY + HOUR), &[], 0, false; "empty rebuild may be the only copy left")]
    #[test_case::test_case(None, Some((DAY, DAY + DAY_MICROS - 1)), (DAY, DAY + 6 * HOUR),
        &[(DAY, DAY + 6 * HOUR), (DAY + 6 * HOUR, DAY + 12 * HOUR), (DAY + 12 * HOUR, DAY + DAY_MICROS)], 9, true; "union of live slices tiles the file")]
    #[test_case::test_case(None, Some((DAY, DAY + DAY_MICROS - 1)), (DAY, DAY + 6 * HOUR),
        &[(DAY, DAY + 6 * HOUR), (DAY + 12 * HOUR, DAY + DAY_MICROS)], 9, false; "union has a hole so nothing is proven")]
    fn slice_retires_only_what_the_partition_provably_reproduces(
        slice: Option<(i64, i64)>, stats: Option<(i64, i64)>, published: (i64, i64), covered: &[(i64, i64)], rows: u64, expected: bool,
    ) {
        let file = LiveFile { slice, project: slice.map(|_| "p"), partition: Some(("p", "2026-08-18")), stats };
        let publish = SlicePublish { project_id: "p", date: "2026-08-18", slice: published, rows, covered };
        assert_eq!(slice_retires(&file, &publish), expected);
    }

    /// A straddler (prod: a 04:00–14:00 file under two half-day slices), with or without
    /// an output proof, is retired once the other live slices reproduce it — and only then.
    #[test_case::test_case("p", &[(DAY, DAY + 12 * HOUR), (DAY + 12 * HOUR, DAY + DAY_MICROS)] => true ; "a straddler the halves tile")]
    #[test_case::test_case("p", &[(DAY + 12 * HOUR, DAY + DAY_MICROS)] => false ; "a gap before the boundary keeps it")]
    #[test_case::test_case("other", &[(DAY, DAY + 12 * HOUR), (DAY + 12 * HOUR, DAY + DAY_MICROS)] => false ; "another project's file")]
    fn a_straddler_retires_once_tiled(project: &str, halves: &[(i64, i64)]) -> bool {
        let straddler = (DAY + 4 * HOUR, DAY + 14 * HOUR);
        let covered = halves.iter().copied().chain(std::iter::once(straddler)).collect_vec();
        let file = LiveFile { slice: Some(straddler), project: Some(project), partition: Some(("p", "2026-08-18")), stats: None };
        slice_retires(&file, &SlicePublish { project_id: "p", date: "2026-08-18", slice: (DAY + 12 * HOUR, DAY + DAY_MICROS), rows: 9, covered: &covered })
    }

    /// Identity still gates it: another project's file, or another day's, is not
    /// reproduced by this slice however wide it is.
    #[test_case::test_case(Some(("other", "2026-08-18")); "another project")]
    #[test_case::test_case(Some(("p", "2026-08-17")); "another day")]
    #[test_case::test_case(None; "no readable partition")]
    fn slice_never_retires_an_untagged_file_outside_its_own_partition(partition: Option<(&str, &str)>) {
        let file = LiveFile { slice: None, project: None, partition, stats: Some((DAY, DAY + HOUR)) };
        let publish = SlicePublish { project_id: "p", date: "2026-08-18", slice: (DAY, DAY + DAY_MICROS), rows: 9, covered: &[] };
        assert!(!slice_retires(&file, &publish));
    }

    /// Tiers publish independently, so the one exported gauge slot must SUM
    /// per-tier counts rather than store the latest publish's.
    #[test]
    fn the_untagged_gauge_sums_tiers_rather_than_letting_one_mask_another() {
        let per_tier: dashmap::DashMap<String, u64> = dashmap::DashMap::new();
        let exported = || -> u64 { per_tier.iter().map(|entry| *entry.value()).sum() };

        per_tier.insert("otel_logs_and_spans_rollup_dashboard_1m_v4".to_owned(), 67);
        assert_eq!(exported(), 67);

        per_tier.insert("otel_logs_and_spans_rollup_dashboard_1h_v3".to_owned(), 0);
        assert_eq!(exported(), 67, "a clean tier's publish must not hide another tier's damage");

        // Zero only when EVERY tier is clean, which is what makes "alarm on > 0" sound.
        per_tier.insert("otel_logs_and_spans_rollup_dashboard_1m_v4".to_owned(), 0);
        assert_eq!(exported(), 0);
    }

    #[test]
    fn ranges_cover_needs_an_unbroken_run_past_the_inclusive_end() {
        assert!(ranges_cover(&[(DAY + HOUR, DAY + 2 * HOUR), (DAY, DAY + HOUR)], (DAY, DAY + 2 * HOUR - 1)));
        // Reaching exactly the inclusive end is NOT enough: a slice end is
        // exclusive, so a row AT `hi` would not be reproduced.
        assert!(!ranges_cover(&[(DAY, DAY + HOUR)], (DAY, DAY + HOUR)));
        assert!(!ranges_cover(&[], (DAY, DAY)));
        // A gap anywhere, even one covered by a LATER range, breaks the proof.
        assert!(!ranges_cover(&[(DAY, DAY + HOUR), (DAY + 2 * HOUR, DAY + 9 * HOUR)], (DAY, DAY + 3 * HOUR)));
    }

    /// The complement of the live tagged ranges is what must be REBUILT.
    #[test]
    fn uncovered_gaps_are_the_complement_of_the_live_tagged_ranges() {
        // Nothing tagged: the whole span is the gap.
        assert_eq!(uncovered_gaps(&[(DAY, DAY + 2 * HOUR)], &[]), vec![(DAY, DAY + 2 * HOUR)]);
        // One interior hole between two published slices.
        assert_eq!(uncovered_gaps(&[(DAY, DAY + 3 * HOUR)], &[(DAY, DAY + HOUR), (DAY + 2 * HOUR, DAY + 3 * HOUR)]), vec![(DAY + HOUR, DAY + 2 * HOUR)]);
        // Fully covered: the last range reaching exactly the exclusive end is enough.
        assert!(uncovered_gaps(&[(DAY, DAY + HOUR)], &[(DAY, DAY + HOUR)]).is_empty());
        // Ranges that overrun the span are clipped to it, out-of-order input is
        // fine, and two files sharing a hole report it once.
        assert_eq!(
            uncovered_gaps(&[(DAY + HOUR, DAY + 2 * HOUR), (DAY + HOUR, DAY + 2 * HOUR)], &[(DAY + 90 * 60_000_000, DAY + 9 * HOUR), (DAY, DAY + HOUR)]),
            vec![(DAY + HOUR, DAY + 90 * 60_000_000)]
        );
        // ADJACENT gaps are ONE hole: one unit per per-file statistics span would
        // shred the day into thousands of units.
        let minute = 60 * 1_000_000;
        assert_eq!(
            uncovered_gaps(&[(DAY, DAY + minute), (DAY + minute, DAY + 2 * minute), (DAY + 2 * minute, DAY + 3 * minute)], &[]),
            vec![(DAY, DAY + 3 * minute)],
            "three back-to-back holes are one hole"
        );
        assert_eq!(uncovered_gaps(&[(DAY, DAY + 2 * HOUR), (DAY + HOUR, DAY + 3 * HOUR)], &[]), vec![(DAY, DAY + 3 * HOUR)]);
        assert_eq!(
            uncovered_gaps(&[(DAY, DAY + HOUR), (DAY + 2 * HOUR, DAY + 3 * HOUR)], &[]),
            vec![(DAY, DAY + HOUR), (DAY + 2 * HOUR, DAY + 3 * HOUR)],
            "a real separation must NOT be merged away"
        );
    }

    /// `rebuild_slices` must align BEFORE merging, or a sub-minute separation
    /// survives the merge and aligns into two OVERLAPPING units.
    #[test]
    fn rebuild_slices_aligns_before_merging_so_a_sub_minute_separation_is_one_unit() {
        const DAY: i64 = 86_400_000_000;
        let floor = crate::maintenance_coordinator::MIN_SLICE_MICROS;
        let day_end = DAY + DAY;
        let near = vec![(DAY, DAY + floor / 3), (DAY + floor / 3 + 247_000, DAY + floor / 2)];
        assert_eq!(rebuild_slices(near.clone(), &[], DAY, day_end), vec![(DAY, DAY + floor)], "a 247ms separation is one minute of work");
        assert_eq!(crate::write::mem_buffer::merge_ranges(near).len(), 2);
        // A separation wider than the floor still yields two units, and a gap
        // contained by a live tagged slice is queued as that slice.
        assert_eq!(
            rebuild_slices(vec![(DAY, DAY + floor), (DAY + 3 * floor, DAY + 4 * floor)], &[], DAY, day_end),
            vec![(DAY, DAY + floor), (DAY + 3 * floor, DAY + 4 * floor)]
        );
        assert_eq!(rebuild_slices(vec![(DAY + floor, DAY + 2 * floor)], &[(DAY, DAY + 9 * floor)], DAY, day_end), vec![(DAY, DAY + 9 * floor)]);
        // Clamped to the partition: an overrunning gap must not select another
        // day's files.
        assert_eq!(rebuild_slices(vec![(day_end - floor, day_end + 5 * floor)], &[], DAY, day_end), vec![(day_end - floor, day_end)]);
    }

    #[test]
    fn hours_from_stats_json_bounds_the_hours_a_file_can_touch() {
        let day_start = chrono::NaiveDate::from_ymd_opt(2026, 8, 18).unwrap().and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros();
        let at = |hour: i64, minute: i64| day_start + hour * HOUR_MICROS + minute * 60 * 1_000_000;
        let bounds = |lo: i64, hi: i64| format!(r#"{{"minValues": {{"timestamp": {lo}}}, "maxValues": {{"timestamp": {hi}}}}}"#);

        // Epoch micros form: a file spanning 09:10..10:45 touches hours 9 and 10.
        let stats = format!(r#"{{"numRecords": 100, "minValues": {{"timestamp": {}}}, "maxValues": {{"timestamp": {}}}}}"#, at(9, 10), at(10, 45));
        assert_eq!(hours_from_stats_json(&stats, day_start), Some(0b11 << 9));

        // RFC 3339 form: a point file touches exactly one hour.
        let stats = r#"{"minValues": {"timestamp": "2026-08-18T03:00:00Z"}, "maxValues": {"timestamp": "2026-08-18T03:59:59.999999Z"}}"#;
        assert_eq!(hours_from_stats_json(stats, day_start), Some(1 << 3));

        // A whole-day file is honestly all hours.
        assert_eq!(hours_from_stats_json(&bounds(day_start, day_start + 24 * HOUR_MICROS - 1), day_start), Some(ALL_HOURS));

        // Bounds spilling outside the partition day are clamped, never trusted
        // into an empty mask.
        assert_eq!(hours_from_stats_json(&bounds(day_start - 5 * HOUR_MICROS, at(2, 0)), day_start), Some(0b111));
        let stats = bounds(day_start - 5 * HOUR_MICROS, day_start - HOUR_MICROS);
        assert_eq!(hours_from_stats_json(&stats, day_start), None, "a file wholly outside the day must read as unknown, not as nothing");

        // No stats, no timestamp bounds, garbage: all unknown.
        assert_eq!(hours_from_stats_json(r#"{"numRecords": 5}"#, day_start), None);
        assert_eq!(hours_from_stats_json("not json", day_start), None);
    }

    fn spec() -> RollupSpec {
        crate::schema::get_schema(SOURCE).expect("source schema").rollups.first().expect("declared rollup").clone()
    }

    /// APPEND-AND-MERGE EQUIVALENCE — the property the whole model rests on:
    /// partials over two disjoint halves, merged, must equal one rebuild over the
    /// union. A violation is silent, since both answers are well-formed.
    #[tokio::test]
    async fn partials_of_two_halves_merge_to_one_rebuild() {
        use arrow::array::Float64Array;
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("project_id", DataType::Utf8, false),
            // The aggregate SQL filters on the PARTITION columns, so a batch
            // handed to `rollup_partial_for_batches` must carry `date`.
            Field::new("date", DataType::Utf8, false),
            Field::new("svc", DataType::Utf8, true),
            Field::new("duration", DataType::Float64, true),
        ]));
        // Two services x two minutes, so the merge has to fold real groups.
        let rows = |from: i64, n: i64| -> RecordBatch {
            let times: Vec<i64> = (0..n).map(|i| (from + i % 2) * 60_000_000).collect();
            let svcs: Vec<&str> = (0..n).map(|i| if i % 3 == 0 { "api" } else { "web" }).collect();
            let durs: Vec<f64> = (0..n).map(|i| (i * 7 % 13) as f64).collect();
            RecordBatch::try_new(
                schema.clone(),
                vec![
                    Arc::new(TimestampMicrosecondArray::from(times).with_timezone("UTC")),
                    Arc::new(StringArray::from(vec!["p"; n as usize])),
                    Arc::new(StringArray::from(vec!["1970-01-01"; n as usize])),
                    Arc::new(StringArray::from(svcs)),
                    Arc::new(Float64Array::from(durs)),
                ],
            )
            .expect("batch")
        };
        let spec = RollupSpec {
            grain: "1m".into(),
            name: Some("equiv".into()),
            dimensions: vec!["svc".into()],
            measures: vec![
                RollupMeasure { name: "c".into(), agg: "count".into(), column: None, filter: None },
                RollupMeasure { name: "s".into(), agg: "sum".into(), column: Some("duration".into()), filter: None },
                RollupMeasure { name: "lo".into(), agg: "min".into(), column: Some("duration".into()), filter: None },
                RollupMeasure { name: "hi".into(), agg: "max".into(), column: Some("duration".into()), filter: None },
            ],
            derive_from: None,
            backfill_days: None,
            unnest: None,
            rows_with: None,
        };
        let ctx = datafusion::prelude::SessionContext::new();
        let (first, second) = (rows(0, 9), rows(0, 7));
        let window = (0, 10 * 60_000_000);
        let date = "1970-01-01";

        // APPEND side: each half aggregated on its own, exactly as a flush would.
        let mut appended = Vec::new();
        for half in [&first, &second] {
            appended.extend(rollup_partial_for_batches(&ctx, &spec, "p", date, std::slice::from_ref(half), window).await.expect("partial"));
        }
        assert!(appended.len() >= 2, "precondition: two independent partials, not one combined aggregate");

        // MERGE the appended partials the way the read path does.
        let states = format!("__states_{}", uuid::Uuid::new_v4().simple());
        let partial_schema = appended[0].schema();
        ctx.register_table(states.as_str(), Arc::new(datafusion::datasource::MemTable::try_new(partial_schema, vec![appended.clone()]).expect("states")))
            .expect("register states");
        let merged = ctx
            .sql(&format!("SELECT svc, SUM(c) AS c, SUM(s) AS s, MIN(lo) AS lo, MAX(hi) AS hi FROM {states} GROUP BY svc ORDER BY svc"))
            .await
            .expect("merge plan")
            .collect()
            .await
            .expect("merge");

        // REBUILD side: one aggregate over the union of the same rows.
        let raw = format!("__raw_{}", uuid::Uuid::new_v4().simple());
        ctx.register_table(raw.as_str(), Arc::new(datafusion::datasource::MemTable::try_new(schema.clone(), vec![vec![first, second]]).expect("raw")))
            .expect("register raw");
        let rebuilt = ctx
            .sql(&format!("SELECT svc, COUNT(*) AS c, SUM(duration) AS s, MIN(duration) AS lo, MAX(duration) AS hi FROM {raw} GROUP BY svc ORDER BY svc"))
            .await
            .expect("rebuild plan")
            .collect()
            .await
            .expect("rebuild");

        let show = |batches: &[RecordBatch]| arrow::util::pretty::pretty_format_batches(batches).expect("format").to_string();
        assert_eq!(show(&merged), show(&rebuilt), "appending partials and merging them must equal one rebuild over the same rows");
    }

    /// The two SQL arms `First` adds.
    #[test]
    fn first_picks_the_value_by_its_companion_on_both_legs() {
        let columns = ["landing_url".to_owned(), "landing_at".to_owned()];
        assert_eq!(
            Merge::First.partial_states(&columns),
            vec!["first_value(landing_url ORDER BY landing_at NULLS LAST)".to_owned(), "MIN(landing_at)".to_owned()],
            "the rollup leg picks the value BY the companion and minimises the companion itself"
        );
        let states = ["__s0_0".to_owned(), "__s0_1".to_owned()];
        assert_eq!(Merge::First.sql(&states), "first_value(__s0_0 ORDER BY __s0_1 NULLS LAST)");
        assert_eq!(Merge::First.arity(), columns.len());
    }

    /// A `first` measure and its companion: the first non-empty landing URL.
    fn first_spec() -> RollupSpec {
        let filter = Some("attributes___url___path <> ''".to_owned());
        RollupSpec {
            grain: "1m".into(),
            name: Some("first_test".into()),
            dimensions: vec!["kind".into()],
            measures: vec![
                RollupMeasure { name: "landing_url".into(), agg: "first".into(), column: Some("attributes___url___path".into()), filter: filter.clone() },
                RollupMeasure { name: "landing_at".into(), agg: "min".into(), column: Some("timestamp".into()), filter },
            ],
            derive_from: None,
            backfill_days: None,
            unnest: None,
            rows_with: None,
        }
    }

    /// Value and companion must be selected by the same FILTER, or they describe
    /// different rows and the merge picks a value that was never first.
    #[test]
    fn a_first_measure_builds_value_and_companion_over_the_same_rows() {
        let sql = build_partition_sql(&first_spec(), SOURCE, "p", "2026-01-15").expect("builds");
        assert!(sql.contains("first_value(attributes___url___path ORDER BY timestamp) FILTER (WHERE attributes___url___path <> '') AS landing_url"), "{sql}");
        assert!(sql.contains("MIN(timestamp) FILTER (WHERE attributes___url___path <> '') AS landing_at"), "{sql}");
    }

    /// The coarse tier orders by the COMPANION with NULLS LAST, never by the base
    /// tier's bucket: a fine bucket that matched nothing stores NULLs and would
    /// otherwise win whenever it is the earliest.
    #[test]
    fn a_derived_first_orders_by_the_companion_with_nulls_last() {
        let mut coarse = first_spec();
        coarse.grain = "1h".into();
        coarse.name = Some("first_test_1h".into());
        coarse.derive_from = Some("first_test".into());
        let sql = build_partition_sql_from(&coarse, SOURCE, "src_rollup_first_test", "p", "2026-01-15").expect("builds");

        assert!(sql.contains("first_value(landing_url ORDER BY landing_at NULLS LAST) AS landing_url"), "{sql}");
        assert!(sql.contains("MIN(landing_at) AS landing_at"), "{sql}");
        // Ordering by the bucket is the bug this test exists to prevent.
        assert!(!sql.contains("ORDER BY timestamp"), "a derived first must not order by the base tier's bucket: {sql}");
    }

    /// `first_value` is the one aggregate allowed to carry an ORDER BY, and only
    /// by `timestamp` ascending.
    #[tokio::test]
    async fn only_first_value_ordered_by_timestamp_passes_the_order_by_gate() {
        let state = session().await;
        let route = async |order: &str| {
            let sql = format!(
                "SELECT first_value(name ORDER BY {order}) FROM {SOURCE} \
                 WHERE project_id = 'p' AND timestamp >= to_timestamp_micros(1786500000000000) GROUP BY kind"
            );
            route_for(&state, &sql).await
        };

        assert!(
            matches!(route("timestamp").await, Err(MissReason::MissingMeasure)),
            "ordering by timestamp must pass the gate and decline only for want of a measure"
        );
        for refused in ["duration", "timestamp DESC"] {
            assert!(matches!(route(refused).await, Err(MissReason::NonDecomposableAggregate)), "`ORDER BY {refused}` must still be refused outright");
        }
    }

    /// `time_bucket(INTERVAL '1 hour', …)` is the same bucket as `time_bucket('1 hour', …)`;
    /// only the string spelling used to route, so a hand-written query scanned raw.
    #[tokio::test]
    async fn an_interval_bucket_width_routes_like_its_string_spelling() {
        let state = session().await;
        let sql = |width: &str| {
            format!(
                "SELECT time_bucket({width}, timestamp), count(*) FROM {SOURCE} WHERE project_id = 'p' AND timestamp >= to_timestamp_micros(1786500000000000) AND timestamp < to_timestamp_micros(1789092000000000) GROUP BY 1"
            )
        };
        let route = async |width: &str| route_for(&state, &sql(width)).await.map(|route| route.is_some());
        assert_eq!(route("INTERVAL '1 hour'").await, Ok(true), "an INTERVAL width must route");
        assert_eq!(route("'1 hour'").await, Ok(true));
        assert!(route("INTERVAL '1 month'").await.is_err(), "a month is not a fixed width and must not route");
    }

    /// An open-ended window must route, and the trailing fringe must stay open
    /// or the rewrite drops the newest rows.
    #[tokio::test]
    async fn an_open_ended_window_routes_and_keeps_an_open_raw_tail() {
        let state = session().await;
        let sql = format!(
            "SELECT count(*) FROM {SOURCE} WHERE project_id = 'p' AND timestamp >= to_timestamp_micros(1786500000000000) GROUP BY resource___service___name"
        );
        let route = route_for(&state, &sql).await;
        assert!(route.is_ok(), "an open-ended window must route: {route:?}");
        let generated = hybrid_sql(&route.expect("route").expect("a route"), crate::support::now_micros());
        let tail = generated.rsplit("timestamp >=").next().expect("a trailing range");
        assert!(!tail.contains("timestamp <"), "the trailing raw range must stay open-ended, got: {generated}");
    }

    /// The interior and its complement must cover the window exactly once out to
    /// `OPEN_END`: a gap drops rows, an overlap doubles them, undetectably.
    #[test]
    fn an_open_ended_window_is_still_partitioned_exactly() {
        let (grain, lo) = (60_000_000i64, 1_786_500_000_000_000i64);
        let horizon = lo + grain * 90;
        let inner = interiors(lo, lo + grain * 100, grain, horizon, &[(lo, horizon)]);
        assert!(!inner.is_empty(), "the fixture must produce an interior to complement");

        let mut ranges: Vec<(i64, i64)> = inner.iter().chain(complement(lo, OPEN_END, &inner).iter()).copied().collect();
        ranges.sort_unstable();
        assert_eq!(ranges.first().expect("ranges").0, lo, "coverage must start at lo");
        assert_eq!(ranges.last().expect("ranges").1, OPEN_END, "coverage must run to the open end, or the newest rows are dropped");
        for pair in ranges.windows(2) {
            assert_eq!(pair[0].1, pair[1].0, "no gap and no overlap between {:?} and {:?}", pair[0], pair[1]);
        }
    }

    /// A `text_match` hint whose own predicate was consumed as a DIMENSION filter
    /// must not be left behind in the promotable set.
    #[tokio::test]
    async fn a_hint_beside_a_dimension_filter_does_not_become_a_residual() {
        let state = session().await;
        let hinted = format!(
            "SELECT count(*) FROM {SOURCE} WHERE project_id = 'p' AND kind = 'server' AND text_match(kind, 'server')              AND timestamp >= to_timestamp_micros(1786500000000000) AND timestamp < to_timestamp_micros(1786530000000000)              GROUP BY resource___service___name"
        );
        let plain = hinted.replace(" AND text_match(kind, 'server')", "");
        let (with, without) = (route_for(&state, &hinted).await, route_for(&state, &plain).await);
        assert!(without.is_ok(), "the un-hinted control must route: {without:?}");
        assert_eq!(with.is_ok(), without.is_ok(), "a hint must not change whether the query routes: {with:?}");
    }

    /// The IN-list spelling: `tantivy_rewriter` expands `kind IN (a, b)` into an
    /// OR of per-item `text_match` calls, so the leftover hint is an `Or` tree,
    /// invisible to a stripper that only looks at the top of each conjunct.
    #[tokio::test]
    async fn an_in_list_hint_or_tree_does_not_become_a_residual() {
        let state = session().await;
        let hint = " AND (text_match(kind, 'server') OR text_match(kind, 'client'))";
        let plain = format!(
            "SELECT count(*) FROM {SOURCE} WHERE project_id = 'p' AND kind IN ('server', 'client')              AND timestamp >= to_timestamp_micros(1786500000000000) AND timestamp < to_timestamp_micros(1786530000000000)              GROUP BY resource___service___name"
        );
        let hinted = plain.replace(" AND timestamp >=", &format!("{hint} AND timestamp >="));
        let (with, without) = (route_for(&state, &hinted).await, route_for(&state, &plain).await);
        assert_eq!(with.is_ok(), without.is_ok(), "an OR-of-text_match hint must not change whether the query routes: hinted={with:?} plain={without:?}");
    }

    /// `tantivy_rewriter` additively ANDs `text_match` hints beside a predicate it
    /// can accelerate, and not the same ones on both sides — so hint arity must
    /// not decide whether a panel routes.
    #[test]
    fn a_filter_carrying_tantivy_hints_matches_the_same_filter_without_them() {
        use datafusion::logical_expr::{col, lit};
        for udf in [crate::tantivy::udf::text_match_udf(), datafusion::logical_expr::ScalarUDF::from(crate::tantivy::udf::RoutingHintUdf::default())] {
            let text_match = |args: Vec<datafusion::logical_expr::Expr>| {
                datafusion::logical_expr::Expr::ScalarFunction(datafusion::logical_expr::expr::ScalarFunction::new_udf(udf.clone().into(), args))
            };
            let base = col("kind").eq(lit("server")).or(col("name").eq(lit("monoscope.http")));
            // What the declared measure filter canonicalizes to (one hint).
            let declared = col("kind").eq(lit("server")).and(text_match(vec![col("kind"), lit("server")])).or(col("name").eq(lit("monoscope.http")));
            // What the query carries: a second hint, in the three-arg arity.
            let query = col("kind")
                .eq(lit("server"))
                .and(text_match(vec![col("kind"), lit("server")]))
                .and(text_match(vec![col("kind"), lit("server"), lit("eq")]))
                .or(col("name").eq(lit("monoscope.http")));
            assert_eq!(canonical_and([&query]), canonical_and([&declared]), "hint arity must not decide whether a panel routes");
            assert_eq!(canonical_and([&query]), canonical_and([&base]), "a hint is an accelerator, not a predicate");
        }
    }

    /// `AND` is idempotent, so a conjunct the optimizer leaves on both the Filter
    /// node and the TableScan's `partial_filters` must canonicalize once.
    #[test]
    fn a_conjunct_repeated_by_the_planner_canonicalizes_once() {
        use datafusion::logical_expr::{col, lit};
        let (left, right) = (col("kind").eq(lit("server")), col("name").eq(lit("monoscope.http")));
        let once = canonical_and([&left, &right]);
        assert_eq!(canonical_and([&left, &right, &left]), once, "a repeated conjunct must not change the canonical form");
        assert_eq!(canonical_and([&right, &left, &right, &left]), once, "order and multiplicity must both be canonical");
        assert!(!once.contains(" AND ") || once.matches(" AND ").count() == 1, "two distinct conjuncts join exactly once: {once}");
    }

    /// A derived tier reads the BASE TIER, which is merge-on-read: a rebuilt
    /// bucket appends a new version instead of replacing the old one. If that
    /// input is not deduped, the derived aggregate SUMs every superseded
    /// version and the tier is permanently wrong until the day is rebuilt.
    #[test]
    fn a_merge_on_read_input_is_deduped_before_the_rollup_aggregate() {
        let base = crate::schema::get_schema("otel_logs_and_spans_rollup_dashboard_1m_v4").expect("the 1m tier is a declared rollup target");
        // `rollup_tier_dedup` exists because the maintenance read registers the
        // tier directly rather than through the routing table, so it cannot rely
        // on the planner having inserted a `DedupExec`.
        assert_eq!(base.dedup_keys, ["timestamp", "id"], "a rollup tier must declare its identity so reads collapse versions");
        let (keys, tiebreak, tombstone) = rollup_tier_dedup(base).expect("a generated tier carries timestamp/id/updated_at");

        let dedup = SliceDedup { keys: &keys, tiebreak: Some(tiebreak), tombstone };
        let sql = slice_input_sql(base, SliceInput::Deduplicate(dedup), "__raw", "p", (0, 60_000_000), "", None);
        assert!(sql.contains("ROW_NUMBER() OVER (PARTITION BY"), "a merge-on-read input must be collapsed to one row per key, got: {sql}");
        assert!(sql.contains("__tf_rn = 1"), "the collapse must keep exactly one version per key, got: {sql}");
        assert!(
            sql.contains("\"updated_at\" DESC NULLS LAST"),
            "it must keep the GREATEST version — keeping an arbitrary one is a different wrong answer, got: {sql}"
        );

        // No dedup means the aggregate above sums every version; kept as contrast.
        let undeduped = slice_input_sql(base, SliceInput::Unversioned, "__raw", "p", (0, 60_000_000), "", None);
        assert!(!undeduped.contains("__tf_rn"), "no dedup means a bare SELECT; this is the shape that over-counted");
    }

    #[tokio::test]
    async fn series_shards_produce_complete_groups_after_winner_selection() -> anyhow::Result<()> {
        use arrow::{array::AsArray, datatypes::Int64Type};
        let source = crate::schema::get_schema("otel_metrics").expect("metrics");
        let tier = |name| source.rollups.iter().find(|spec| spec.name.as_deref() == Some(name)).expect("tier");
        let spec = tier("series_5m_v1");
        assert!(slice_shards(source, tier("metrics_1m_v2"), false, 3).1);
        assert!(slice_shards(source, spec, true, 3).1);
        let (predicates, merge) = slice_shards(source, spec, false, 3);
        assert!(!merge);
        let ctx = datafusion::prelude::SessionContext::new();
        ctx.register_udf(crate::read::functions::hash_bucket_udf());
        let points = ctx
            .sql(
                "SELECT 'p' AS project_id, DATE '1970-01-01' AS date, to_timestamp_micros(ts) AS timestamp, \
            'requests' AS metric_name, CAST(i AS VARCHAR) AS series_id, 'DELTA' AS aggregation_temporality, value, updated_at, deleted \
            FROM generate_series(1, 64) AS ids(i) CROSS JOIN (VALUES (1, 999, 1, false), (1, 4, 2, false), \
            (2, 123, 1, false), (2, 0, 2, true), (3, 5, 1, false)) v(ts, value, updated_at, deleted)",
            )
            .await?
            .collect()
            .await?;
        let present = points[0].schema().fields().iter().map(|field| field.name().clone()).collect();
        ctx.register_table("points", std::sync::Arc::new(datafusion::datasource::MemTable::try_new(points[0].schema(), vec![points])?))?;
        let range = (0, 300_000_000);
        let sql = build_cohort_sql_range_mode(spec, "winners", &["p".into()], "1970-01-01", range, false)?;
        let mut partials = Vec::new();
        for (i, predicate) in predicates.enumerate() {
            let dedup = SliceDedup { keys: &source.dedup_keys, tiebreak: source.dedup_tiebreak.as_deref(), tombstone: source.tombstone_column.as_deref() };
            let input = slice_input_sql(source, SliceInput::Deduplicate(dedup), "points", "p", range, &predicate, Some(&present));
            partials.push(format!("SELECT {i} AS shard, * FROM (WITH winners AS ({input}) {sql})"));
        }
        let check = format!(
            "SELECT count(*), count(DISTINCT series_id), count(DISTINCT shard), \
            count(*) FILTER (WHERE value_first = 4 AND value_sum = 9 AND value_max = 5) FROM ({})",
            partials.join(" UNION ALL ")
        );
        let result = ctx.sql(&check).await?.collect().await?;
        assert_eq!(result[0].columns().iter().map(|c| c.as_primitive::<Int64Type>().value(0)).collect_vec(), [64, 64, 3, 64]);
        let aggregate = ctx.sql(&partials[0]).await?.collect().await?;
        let generations = HashMap::from([("p".to_owned(), "gen".to_owned())]);
        let direct = to_rollup_batches_by_project(spec, "otel_metrics", "1970-01-01", &generations, &aggregate, true)?;
        let merged = to_rollup_batches_by_project(spec, "otel_metrics", "1970-01-01", &generations, &direct["p"], false)?;
        assert_eq!(direct["p"][0].column_by_name("id"), merged["p"][0].column_by_name("id"), "bucket ids must survive the target-schema cast");
        Ok(())
    }

    #[test_case::test_case(true ; "winning tombstones remain filtered")]
    #[test_case::test_case(false ; "legacy input without tombstone column")]
    #[tokio::test]
    async fn certified_slice_input_filters_tombstones_without_winner_selection(has_tombstone: bool) -> anyhow::Result<()> {
        let schema = crate::schema::get_schema(SOURCE).expect("source schema");
        let ctx = datafusion::prelude::SessionContext::new();
        let deleted = if has_tombstone { ", deleted" } else { "" };
        let rows = ctx
            .sql(&format!(
                "SELECT project_id, id, to_timestamp_micros(ts) AS timestamp{deleted} FROM \
             (VALUES ('p', 'live', 1, false), ('p', 'null', 2, NULL), ('p', 'gone', 3, true), \
             ('q', 'foreign', 4, false), ('p', 'end', 60000000, false), ('p', 'before', -1, false), \
             ('p', 'shard', 4, false)) AS rows(project_id, id, ts, deleted)"
            ))
            .await?
            .collect()
            .await?;
        let present = rows[0].schema().fields().iter().map(|field| field.name().clone()).collect();
        ctx.register_table("__raw", std::sync::Arc::new(datafusion::datasource::MemTable::try_new(rows[0].schema(), vec![rows])?))?;
        let sql = slice_input_sql(
            schema,
            SliceInput::Certified { tombstone: schema.tombstone_column.as_deref() },
            "__raw",
            "p",
            (0, 60_000_000),
            " AND id <> 'shard'",
            Some(&present),
        );
        assert!(!sql.contains("ROW_NUMBER"), "certified input must not repeat winner selection");
        let result = ctx.sql(&format!("SELECT id FROM ({sql}) ORDER BY id")).await?.collect().await?;
        let ids = result
            .iter()
            .flat_map(|batch| (0..batch.num_rows()).map(|row| arrow::util::display::array_value_to_string(batch.column(0), row)))
            .collect::<Result<Vec<_>, _>>()?;
        assert_eq!(ids, if has_tombstone { vec!["live", "null"] } else { vec!["gone", "live", "null"] });
        Ok(())
    }

    /// A measure the SPEC declares but the physical table lacks must project
    /// NULL, not fail the unit — adding a measure to a spec does not evolve the
    /// existing rollup table, and no file holds a value for it anyway.
    #[test]
    fn a_measure_the_physical_table_lacks_projects_null_instead_of_failing() {
        let base = crate::schema::get_schema("otel_logs_and_spans_rollup_dashboard_1m_v4").expect("the 1m tier is a declared rollup target");
        let (keys, tiebreak, tombstone) = rollup_tier_dedup(base).expect("a generated tier carries timestamp/id/updated_at");
        let dedup = || SliceDedup { keys: &keys, tiebreak: Some(tiebreak), tombstone };
        // Everything except the measure added later.
        let present: std::collections::HashSet<String> = base.fields.iter().map(|field| field.name.clone()).filter(|name| name != "duration_digest").collect();
        assert!(base.fields.iter().any(|field| field.name == "duration_digest"), "precondition: the spec declares it");

        let sql = slice_input_sql(base, SliceInput::Deduplicate(dedup()), "__raw", "p", (0, 60_000_000), "", Some(&present));
        assert!(sql.contains("NULL AS \"duration_digest\""), "the absent measure must be projected NULL, got: {sql}");
        assert!(sql.contains("\"server_duration_digest\", ") || sql.contains(", \"server_duration_digest\""), "present columns must still be read, got: {sql}");
        assert!(!sql.contains("NULL AS \"server_duration_digest\""), "a column the table HAS must not be nulled, got: {sql}");
        // The outer projection names it, so downstream measure SQL resolves.
        assert!(sql.matches("\"duration_digest\"").count() >= 2, "the outer select must expose it too, got: {sql}");

        // Same for the undeduped path — `SELECT *` returns only physical columns,
        // so it cannot stand in once anything is missing.
        let undeduped = slice_input_sql(base, SliceInput::Unversioned, "__raw", "p", (0, 60_000_000), "", Some(&present));
        assert!(undeduped.contains("NULL AS \"duration_digest\""), "the bare-select path must project too, got: {undeduped}");

        // And when nothing is missing, the shape is unchanged.
        let all: std::collections::HashSet<String> = base.fields.iter().map(|field| field.name.clone()).collect();
        assert!(!slice_input_sql(base, SliceInput::Unversioned, "__raw", "p", (0, 60_000_000), "", Some(&all)).contains("NULL AS"));
        assert!(!slice_input_sql(base, SliceInput::Deduplicate(dedup()), "__raw", "p", (0, 60_000_000), "", Some(&all)).contains("NULL AS"));
    }

    #[test]
    fn declared_rollup_is_generated_with_its_configured_fields() {
        let source = crate::schema::get_schema(SOURCE).expect("source schema");
        let spec = spec();
        let target = crate::schema::get_schema(&spec.table_name(SOURCE)).expect("generated rollup schema");
        for name in spec.dimensions.iter().chain(spec.measures.iter().map(|measure| &measure.name)) {
            assert!(target.fields.iter().any(|field| field.name == *name), "missing configured rollup field `{name}`");
        }
        assert!(target.fields.iter().any(|field| field.name == "rollup_generation"));
        assert_eq!(target.partitions, source.partitions);
        assert!(!target.version_append);
        // Both tiers get the SAME identity, base and derived alike.
        assert_eq!(target.dedup_keys, ["timestamp", "id"], "every rollup tier declares the same identity");
        assert_eq!(target.dedup_tiebreak.as_deref(), Some("updated_at"), "keep-greatest needs the tiebreak");
    }

    /// A cell built under `before` carries the whole-spec generation id; recovery
    /// recomputes it from `after` restricted to what the cell says it holds, so
    /// adding a measure must not orphan it while redefining one must.
    #[test]
    fn adding_a_measure_keeps_older_cells_current_and_redefining_one_does_not() {
        let mut before = spec();
        before.measures.pop().expect("the spec declares measures");
        let held: Vec<String> = before.measures.iter().map(|measure| measure.name.clone()).collect();
        let after = spec();
        assert_eq!(
            generation_id(&before, SOURCE, "p", "2026-08-15", None),
            generation_id(&after, SOURCE, "p", "2026-08-15", Some(&held)),
            "a cell built before the measure existed must stay current"
        );

        let mut redefined = after.clone();
        redefined.measures[0].filter = Some("status_code = 500".to_owned());
        assert_ne!(
            generation_id(&after, SOURCE, "p", "2026-08-15", Some(&held)),
            generation_id(&redefined, SOURCE, "p", "2026-08-15", Some(&held)),
            "redefining a measure the cell HOLDS must still orphan it"
        );
        let mut regrouped = after.clone();
        regrouped.dimensions.push("name".to_owned());
        assert_ne!(
            generation_id(&after, SOURCE, "p", "2026-08-15", Some(&held)),
            generation_id(&regrouped, SOURCE, "p", "2026-08-15", Some(&held)),
            "a different GROUP BY is a different row set, whatever the cell holds"
        );
    }

    #[test]
    fn build_sql_uses_exact_count_and_tdigest_states() {
        let sql = build_partition_sql(&spec(), SOURCE, "pro'ject", "2026-08-01").expect("valid SQL");
        assert!(sql.contains("COUNT(duration) AS duration_count"));
        assert!(sql.contains("percentile_agg(CAST(duration AS DOUBLE))"));
        assert!(sql.contains("project_id = 'pro''ject'"));
        assert!(sql.contains("GROUP BY 1, 2, 3, 4"));
    }

    /// The two SQL shapes an `hll` measure has to produce: build the sketch from
    /// raw rows, and RE-AGGREGATE it when a coarse tier derives from a fine one.
    /// Getting the second wrong is silent: `SUM` over a Binary column is the
    /// default branch.
    #[test]
    fn an_hll_measure_builds_a_sketch_and_re_aggregates_as_one() {
        let spec = |derive_from: Option<&str>| RollupSpec {
            grain: "1h".into(),
            name: Some("hll_shape".into()),
            dimensions: vec!["kind".into()],
            measures: vec![crate::schema::RollupMeasure {
                name: "traces".into(),
                agg: "hll".into(),
                column: Some("context___trace_id".into()),
                filter: Some("kind = 'server'".into()),
            }],
            derive_from: derive_from.map(str::to_string),
            backfill_days: None,
            unnest: None,
            rows_with: None,
        };
        let raw = build_partition_sql(&spec(None), SOURCE, "project", "2026-08-01").expect("valid SQL");
        assert!(raw.contains("hll_agg(context___trace_id) FILTER (WHERE kind = 'server') AS traces"), "{raw}");

        // The declared filter is deliberately NOT re-applied on the derived leg:
        // the base row already had it, and its columns do not exist there.
        let derived = build_partition_sql_from(&spec(Some("fine")), SOURCE, "fine_table", "project", "2026-08-01").expect("valid SQL");
        assert!(derived.contains("hll_merge(CAST(traces AS BYTEA)) AS traces"), "{derived}");
        assert!(!derived.contains("FILTER"), "the derived leg must not re-apply the measure filter: {derived}");
    }

    /// `hll_agg` folds to the merged STATE; the `distinct_count` accessor stays in
    /// the projection above, as `approx_percentile` does over `percentile_agg`.
    #[test]
    fn the_hll_merge_folds_states_and_leaves_the_accessor_alone() {
        assert_eq!(Merge::Hll.arity(), 1);
        assert_eq!(Merge::Hll.partial_op(), "hll_merge");
        assert_eq!(Merge::Hll.sql(&["__s0_0".to_string()]), "hll_merge(__s0_0)");
    }

    const TARGET: &str = "otel_logs_and_spans_rollup_dashboard_1m_v4";
    /// Ten grains wide: a window narrower than `MIN_INTERIOR_BUCKETS` grains can
    /// never route, so it would exercise the rejection path, not the matcher.
    const WINDOW: &str = "timestamp >= to_timestamp_micros(60000000) AND timestamp < to_timestamp_micros(660000000)";
    const WIDE_HORIZON: i64 = 540_000_000;
    /// Exactly what the `server_*` measures declare.
    const SERVER: &str = "(kind = 'server' OR name = 'apitoolkit-http-span' OR name = 'monoscope.http')";

    /// A session with the custom functions plus an empty MemTable per named schema.
    fn session_over(tables: impl IntoIterator<Item = String>) -> datafusion::execution::context::SessionState {
        let mut ctx = datafusion::prelude::SessionContext::new();
        crate::read::functions::register_custom_functions(&mut ctx).expect("functions register");
        for table_name in tables {
            let table = datafusion::datasource::MemTable::try_new(crate::schema::get_schema(&table_name).expect("schema").schema_ref(), vec![vec![]])
                .expect("empty table");
            ctx.register_table(table_name.as_str(), Arc::new(table)).expect("register table");
        }
        ctx.state()
    }

    /// Register the source AND its generated rollup so a route can be planned
    /// back into a real logical plan.
    async fn session() -> datafusion::execution::context::SessionState {
        // Every declared tier: specs are tried coarsest-first, so a session
        // missing the coarse table could not plan a rewrite the matcher chose.
        let targets = crate::schema::get_schema(SOURCE).expect("source schema").rollups.iter().map(|spec| spec.table_name(SOURCE)).collect::<Vec<_>>();
        session_over(std::iter::once(SOURCE.to_string()).chain(targets))
    }

    async fn optimized(state: &datafusion::execution::context::SessionState, sql: &str) -> datafusion::logical_expr::LogicalPlan {
        state.optimize(&state.create_logical_plan(sql).await.expect("parse")).expect("optimize")
    }

    async fn route_for(state: &datafusion::execution::context::SessionState, sql: &str) -> Result<Option<RoutedRollup>, MissReason> {
        match_aggregates(&optimized(state, sql).await, state).await.map(|routes| routes.into_iter().next())
    }

    fn hashes_spec() -> RollupSpec {
        RollupSpec {
            grain: "1h".into(),
            name: Some("hashes_test".into()),
            dimensions: vec!["hash".into()],
            measures: vec![RollupMeasure { name: "c".into(), agg: "count".into(), column: None, filter: None }],
            derive_from: None,
            backfill_days: None,
            unnest: Some(crate::schema::RollupUnnest { column: "hashes".into(), dimension: "hash".into() }),
            rows_with: None,
        }
    }

    /// An unnest tier counts each row once under every DISTINCT element of its list,
    /// which is what makes `hash = x` over the tier equal `array_has(hashes, x)` over rows.
    #[tokio::test]
    async fn an_unnest_tier_counts_each_row_once_per_distinct_element() {
        use arrow::array::{ListBuilder, StringBuilder};
        let mut hashes = ListBuilder::new(StringBuilder::new());
        for row in [Some(vec!["a", "a", "b"]), Some(vec!["b"]), Some(vec![]), None, Some(vec!["c"])] {
            match row {
                Some(values) => {
                    values.into_iter().for_each(|value| hashes.values().append_value(value));
                    hashes.append(true);
                }
                None => hashes.append(false),
            }
        }
        let hashes = hashes.finish();
        let schema = Arc::new(Schema::new(vec![
            Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false),
            Field::new("project_id", DataType::Utf8, false),
            Field::new("date", DataType::Utf8, false),
            Field::new("hashes", hashes.data_type().clone(), true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(TimestampMicrosecondArray::from(vec![0, 1, 2, 3, 4]).with_timezone("UTC")),
                Arc::new(StringArray::from(vec!["p"; 5])),
                Arc::new(StringArray::from(vec!["1970-01-01"; 5])),
                Arc::new(hashes),
            ],
        )
        .expect("batch");
        let ctx = datafusion::prelude::SessionContext::new();
        let partial = rollup_partial_for_batches(&ctx, &hashes_spec(), "p", "1970-01-01", &[batch], (0, 3_600_000_000)).await.expect("partial");
        let counts: Vec<(String, i64)> = partial
            .iter()
            .flat_map(|batch| {
                let hash = arrow::compute::cast(batch.column_by_name("hash").expect("hash"), &DataType::Utf8).expect("cast");
                let hash = hash.as_any().downcast_ref::<StringArray>().expect("utf8").clone();
                let count = batch.column_by_name("c").expect("c").as_any().downcast_ref::<Int64Array>().expect("count").clone();
                (0..batch.num_rows()).map(move |row| (hash.value(row).to_string(), count.value(row)))
            })
            .sorted()
            .collect();
        assert_eq!(counts, [("a".into(), 1), ("b".into(), 2), ("c".into(), 1)], "a row counts once per distinct element; empty and null lists count nowhere");
    }

    /// Membership of the unnested column routes as equality on its element dimension;
    /// a multi-element ANY cannot, since one tier row per element would double count.
    #[test_case::test_case("array_has(hashes, 'x')" => Ok(vec!["hash = 'x'".to_string()]) ; "array_has")]
    #[test_case::test_case("hashes @> ARRAY['x']" => Ok(vec!["hash = 'x'".to_string()]) ; "contains one element")]
    #[test_case::test_case("array_has_any(hashes, ARRAY['x', 'y'])" => Err(MissReason::FilterNotEligible) ; "any of two declines")]
    // 10-03: an unpinned count routed here answered 1 for 4 rows — rows without a hash vanish.
    #[test_case::test_case("kind = 'server'" => Err(MissReason::FilterNotEligible) ; "a query pinning no element declines")]
    #[tokio::test]
    async fn membership_of_the_unnested_column_routes_as_element_equality(filter: &str) -> Result<Vec<String>, MissReason> {
        let state = session().await;
        let window = "timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(10800000000)";
        let sql =
            format!("SELECT time_bucket('1 hours', timestamp) AS tb, COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND {window} AND {filter} GROUP BY 1");
        let plan = optimized(&state, &sql).await;
        let datafusion::logical_expr::LogicalPlan::Aggregate(aggregate) = outermost_aggregates(&plan)[0] else { panic!("an aggregate") };
        let mut predicates = Vec::new();
        let source = source_and_filters(&aggregate.input, &mut predicates).expect("walkable");
        route_with_spec(&hashes_spec(), &source, SOURCE, &predicates, aggregate, None, &state).await.map(|route| route.row_filters)
    }

    /// The proposed `hashes_30m` tier: the endpoint dashboard's widgets (monoscope
    /// `endpoint-stats.yaml`), all scoped by `{{const-endpointFilter}}` = hash membership.
    fn endpoint_spec() -> RollupSpec {
        let m = |name: &str, agg: &str, column: Option<&str>, filter: Option<&str>| RollupMeasure {
            name: name.into(),
            agg: agg.into(),
            column: column.map(Into::into),
            filter: filter.map(Into::into),
        };
        RollupSpec {
            grain: "30m".into(),
            name: Some("hashes_30m".into()),
            dimensions: vec!["hash".into(), "attributes___http___response___status_code".into()],
            measures: vec![
                m("request_count", "count", None, None),
                m("duration_count", "count", Some("duration"), None),
                m("duration_sum", "sum", Some("duration"), None),
                m("duration_digest", "tdigest", Some("duration"), None),
                m("error_5xx_count", "count", None, Some("COALESCE(attributes___http___response___status_code, 0) >= 500")),
                m("apdex_satisfied_count", "count", Some("duration"), Some("duration <= 500000000")),
                m("apdex_tolerated_count", "count", Some("duration"), Some("duration <= 2000000000")),
            ],
            derive_from: None,
            backfill_days: None,
            unnest: Some(crate::schema::RollupUnnest { column: "hashes".into(), dimension: "hash".into() }),
            rows_with: None,
        }
    }

    /// Each endpoint widget, verbatim from prod's statement templates, against the proposed
    /// tier: the shapes it exists for must route, and the ones it cannot serve must decline.
    #[test_case::test_case("select extract(epoch from time_bucket('30 minutes', timestamp))::integer, 'value', count(*)::float as count_ from otel_logs_and_spans where project_id='p' and {W} and ((array_has(hashes, 'x'))) group by time_bucket('30 minutes', timestamp) order by time_bucket('30 minutes', timestamp) desc" => true ; "requests")]
    #[test_case::test_case("select extract(epoch from time_bucket('30 minutes', timestamp))::integer, 'value', (coalesce((coalesce(approx_percentile(0.95, percentile_agg(cast(duration as double precision))), 0)::float / nullif(1000000, 0)), 0))::float as arith_ from otel_logs_and_spans where project_id='p' and {W} and ((array_has(hashes, 'x') and duration is not null)) group by time_bucket('30 minutes', timestamp)" => true ; "p95 latency")]
    #[test_case::test_case("select extract(epoch from time_bucket('30 minutes', timestamp))::integer, 'value', round((coalesce(((count(*) filter (where coalesce(attributes___http___response___status_code, 0) >= 500)::float * 100.0) / nullif(count(*)::float, 0)), 0))::numeric, 2)::float as round_ from otel_logs_and_spans where project_id='p' and {W} and ((array_has(hashes, 'x'))) group by time_bucket('30 minutes', timestamp)" => true ; "error rate")]
    #[test_case::test_case("select extract(epoch from time_bucket('30 minutes', timestamp))::integer, coalesce(coalesce((attributes___http___response___status_code)::text, 'unknown')::text, 'null'), count(*)::float as count_ from otel_logs_and_spans where project_id='p' and {W} and ((array_has(hashes, 'x') and attributes___http___response___status_code is not null)) group by time_bucket('30 minutes', timestamp), coalesce(coalesce((attributes___http___response___status_code)::text, 'unknown')::text, 'null') limit 10000" => true ; "requests by status code")]
    #[test_case::test_case("select coalesce(attributes___http___response___status_code::text, 'unknown') as status_code, count(*)::text as count, round((count(*)::float * 100.0 / greatest(1, sum(count(*)) over ())::float)::numeric, 1)::float::text as pct, round((avg(duration) / 1e6)::numeric, 2)::text as avg_latency from otel_logs_and_spans where project_id='p' and hashes @> array['x'] and {W} group by attributes___http___response___status_code order by count(*) desc limit 20" => true ; "status code breakdown")]
    #[test_case::test_case("select round((sum(case when duration <= 500000000 then 1.0 when duration <= 2000000000 then 0.5 else 0 end)) / greatest(1, count(*))::numeric, 2)::float from otel_logs_and_spans where project_id='p' and hashes @> array['x'] and duration is not null and {W}" => true ; "apdex")]
    #[tokio::test]
    async fn the_endpoint_widgets_route_to_a_hash_tier(sql: &str) -> bool {
        let state = session().await;
        let sql = sql.replace("{W}", "timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(1209600000000)");
        let plan = optimized(&state, &sql).await;
        let aggregates = outermost_aggregates(&plan);
        let datafusion::logical_expr::LogicalPlan::Aggregate(original) = aggregates[0] else { panic!("an aggregate") };
        // As `match_aggregate`: match the pre-CSE shape.
        let inlined = inline_common_exprs(original);
        let aggregate = inlined.as_ref().unwrap_or(original);
        let mut predicates = Vec::new();
        let source = source_and_filters(&aggregate.input, &mut predicates).expect("walkable");
        let routed = route_with_spec(&endpoint_spec(), &source, SOURCE, &predicates, aggregate, None, &state).await;
        routed.is_ok()
    }

    /// monoscope's LLM pages aggregate the sparse GenAI rows per trace: a `rows_with` tier
    /// stores only those rows, and answers the query guarding the same column exactly.
    fn llm_spec() -> RollupSpec {
        const OP: &str = "attributes___gen_ai___operation___name";
        let m = |name: &str, agg: &str, column: Option<&str>, filter: Option<&str>| RollupMeasure {
            name: name.into(),
            agg: agg.into(),
            column: column.map(Into::into),
            filter: filter.map(Into::into),
        };
        let (model, tool) = (format!("{OP} IN ('chat', 'embeddings')"), format!("{OP} = 'execute_tool'"));
        RollupSpec {
            grain: "1h".into(),
            name: Some("llm_test".into()),
            dimensions: vec!["context___trace_id".into(), "attributes___gen_ai___conversation___id".into()],
            measures: vec![
                m("llm_calls", "count", None, Some(&model)),
                m("tool_calls", "count", None, Some(&tool)),
                m("tokens", "sum", Some("attributes___gen_ai___usage___input_tokens"), Some(&model)),
                m("errors", "count", None, Some("status_code = 'ERROR'")),
                m("started", "min", Some("timestamp"), None),
                m("ended", "max", Some("end_time"), None),
                m("preview", "first", Some("attributes___gen_ai___input___preview"), Some("attributes___gen_ai___input___preview IS NOT NULL")),
                m("preview_at", "min", Some("timestamp"), Some("attributes___gen_ai___input___preview IS NOT NULL")),
                m("distinct_args", "hll", Some("attributes___gen_ai___tool___call___arguments"), Some(&tool)),
            ],
            derive_from: None,
            backfill_days: None,
            unnest: None,
            rows_with: Some(OP.into()),
        }
    }

    #[test_case::test_case("AND attributes___gen_ai___operation___name IS NOT NULL" => Ok(true) ; "the guarded query routes")]
    #[test_case::test_case("" => Err(MissReason::FilterNotEligible) ; "an unguarded query reads rows the tier never stored")]
    #[test_case::test_case("AND duration IS NOT NULL" => Err(MissReason::FilterNotEligible) ; "a different guard is a different population")]
    #[tokio::test]
    async fn a_rows_with_tier_answers_only_its_guard(guard: &str) -> Result<bool, MissReason> {
        let state = session().await;
        let sql = format!(
            "SELECT context___trace_id, attributes___gen_ai___conversation___id, \
             count(*) FILTER (WHERE attributes___gen_ai___operation___name IN ('chat', 'embeddings')), \
             count(*) FILTER (WHERE attributes___gen_ai___operation___name = 'execute_tool'), \
             sum(attributes___gen_ai___usage___input_tokens) FILTER (WHERE attributes___gen_ai___operation___name IN ('chat', 'embeddings')), \
             count(*) FILTER (WHERE status_code = 'ERROR'), min(timestamp), max(end_time), \
             first_value(attributes___gen_ai___input___preview ORDER BY timestamp) FILTER (WHERE attributes___gen_ai___input___preview IS NOT NULL), \
             hll_agg(attributes___gen_ai___tool___call___arguments) FILTER (WHERE attributes___gen_ai___operation___name = 'execute_tool') \
             FROM otel_logs_and_spans WHERE project_id = 'p' AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(86400000000) {guard} \
             GROUP BY context___trace_id, attributes___gen_ai___conversation___id"
        );
        let plan = optimized(&state, &sql).await;
        let aggregates = outermost_aggregates(&plan);
        let datafusion::logical_expr::LogicalPlan::Aggregate(original) = aggregates[0] else { panic!("an aggregate") };
        let inlined = inline_common_exprs(original);
        let aggregate = inlined.as_ref().unwrap_or(original);
        let mut predicates = Vec::new();
        let source = source_and_filters(&aggregate.input, &mut predicates).expect("walkable");
        let routed = route_with_spec(&llm_spec(), &source, SOURCE, &predicates, aggregate, None, &state).await?;
        // The raw edges read the tier's population: the guard rides along as a row filter.
        Ok(routed.raw_row_filters.iter().any(|filter| filter.contains("attributes___gen_ai___operation___name") && filter.contains("IS NOT NULL")))
    }

    /// An absent `rows_with` leaves every shipped tier's generation where it was (see the
    /// legacy render test); a present one is a different population, so a different id.
    #[test]
    fn rows_with_changes_the_generation_only_when_present() {
        let without = RollupSpec { rows_with: None, ..llm_spec() };
        assert!(!generation_render(&without).contains("rows_with"));
        assert_ne!(generation_id(&without, SOURCE, "p", "2026-11-22", None), generation_id(&llm_spec(), SOURCE, "p", "2026-11-22", None));
    }

    #[test]
    fn a_rows_with_tier_builds_from_its_rows_only() {
        let base = build_partition_sql(&llm_spec(), SOURCE, "p", "2026-11-22").unwrap();
        assert!(base.contains(r#"AND "attributes___gen_ai___operation___name" IS NOT NULL"#), "{base}");
        let cohort = build_cohort_sql_range_mode(&llm_spec(), SOURCE, &["p".into()], "2026-11-22", (0, 3_600_000_000), false).unwrap();
        assert!(cohort.contains("IS NOT NULL"), "{cohort}");
        // A derived tier reads its base, which already applied it.
        assert!(!build_cohort_sql_range_mode(&llm_spec(), SOURCE, &["p".into()], "2026-11-22", (0, 3_600_000_000), true).unwrap().contains("IS NOT NULL"));
    }

    #[test_case::test_case(MissReason::NotBuilt, true; "a missing build counts against routing")]
    #[test_case::test_case(MissReason::EmptyInterior, true; "so does coverage that leaves no interior")]
    #[test_case::test_case(MissReason::TinyInterior, false; "a window under one grain no build can serve")]
    #[test_case::test_case(MissReason::PartialBucket, false; "nor buckets finer than every grain")]
    fn only_servable_misses_enter_the_hit_rate(reason: MissReason, counted: bool) {
        let total = || crate::observability::maintenance_stats().rollup_misses_total.load(std::sync::atomic::Ordering::Relaxed);
        let before = total();
        crate::observability::record_rollup_miss(reason);
        assert_eq!(total() - before, u64::from(counted));
    }

    /// monoscope's hourly proven-endpoint job unnests `hashes` itself, so it reads one row per
    /// element exactly as `hashes_30m` stores them: it routes there with no membership pin, its
    /// `hashes && L` implied by the element filter, and its raw legs unnest too.
    #[tokio::test]
    async fn an_unnesting_hash_count_routes_to_the_hash_tier() {
        let state = session().await;
        let served = |hashes: &str| {
            format!(
                "WITH served AS (SELECT unnest(hashes) AS hash, floor(extract(epoch from timestamp) / {{N}})::bigint AS hour_bucket FROM otel_logs_and_spans \
                 WHERE project_id = 'p' AND timestamp >= to_timestamp_micros(1800000000) AND timestamp < to_timestamp_micros(1209600000000) \
                 AND attributes___http___request___method IS NOT NULL AND attributes___http___response___status_code < 400 AND hashes && ARRAY[{hashes}]::text[]) \
                 SELECT hash, hour_bucket, count(*)::bigint AS cnt FROM served WHERE hash = ANY(ARRAY['a','b']::text[]) GROUP BY hash, hour_bucket"
            )
        };
        let route = route_for(&state, &served("'a','b'").replace("{N}", "3600")).await.expect("routes").expect("a route");
        assert_eq!(route.target, "otel_logs_and_spans_rollup_hashes_30m");
        assert!(route.raw_from.contains(r#"unnest("hashes") AS "hash""#), "the raw legs read one row per element: {}", route.raw_from);
        // `hashes && ['a']` beside `hash IN ('a','b')` keeps rows the element filter alone would drop.
        assert!(route_for(&state, &served("'a'").replace("{N}", "3600")).await.is_err_and(|miss| miss != MissReason::UnsupportedShape));
        assert_eq!(route_for(&state, &served("'a','b'").replace("{N}", "600")).await.err(), Some(MissReason::PartialBucket), "a bucket finer than the grain");
    }

    #[test_case::test_case(3600, 0 => Some(3600); "integer decimal")]
    #[test_case::test_case(3600000, 3 => Some(3600); "scaled integer decimal")]
    #[test_case::test_case(3600500, 3 => None; "fractional width")]
    #[test_case::test_case(0, 0 => None; "zero width")]
    #[test_case::test_case(-3600, 0 => None; "negative width")]
    #[test_case::test_case(i128::MAX / 100, 0 => None; "out of range")]
    fn decimal_epoch_bucket_width(value: i128, scale: i8) -> Option<i64> {
        use datafusion::{
            prelude::{col, lit},
            scalar::ScalarValue,
        };
        let epoch = datafusion::functions::datetime::date_part().call(vec![lit("EPOCH"), col("timestamp")]);
        let divide = epoch / lit(ScalarValue::Decimal128(Some(value), 38, scale));
        epoch_bucket_seconds(&datafusion::functions::math::floor().call(vec![divide]))
    }

    /// Every declared tier's generation must render exactly as the spec did before fields
    /// were added to it — a changed string orphans all of a tier's history (10-03).
    #[test]
    fn a_field_added_to_rollup_specs_keeps_every_existing_generation() {
        mod legacy {
            /// `RollupSpec` as it was when the deployed tiers were built.
            #[derive(Debug)]
            #[allow(dead_code)]
            pub struct RollupSpec {
                pub grain: String,
                pub name: Option<String>,
                pub dimensions: Vec<String>,
                pub measures: Vec<crate::schema::RollupMeasure>,
                pub derive_from: Option<String>,
                pub backfill_days: Option<u16>,
            }
        }
        for source in crate::schema::registry().list_tables() {
            for spec in crate::schema::get_schema(&source)
                .map(|schema| schema.rollups.clone())
                .unwrap_or_default()
                .into_iter()
                .filter(|spec| spec.unnest.is_none() && spec.rows_with.is_none())
            {
                let legacy = legacy::RollupSpec {
                    grain: spec.grain.clone(),
                    name: spec.name.clone(),
                    dimensions: spec.dimensions.clone(),
                    measures: spec.measures.clone(),
                    derive_from: spec.derive_from.clone(),
                    backfill_days: legacy_backfill_days(spec.backfill_days),
                };
                assert_eq!(generation_render(&spec), format!("{legacy:?}"), "{source}/{:?}", spec.name);
            }
        }
    }

    /// A hybrid rewrite's raw leg reads the SOURCE, which has no element dimension: it must
    /// keep the membership predicate while the tier leg reads `hash = x` (10-03: the raw leg
    /// said `hash = x`, every rewrite failed to plan and the widgets ran raw).
    #[tokio::test]
    async fn an_unnest_hybrid_keeps_the_membership_on_its_raw_leg() {
        let state = session().await;
        let sql = format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, COUNT(*) FROM {SOURCE} WHERE project_id = 'project' \
             AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(10800000000) AND array_has(hashes, 'x') GROUP BY 1"
        );
        let plan = optimized(&state, &sql).await;
        let datafusion::logical_expr::LogicalPlan::Aggregate(aggregate) = outermost_aggregates(&plan)[0] else { panic!("an aggregate") };
        let mut predicates = Vec::new();
        let source = source_and_filters(&aggregate.input, &mut predicates).expect("walkable");
        let route = route_with_spec(&hashes_spec(), &source, SOURCE, &predicates, aggregate, None, &state).await.expect("routes");
        let interior = (0, 3_600_000_000);
        let rewrite = route.sql(&[generation_range("project", "generation", interior)], &[interior], &ProjectSplit::default());
        let (tier, raw): (Vec<&str>, Vec<&str>) = rewrite.split("UNION ALL").partition(|leg| leg.contains(&route.target));
        assert!(!tier.is_empty() && !raw.is_empty(), "a hybrid with both legs: {rewrite}");
        assert!(tier.iter().all(|leg| leg.contains("hash = 'x'")), "{rewrite}");
        assert!(raw.iter().all(|leg| leg.contains("array_has(\"hashes\", 'x')") && !leg.contains("hash = ")), "{rewrite}");
    }

    /// Only monoscope's exact apdex numerator decomposes into the two cumulative counts:
    /// any other weights, an inverted band order or a second column would answer wrong.
    #[test_case::test_case("CASE WHEN duration <= 500000000 THEN 1.0 WHEN duration <= 2000000000 THEN 0.5 ELSE 0 END" => true ; "the apdex numerator")]
    #[test_case::test_case("CASE WHEN duration <= 2000000000 THEN 1.0 WHEN duration <= 500000000 THEN 0.5 ELSE 0 END" => false ; "bands out of order")]
    #[test_case::test_case("CASE WHEN duration <= 500000000 THEN 1.0 WHEN duration <= 2000000000 THEN 0.25 ELSE 0 END" => false ; "other weights")]
    #[test_case::test_case("CASE WHEN duration <= 500000000 THEN 1.0 WHEN severity___severity_number <= 2000000000 THEN 0.5 ELSE 0 END" => false ; "two columns")]
    #[test_case::test_case("CASE WHEN duration <= 500000000 THEN 1.0 WHEN duration <= 2000000000 THEN 0.5 ELSE 1 END" => false ; "a nonzero else")]
    #[tokio::test]
    async fn only_the_apdex_numerator_decomposes(case: &str) -> bool {
        let state = session().await;
        let plan = optimized(&state, &format!("SELECT SUM({case}) FROM {SOURCE} WHERE project_id = 'p'")).await;
        let datafusion::logical_expr::LogicalPlan::Aggregate(aggregate) = outermost_aggregates(&plan)[0] else { panic!("an aggregate") };
        let datafusion::logical_expr::Expr::AggregateFunction(sum) = unaliased(&aggregate.aggr_expr[0]) else { panic!("sum") };
        apdex_case(&sum.params.args[0]).is_some()
    }

    /// The overview's apdex stat (HTTP spans, `duration IS NOT NULL`) routes to the dashboard
    /// tier through its two cumulative bands; it ran raw at 7-9 s over 24 h (10-04).
    #[tokio::test]
    async fn the_overview_apdex_routes_to_the_dashboard_tier() {
        let sql = format!(
            "select round((sum(case when duration <= 500000000 then 1.0 when duration <= 2000000000 then 0.5 else 0 end)) / greatest(1, count(*))::numeric, 2)::float \
             from {SOURCE} where project_id = 'project' and (kind = 'server' or name = 'apitoolkit-http-span' or name = 'monoscope.http') \
             and duration is not null and {WINDOW}"
        );
        let route = route_alone(&sql).await.expect("matches").expect("routes");
        assert!(route.target.contains("dashboard"), "{}", route.target);
    }

    /// The overview's top-endpoints table and HTTP-status chart group by endpoint name and
    /// status, which no dashboard dimension holds; they ran raw at 5-23 s over 24 h (10-04).
    #[test_case::test_case("select name from otel_logs_and_spans where project_id = 'project' and name is not null and kind = 'server' and {W} group by name order by count(*) desc limit 20" ; "top endpoints")]
    #[test_case::test_case("select extract(epoch from time_bucket('1 minutes', timestamp))::integer, coalesce(cast(attributes___http___response___status_code as text), 'unknown'), count(*)::float as count_ from otel_logs_and_spans where project_id = 'project' and {W} and (((kind = 'server' or name = 'apitoolkit-http-span' or name = 'monoscope.http') and attributes___http___response___status_code is not null)) group by time_bucket('1 minutes', timestamp), coalesce(cast(attributes___http___response___status_code as text), 'unknown') order by time_bucket('1 minutes', timestamp) desc limit 10000" ; "requests by status")]
    #[tokio::test]
    async fn the_overview_endpoint_widgets_route_to_the_endpoints_tier(sql: &str) {
        let route = route_alone(&sql.replace("{W}", WINDOW)).await.expect("matches").expect("routes");
        assert!(route.target.contains("endpoints"), "{}", route.target);
    }

    /// For tests whose only interest is HOW a shape declines.
    async fn route_alone(sql: &str) -> Result<Option<RoutedRollup>, MissReason> {
        route_for(&session().await, sql).await
    }

    /// Route `sql`, then reassemble with `dml.rs`'s own two functions and assert
    /// the result still describes the query's own schema.
    ///
    /// `horizon` selects the rewrite shape: `None` for the single-leg rollup,
    /// `Some(_)` for the raw-fringe union.
    async fn assert_substitutes(
        state: &datafusion::execution::context::SessionState, sql: &str, horizon: Option<i64>,
    ) -> (datafusion::logical_expr::LogicalPlan, String) {
        let original = optimized(state, sql).await;
        let route = match_aggregates(&original, state).await.expect("match").into_iter().next().expect("route");
        let generated = horizon.map_or_else(|| generated_sql(&route), |horizon| hybrid_sql(&route, horizon));
        let rewrite = state.create_logical_plan(&generated).await.expect("parse rewrite");
        let rewrite = crate::dml::requalified(rewrite, route.matched.schema()).expect("requalify the rewrite to the aggregate's fields");
        let rebuilt = crate::dml::substitute(&original, &route.matched, rewrite).expect("substitute the rewrite for the aggregate");
        rebuilt.schema().has_equivalent_names_and_types(original.schema()).expect("names and types must match");
        (rebuilt, generated)
    }

    /// The rewrite when the rollup owns the whole window — the single-leg shape.
    fn generated_sql(route: &RoutedRollup) -> String {
        route.sql(&[generation_range("project", "generation", (route.lo, route.hi))], &[(route.lo, route.hi)], &ProjectSplit::default())
    }

    fn generation_range(project: &str, generation: &str, range: (i64, i64)) -> GenerationRange {
        GenerationRange { project: project.into(), date: "1970-01-01".into(), generation: generation.into(), range }
    }

    #[test]
    fn generation_ranges_merge_adjacency_but_preserve_holes_and_identities() {
        let ranges = [
            ("p", "g", (2, 3)),
            ("p", "g", (0, 1)),
            ("p", "g", (1, 2)),
            ("p", "g", (0, 3)),
            ("p", "g", (0, 3)),
            ("p", "g", (4, 5)),
            ("q", "g", (0, 5)),
            ("p", "h", (0, 5)),
        ];
        let mut input: Vec<_> = ranges.into_iter().map(|(project, generation, range)| generation_range(project, generation, range)).collect();
        let mut other_date = generation_range("p", "g", (0, 5));
        other_date.date = "1970-01-02".into();
        input.push(other_date);
        let allocation = (input.as_ptr(), input.capacity());
        let merged = merge_generation_ranges(input);
        assert_eq!((merged.as_ptr(), merged.capacity()), allocation, "reuse the input allocation");
        assert_eq!(
            merged.iter().map(|scope| (scope.project.as_str(), scope.date.as_str(), scope.generation.as_str(), scope.range)).collect::<Vec<_>>(),
            vec![
                ("p", "1970-01-01", "g", (0, 3)),
                ("p", "1970-01-01", "g", (4, 5)),
                ("p", "1970-01-01", "h", (0, 5)),
                ("p", "1970-01-02", "g", (0, 5)),
                ("q", "1970-01-01", "g", (0, 5)),
            ]
        );
    }

    /// Route `sql` — which must route — and return that single-leg rewrite.
    async fn routed_sql(state: &datafusion::execution::context::SessionState, sql: &str) -> String {
        generated_sql(&route_for(state, sql).await.expect("match").expect("declared rollup route"))
    }

    /// `sql` must route, every `want` must reach the single-leg rewrite verbatim,
    /// and the rewrite must reassemble into the query's own schema.
    async fn assert_rewrite_contains(sql: &str, wants: &[&str]) {
        let state = session().await;
        let (_, generated) = assert_substitutes(&state, sql, None).await;
        for want in wants {
            assert!(generated.contains(want), "`{want}` must reach the rewrite: {generated}");
        }
    }

    /// The rewrite when only part of the window is certified, so raw fringes and
    /// a live tail are unioned in.
    fn hybrid_sql(route: &RoutedRollup, horizon: i64) -> String {
        let interior = interior(route.lo, route.hi, route.grain, horizon).expect("a routable interior");
        route.sql(&[generation_range("project", "generation", interior)], &[interior], &ProjectSplit::default())
    }

    /// An unfiltered percentile must read the unfiltered digest, never the
    /// `server`-filtered one. Cells predating a measure stay readable and are
    /// refused per query by `measures_available`.
    #[tokio::test]
    async fn an_unfiltered_percentile_routes_to_the_unfiltered_digest() {
        let state = session().await;
        let sql = format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, percentile_agg(CAST(duration AS DOUBLE PRECISION)) \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1"
        );
        let route = route_for(&state, &sql).await.expect("match percentile").expect("declared rollup route");
        let generated = generated_sql(&route);
        assert!(generated.contains("duration_digest"), "the unfiltered digest must answer it: {generated}");
        assert!(!generated.contains("server_duration_digest"), "the server-filtered digest must NOT answer an unfiltered percentile: {generated}");
        assert_substitutes(&state, &sql, None).await;

        // A cell may hold the current generation and still not hold this column,
        // so the tag is the only proof; a cell that cannot show it is refused.
        assert!(!route.measures_available(None), "a legacy cell proves no digest and must not serve a percentile");
        assert!(
            !route.measures_available(Some(&["request_count".to_owned()].into_iter().collect())),
            "a cell that materialized other measures still cannot serve the digest"
        );
        assert!(
            route.measures_available(Some(&route.needed_measure_columns().map(str::to_owned).collect())),
            "a cell that materialized every needed column must serve it"
        );
    }

    /// What a derived build TAGS, joined to what the read gate then DOES with
    /// it: a base tier that cannot prove the digest must produce a derived cell
    /// the percentile is refused for, while the count chart keeps routing.
    #[tokio::test]
    async fn a_derived_tag_over_a_digestless_base_is_refused_for_the_percentile() {
        let source = crate::schema::get_schema(SOURCE).expect("source schema");
        let spec = source.rollups.iter().find(|spec| spec.derive_from.is_some()).expect("a derived tier");
        let declared = crate::schema::get_schema(&spec.table_name(SOURCE)).expect("tier schema");
        // Every column exists on both sides — only the base cells' own evidence
        // can refuse anything, which is the whole point.
        let present: std::collections::HashSet<String> = declared.fields.iter().map(|field| field.name.clone()).collect();
        let digestless: std::collections::HashSet<String> =
            spec.measures.iter().map(|measure| measure.name.clone()).filter(|name| name != "duration_digest").collect();
        let evidence = base_measure_evidence(spec, [Some(&present), Some(&digestless), None].into_iter());
        let tagged: std::collections::HashSet<String> =
            materialized_measures(spec, true, &present, declared.schema_ref().as_ref(), evidence.as_ref()).into_iter().collect();
        assert!(!tagged.contains("duration_digest"), "one base cell without the digest is enough to refuse it: {tagged:?}");
        assert!(tagged.contains("request_count"), "a measure every base cell proved must survive: {tagged:?}");

        let state = session().await;
        let percentile = format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, percentile_agg(CAST(duration AS DOUBLE PRECISION)) \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1"
        );
        let count = format!("SELECT time_bucket('1 hours', timestamp) AS tb, COUNT(*) AS c FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1");
        let route = async |sql: &str| route_for(&state, sql).await.expect("match").expect("declared rollup route");
        assert!(!route(&percentile).await.measures_available(Some(&tagged)), "the gate must refuse the percentile rather than answer it from an empty state");
        assert!(route(&count).await.measures_available(Some(&tagged)), "the same cell must keep serving the measures it did materialize");
    }

    /// The other half of the same rule: a legacy cell is not refused wholesale,
    /// or every count chart goes back to a raw scan.
    #[tokio::test]
    async fn a_legacy_cell_still_serves_a_count_chart() {
        let state = session().await;
        let sql = format!("SELECT time_bucket('1 hours', timestamp) AS tb, COUNT(*) AS c FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1");
        let route = route_for(&state, &sql).await.expect("match count").expect("declared rollup route");
        assert!(route.measures_available(None), "a count chart must keep routing off a cell written before TAG_MEASURES");
    }

    /// Shapes that must route, whose every `want` must reach the single-leg
    /// rewrite verbatim and whose rewrite must reassemble into the query's own
    /// schema.
    // Grouped charts emit `COALESCE(<dimension>, 'null')`, never the bare column, and group by bucket AND dimension together.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, COALESCE(resource___service___name, 'null') AS svc, COUNT(*) \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1, 2"
        ),
        &["CASE WHEN resource___service___name IS NOT NULL THEN resource___service___name ELSE 'null' END"] ; "a grouped chart coalescing its dimension routes")]
    // A bare-column coalesce is left alone by CSE; the `::text` cast repeats a COMPUTATION and gets lifted into `__common_expr_1`.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, COALESCE(status_code::text, 'null') AS sc, COUNT(*) \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1, 2"
        ),
        &["CASE WHEN CAST(status_code AS VARCHAR) IS NOT NULL THEN CAST(status_code AS VARCHAR) ELSE 'null' END"] ; "a grouped chart casting its dimension routes despite cse")]
    // A real log-explorer count chart verbatim: `extract(epoch …)` over the bucket, the `::text` coalesce, `count(*)::float`.
    #[test_case::test_case(
        &format!(
            "SELECT extract(epoch from time_bucket('1 hours', timestamp))::integer, COALESCE(status_code::text, 'null'), count(*)::float AS count_ \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY time_bucket('1 hours', timestamp), COALESCE(status_code::text, 'null')"
        ),
        &["CASE WHEN CAST(status_code AS VARCHAR) IS NOT NULL THEN CAST(status_code AS VARCHAR) ELSE 'null' END"] ; "the log explorer count chart routes verbatim")]
    // A bare `count(*)` reads Delta statistics, so the benchmark spells it `count(1) FROM (SELECT id …) t`; the walker must descend that `SubqueryAlias`.
    #[test_case::test_case(
        &format!("SELECT count(1) FROM (SELECT id FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) t"),
        &["request_count"] ; "the benchmark count shape routes through its derived table")]
    // The qualifier proof: the aggregate groups by `t.status_code` while the rewrite can only produce an unqualified one, so a rewrite that did not
    // carry the `t` qualifier back fails to resolve rather than answering — the reassembly IS the assertion.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('1 hours', t.timestamp) AS tb, t.status_code, count(*)::float AS count_ \
             FROM (SELECT timestamp, status_code, project_id FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) t \
             GROUP BY 1, 2"
        ),
        &["status_code"] ; "a grouped derived table keeps its alias qualifier through the rewrite")]
    // The epoch wrapper AND its integer cast must survive, or the substituted rewrite will not match the aggregate's schema types.
    #[test_case::test_case(
        &format!(
            "SELECT extract(epoch from time_bucket('1 hours', timestamp))::integer AS tb, COUNT(*) \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1"
        ),
        &["date_part('EPOCH', time_bucket('1 hours', timestamp))", "CAST(date_part('EPOCH'"] ; "a chart grouping by extract epoch of a bucket routes")]
    #[test_case::test_case(
        &format!("SELECT COUNT(*) + 1 AS total FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}"),
        &[] ; "a scalar projection above the aggregate survives untouched")]
    // The promotion to a pre-filtered measure must carry a HAVING, or a bucket where nothing matched comes back as a 0 row instead of being absent.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('1 hours', timestamp) AS bucket, COUNT(*) AS c \
             FROM {SOURCE} WHERE project_id = 'project' AND {SERVER} AND {WINDOW} GROUP BY 1 ORDER BY 1 DESC"
        ),
        &["server_request_count", "HAVING"] ; "a row filter that matches a declared measure filter routes with a having")]
    // The aggregate's own FILTER and the promoted row filter combine into exactly what `server_error_count` declares.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('1 hours', timestamp) AS bucket, \
                    COUNT(*) FILTER (WHERE status_code = 'ERROR' OR COALESCE(attributes___http___response___status_code, 0) >= 500) AS errors \
             FROM {SOURCE} WHERE project_id = 'project' AND {SERVER} AND {WINDOW} GROUP BY 1"
        ),
        &["server_error_count"] ; "an aggregate filter combines with the promoted row filter")]
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('1 hours', timestamp) AS bucket, \
                    ROUND((COALESCE(COUNT(*) FILTER (WHERE status_code = 'ERROR' OR COALESCE(attributes___http___response___status_code, 0) >= 500)::float * 100 \
                    / NULLIF(COUNT(*)::float, 0), 0))::numeric, 2)::float AS error_pct \
             FROM {SOURCE} WHERE project_id = 'project' AND {SERVER} AND {WINDOW} GROUP BY 1"
        ),
        &["server_error_count", "server_request_count"] ; "the status percentage uses both declared server measures")]
    // An aggregate inside a CTE is reachable because the matcher searches the tree instead of peeling the root.
    #[test_case::test_case(
        &format!(
            "WITH bucketed AS (SELECT time_bucket('1 hours', timestamp) AS t, avg(duration) AS mean \
                               FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1) \
             SELECT t, mean FROM bucketed ORDER BY 1 DESC"
        ),
        &[] ; "an aggregate inside a cte is reachable")]
    #[tokio::test]
    async fn a_dashboard_shape_routes_and_its_rewrite_reassembles(sql: &str, wants: &[&str]) {
        assert_rewrite_contains(sql, wants).await;
    }

    /// An Active Services chart routes to `service_name_hll` only on a cell whose
    /// tag proves the sketch. Cells written before the measure was declared hold
    /// NULL for it — `distinct_count` over those would answer 0 — and must decline.
    #[test_case::test_case(Some(&["service_name_hll"]), true ; "a cell that tags the sketch serves it")]
    #[test_case::test_case(Some(&["request_count"]), false ; "a cell built before the measure was declared declines")]
    #[test_case::test_case(None, false ; "a legacy untagged cell declines")]
    #[tokio::test]
    async fn an_active_services_chart_routes_only_to_cells_that_prove_the_sketch(tag: Option<&[&str]>, serves: bool) {
        let state = session().await;
        let sql = format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, distinct_count(approx_count_distinct(resource___service___name)) \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1"
        );
        let route = route_for(&state, &sql).await.expect("match dcount").expect("the hll measure is declared, so it must route");
        let tag = tag.map(|names| names.iter().map(|name| (*name).to_owned()).collect::<HashSet<_>>());
        assert_eq!(route.measures_available(tag.as_ref()), serves);
    }

    /// The tiers `sql` routes to, best first, without the table prefix.
    async fn targets(state: &datafusion::execution::context::SessionState, sql: &str) -> Result<Vec<String>, MissReason> {
        let routes = match_aggregates(&optimized(state, sql).await, state).await?;
        Ok(routes.iter().map(|route| route.target.trim_start_matches("otel_logs_and_spans_rollup_").to_owned()).collect())
    }

    /// A group expression routes only to the tiers declaring every column it reads,
    /// best first. One reading an undeclared column must DECLINE, not vanish as a
    /// silent `Ok(empty)`.
    #[test_case::test_case("coalesce(status_code, level)", Ok(&["dashboard_1h_v3", "dashboard_1m_v4"]) ; "monoscope's status chart reads level")]
    #[test_case::test_case("status_code", Ok(&["dashboard_1h_v3", "routes_30m", "dashboard_1m_v4", "gen_ai_1m"]) ; "a plain status group")]
    #[test_case::test_case("coalesce(status_code, name)", Err(MissReason::UnsupportedShape) ; "an unservable group expression is counted rather than silent")]
    #[tokio::test]
    async fn a_group_expression_routes_to_the_tiers_declaring_its_columns(key: &str, expected: Result<&[&str], MissReason>) {
        let sql = format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, COALESCE({key}::text, 'null') AS sc, COUNT(*) FROM {SOURCE} \
             WHERE project_id = 'project' AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(7200000000) GROUP BY 1, 2"
        );
        let state = session().await;
        let targets = targets(&state, &sql).await;
        assert_eq!(targets, expected.map(|names| names.iter().map(|name| (*name).to_owned()).collect()));
        if targets.is_ok() {
            assert_substitutes(&state, &sql, None).await;
        }
    }

    /// monoscope's LLM dashboard widgets, with their `'all'` variables bound as prod sends them.
    #[test_case::test_case("(((count(*) FILTER (WHERE status_code = 'ERROR')::float * 100) / NULLIF(count(*)::float, 0)))::float", "", "" ; "error rate stat")]
    #[test_case::test_case("time_bucket('5 minutes', timestamp) AS tb, ((sum((attributes___gen_ai___usage___input_tokens)::float) + sum((attributes___gen_ai___usage___output_tokens)::float)))::float", "", "GROUP BY 1" ; "tokens chart")]
    #[test_case::test_case("time_bucket('5 minutes', timestamp) AS tb, sum((attributes___gen_ai___usage___cost)::float)", " AND attributes___gen_ai___usage___cost IS NOT NULL", "GROUP BY 1" ; "cost chart")]
    #[test_case::test_case("time_bucket('5 minutes', timestamp) AS tb, COALESCE((attributes___gen_ai___request___model)::text, 'null') AS m, count(*)::float", "", "GROUP BY 1, 2" ; "requests by model")]
    #[tokio::test]
    async fn the_gen_ai_dashboard_routes_to_its_tier(select: &str, extra: &str, group: &str) {
        for service in ["'all' = 'all' OR resource___service___name = 'all'", "'chat-api' = 'all' OR resource___service___name = 'chat-api'"] {
            let sql = format!(
                "SELECT {select} FROM {SOURCE} WHERE project_id = 'project' AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(7200000000) \
                 AND ((attributes___gen_ai___operation___name IN ('chat', 'text_completion', 'embeddings', 'execute_tool') AND ({service}) \
                 AND ('all' = 'all' OR attributes___gen_ai___request___model = 'all'){extra})) {group}"
            );
            let state = session().await;
            assert_eq!(targets(&state, &sql).await.map(|t| t.first().cloned()), Ok(Some("gen_ai_1m".to_owned())), "{sql}");
            assert_substitutes(&state, &sql, None).await;
        }
    }

    /// monoscope's LLM list (Pages.LLM.selectUnits) verbatim: GenAI spans per trace and
    /// conversation over a week, served by `llm_1h` with the edges read raw.
    #[tokio::test]
    async fn the_llm_list_routes_to_its_tier() {
        let sql = format!(
            "SELECT context___trace_id, attributes___gen_ai___conversation___id, attributes___gen_ai___agent___name, attributes___gen_ai___request___model, attributes___user___id, resource___service___name, count(*) FILTER (WHERE attributes___gen_ai___operation___name IN ('chat', 'text_completion', 'generate_content', 'embeddings')), count(*) FILTER (WHERE attributes___gen_ai___operation___name = 'execute_tool'), count(*) FILTER (WHERE attributes___gen_ai___operation___name IN ('invoke_agent', 'invoke_workflow')), sum(attributes___gen_ai___usage___input_tokens) FILTER (WHERE attributes___gen_ai___operation___name IN ('chat', 'text_completion', 'generate_content', 'embeddings')), sum(attributes___gen_ai___usage___output_tokens) FILTER (WHERE attributes___gen_ai___operation___name IN ('chat', 'text_completion', 'generate_content', 'embeddings')), sum(attributes___gen_ai___usage___cost) FILTER (WHERE attributes___gen_ai___operation___name IN ('chat', 'text_completion', 'generate_content', 'embeddings')), count(attributes___gen_ai___usage___cost) FILTER (WHERE attributes___gen_ai___operation___name IN ('chat', 'text_completion', 'generate_content', 'embeddings')), count(*) FILTER (WHERE status_code = 'ERROR'), count(*) FILTER (WHERE status_code = 'ERROR' AND attributes___gen_ai___operation___name = 'execute_tool'), count(*) FILTER (WHERE status_code = 'ERROR' AND attributes___gen_ai___operation___name IN ('chat', 'text_completion', 'generate_content', 'embeddings')), count(*) FILTER (WHERE (attributes___gen_ai___response___finish_reasons LIKE '%\"length\"%' OR attributes___gen_ai___response___finish_reasons LIKE '%\"max_tokens\"%' OR attributes___gen_ai___response___finish_reasons LIKE '%\"MAX_TOKENS\"%')), count(*) FILTER (WHERE (attributes___gen_ai___response___finish_reasons LIKE '%\"content_filter\"%' OR attributes___gen_ai___response___finish_reasons LIKE '%\"refusal\"%' OR attributes___gen_ai___response___finish_reasons LIKE '%\"SAFETY\"%')), min(timestamp), max(end_time), max(attributes___gen_ai___usage___input_tokens), first_value(attributes___gen_ai___input___preview ORDER BY timestamp) FILTER (WHERE attributes___gen_ai___input___preview IS NOT NULL), first_value(attributes___gen_ai___tool___name ORDER BY timestamp) FILTER (WHERE attributes___gen_ai___operation___name = 'execute_tool'), first_value(attributes___gen_ai___tool___call___arguments ORDER BY timestamp) FILTER (WHERE attributes___gen_ai___operation___name = 'execute_tool'), hll_agg(attributes___gen_ai___tool___call___arguments) FILTER (WHERE attributes___gen_ai___operation___name = 'execute_tool') FROM {SOURCE} WHERE project_id = 'project' AND timestamp >= to_timestamp_micros(1800000000) AND timestamp < to_timestamp_micros(604800000000) \
             AND attributes___gen_ai___operation___name IS NOT NULL GROUP BY context___trace_id, attributes___gen_ai___conversation___id, attributes___gen_ai___agent___name, attributes___gen_ai___request___model, attributes___user___id, resource___service___name"
        );
        let state = session().await;
        assert_eq!(targets(&state, &sql).await.map(|t| t.first().cloned()), Ok(Some("llm_1h".to_owned())), "{sql}");
        assert_substitutes(&state, &sql, None).await;
    }

    #[test_case::test_case("count(*)", "level = 'ERROR'" ; "error counts")]
    #[test_case::test_case("coalesce(approx_percentile(0.95, percentile_agg(cast(duration as double precision))), 0)", "kind = 'server'" ; "service latency")]
    #[tokio::test]
    async fn comparing_periods_routes_at_both_dashboard_grains(measure: &str, predicate: &str) {
        let state = session().await;
        let period = "CASE WHEN timestamp > now() - interval '7 days' THEN 'current' ELSE 'previous' END";
        let sql = format!(
            "SELECT jsonb_build_array({period}, resource___service___name, {measure}::float, count(*) OVER ()) \
             FROM {SOURCE} WHERE project_id = 'project' AND timestamp BETWEEN now() - interval '14 days' AND now() AND {predicate} \
             GROUP BY {period}, resource___service___name ORDER BY {period} DESC LIMIT 100"
        );
        assert_eq!(targets(&state, &sql).await, Ok(vec!["dashboard_1h_v3".to_owned(), "dashboard_1m_v4".to_owned()]));
    }

    /// Prod's `1h_by_1m` probe verbatim.
    #[tokio::test]
    async fn the_last_hour_probe_routes_to_v4() {
        let sql = format!(
            "SELECT time_bucket('1 minute', timestamp), COUNT(*) FROM {SOURCE} \
             WHERE project_id = 'project' AND timestamp >= now() - interval '1 hour' GROUP BY 1"
        );
        // Both minute tiers can serve a bare count; the dashboard tier, declared first, leads.
        assert_eq!(targets(&session().await, &sql).await, Ok(vec!["dashboard_1m_v4".to_owned(), "endpoints_1m".to_owned(), "gen_ai_1m".to_owned()]));
    }

    /// The status chart routes under any status filter, whether or not it leaves the `level` fallback reachable.
    /// A predicate proving `status_code` non-null folds the `level` fallback away, so the
    /// gen-ai tier (no `level`) serves it too.
    #[test_case::test_case("status_code = 'pickup_accepted'", &["dashboard_1m_v4", "gen_ai_1m"])]
    #[test_case::test_case("status_code IS NOT NULL", &["dashboard_1m_v4", "gen_ai_1m"])]
    #[test_case::test_case("status_code IS NULL", &["dashboard_1m_v4"])]
    #[test_case::test_case("status_code = 'pickup_accepted' OR status_code IS NULL", &["dashboard_1m_v4"])]
    #[tokio::test]
    async fn a_status_filtered_status_chart_routes(predicate: &str, expected: &[&str]) {
        let state = session().await;
        let sql = format!(
            "SELECT extract(epoch from time_bucket('2 hours', timestamp))::integer, \
            COALESCE(coalesce(status_code, level)::text, 'null'), count(*)::float AS count_ \
            FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} AND ({predicate}) \
            GROUP BY time_bucket('2 hours', timestamp), COALESCE(coalesce(status_code, level)::text, 'null')"
        );
        assert_eq!(targets(&state, &sql).await, Ok(expected.iter().map(|name| (*name).to_owned()).collect()));
        assert_substitutes(&state, &sql, None).await;
    }

    /// The shapes that make `source_and_filters` refuse. Each case asserts both
    /// that the miss is counted (it leaves through `Ok(Vec::new())`, so a counter
    /// is the only evidence) and that the refusal NAMES the node that stopped the
    /// walk.
    ///
    /// Deliberately absent: the `SELECT *` variant-wrap projection, which needs
    /// the Variant analyzer rule a bare `MemTable` session does not register.
    #[test_case::test_case(
        &format!("SELECT count(*) FROM (SELECT 1 FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} LIMIT 5000) s"),
        "Limit", MissReason::UnwalkableSource; "a bounded existence probe over a derived table — monoscope safetyNetReprocess, BackgroundJobs.hs:2127")]
    #[test_case::test_case(
        &format!("WITH f AS (SELECT status_code AS sc, timestamp FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) SELECT sc, count(*) FROM f GROUP BY sc"),
        "Projection", MissReason::UnwalkableSource; "a CTE that RENAMES the dimension the outer aggregate groups by")]
    #[test_case::test_case(
        &format!(
            "WITH f AS (SELECT floor(extract(epoch from timestamp) / 60)::bigint AS bucket_idx FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) \
             SELECT bucket_idx, count(*) FROM f GROUP BY bucket_idx"
        ),
        "Projection: CAST(floor", MissReason::UnwalkableSource; "a CTE computing the bucket — monoscope endpointRequestStatsByProject and rollupServiceEdges")]
    #[test_case::test_case(
        &format!(
            "SELECT count(*) FROM (SELECT timestamp FROM {SOURCE} WHERE project_id = 'a' AND {WINDOW} \
             UNION ALL SELECT timestamp FROM {SOURCE} WHERE project_id = 'b' AND {WINDOW}) u"
        ),
        "Union", MissReason::MultiScanSource; "a UNION ALL of two scans — monoscope rollupServiceEdges hops")]
    #[test_case::test_case(
        &format!(
            "SELECT b.status_code, count(*) FROM \
             (SELECT status_code, context___trace_id FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) b \
             JOIN (SELECT context___trace_id FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) t \
               ON b.context___trace_id = t.context___trace_id \
             GROUP BY b.status_code"
        ),
        "Join", MissReason::MultiScanSource; "a SELF-JOIN — monoscope rollUpServiceMap edges, every prod multi-scan decline")]
    #[tokio::test]
    async fn an_unwalkable_shape_is_counted_and_names_the_node_that_refused(sql: &str, expected_node: &str, expected_reason: MissReason) {
        let state = session().await;
        let stats = crate::observability::maintenance_stats();
        // A multi-scan plan is refused by the same walk but can never be served
        // by a definition, so it must land in its own counter.
        let counter = match expected_reason {
            MissReason::MultiScanSource => &stats.rollup_miss_multi_scan_source,
            _ => &stats.rollup_miss_unwalkable_source,
        };
        let before = counter.load(std::sync::atomic::Ordering::Relaxed);
        let misses_before = stats.rollup_misses_total.load(std::sync::atomic::Ordering::Relaxed);
        let plan = optimized(&state, sql).await;

        assert_eq!(
            match_aggregates(&plan, &state).await.expect("an unwalkable plan declines, it does not error").len(),
            0,
            "an unwalkable plan must not route"
        );
        assert_eq!(
            counter.load(std::sync::atomic::Ordering::Relaxed) - before,
            1,
            "the miss must be counted exactly once — it leaves through Ok(Vec::new()), so nothing else records it: {}",
            plan.display_indent()
        );
        assert_eq!(
            stats.rollup_misses_total.load(std::sync::atomic::Ordering::Relaxed) - misses_before,
            u64::from(expected_reason.servable()),
            "a multi-scan plan no rollup can serve must stay out of the hit-rate denominator"
        );

        // Read off the same walk the matcher runs, so a test-only re-derivation
        // cannot drift from the log line.
        let [datafusion::logical_expr::LogicalPlan::Aggregate(aggregate)] = outermost_aggregates(&plan)[..] else { panic!("an aggregate") };
        let refused = source_and_filters(aggregate.input.as_ref(), &mut Vec::new()).expect_err("the walk must refuse");
        assert!(refused.contains(expected_node), "the refusal must name the node that stopped the walk, got {refused:?} for {}", plan.display_indent());
    }

    /// Single-leg rewrites, checked for the states they must read and the ones
    /// they must not.
    // Under `col IS NOT NULL` — consumed above rather than pushed, so neither leg
    // re-applies it — `count(*)` is exactly `count(col)`, which `duration_count`
    // declares; `request_count` counts null-duration rows the guard excluded.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, COUNT(*) AS c \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} AND duration IS NOT NULL GROUP BY 1"
        ),
        &["duration_count"], &["request_count"] ; "a guarded count resolves to the guard column")]
    #[test_case::test_case(
        &format!("SELECT COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND kind = 'server' AND {WINDOW}"),
        &["AND (kind = 'server')"], &[] ; "matcher applies dimension predicates to the rollup scan")]
    // An `avg` over two Int64 measures divides as integers unless it casts first, and the CASE's DOUBLE only widens an already-truncated value.
    #[test_case::test_case(
        &format!("SELECT avg(duration) FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}"),
        &["CAST(SUM(duration_sum) AS DOUBLE) / CAST(SUM(duration_count) AS DOUBLE)"], &[] ; "avg casts before dividing so it does not truncate")]
    #[tokio::test]
    async fn the_single_leg_rewrite_reads_the_states_the_shape_requires(sql: &str, wants: &[&str], absent: &[&str]) {
        let generated = routed_sql(&session().await, sql).await;
        for want in wants {
            assert!(generated.contains(want), "`{want}` must reach the rewrite: {generated}");
        }
        for unwanted in absent {
            assert!(!generated.contains(unwanted), "`{unwanted}` must not reach the rewrite: {generated}");
        }
    }

    /// A distinct count over a dimension reads the tier's dimension values and no
    /// stored measure, in both rewrite shapes: `count(DISTINCT)` through the inner
    /// group-by DataFusion plans it as, the sketch rebuilt with `hll_agg`.
    #[test_case::test_case("status_code, count(DISTINCT kind)", "SELECT status_code AS \"status_code\", kind AS \"alias1\" FROM" ; "count distinct")]
    #[test_case::test_case("status_code, distinct_count(approx_count_distinct(level))", "hll_agg(level) AS" ; "dimension sketch")]
    #[tokio::test]
    async fn a_distinct_count_over_a_dimension_reads_the_tier_without_a_measure(select: &str, want: &str) {
        let state = session().await;
        let sql = format!("SELECT {select} FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1");
        let route = route_for(&state, &sql).await.expect("match").expect("a dimension's distinct count must route");
        assert!(route.measures_available(Some(&HashSet::new())), "no stored measure may be required: {:?}", route.measures);
        let (_, single) = assert_substitutes(&state, &sql, None).await;
        assert!(single.contains(want) && single.contains("_rollup_dashboard_1m_v4"), "`{want}` must read the tier: {single}");
        let (_, hybrid) = assert_substitutes(&state, &sql, Some(WIDE_HORIZON)).await;
        assert!(hybrid.contains("UNION ALL"), "the hybrid shape must union a raw leg: {hybrid}");
    }

    /// A guarded count beside a percentile: the match level resolves both states
    /// and the per-slice measure gate decides where they may be read from.
    #[tokio::test]
    async fn a_guarded_count_beside_a_percentile_resolves_both_states() {
        let state = session().await;
        let sql = format!(
            "SELECT time_bucket('1 hours', timestamp) AS tb, percentile_agg(CAST(duration AS DOUBLE PRECISION)) AS digest \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} AND duration IS NOT NULL GROUP BY 1 HAVING COUNT(*) > 0"
        );
        let (_, generated) = assert_substitutes(&state, &sql, None).await;
        assert!(generated.contains("duration_digest"), "the percentile must read the digest state: {generated}");
        assert!(generated.contains("duration_count"), "the guarded count(*) must resolve to count(duration): {generated}");
        assert!(!generated.contains("request_count"), "request_count counts null-duration rows the guard excluded: {generated}");
    }

    /// Every raw scan must be bounded by ITS OWN fringe. The tantivy prefilter, bloom
    /// and certification pruners take the hull of a scan's time filters, so one leg
    /// ORing the head and tail fringes opens every index of the interior between them
    /// (prod 6297304f: a fully covered 5-day hybrid searched 2,532 indexes in 4 s, one
    /// fringe 16 in 0.7 s).
    #[tokio::test]
    async fn every_raw_leg_is_bounded_by_its_own_fringe() {
        use datafusion::logical_expr::{LogicalPlan, utils::split_conjunction};
        let state = session().await;
        let route =
            route_for(&state, &format!("SELECT COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}")).await.expect("match").expect("route");
        let interiors = [(120_000_000, 300_000_000), (360_000_000, 600_000_000)];
        let generations = interiors.map(|range| generation_range("project", "generation", range));
        let plan = optimized(&state, &route.sql(&generations, &interiors, &ProjectSplit::default())).await;
        let mut hulls = Vec::new();
        plan.apply(|node| {
            if let LogicalPlan::Filter(filter) = node
                && matches!(filter.input.as_ref(), LogicalPlan::TableScan(scan) if scan.table_name.table() == SOURCE)
            {
                hulls.push(crate::database::filters_time_range(&split_conjunction(&filter.predicate).into_iter().cloned().collect::<Vec<_>>()));
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })
        .expect("walk");
        hulls.sort();
        assert_eq!(hulls, complement(route.lo, route.hi, &interiors).into_iter().map(Some).collect::<Vec<_>>());
    }

    /// monoscope's RUM predicates (`browserScope`, `pageViewPredicate`, `errorPredicate`)
    /// and the widget scope `{{query_ast_filters}}` expands to, byte for byte, its
    /// Application variable left as `{{application}}`.
    const RUM_SCOPE: &str = "project_id = 'project' and timestamp BETWEEN '1970-01-01T00:00:00Z' AND '1970-01-02T00:00:00Z' and {{application}}";
    const RUM_BROWSER: &str = "(resource___telemetry___sdk___language IN ('webjs', 'javascript', 'js') OR resource___user_agent___original IS NOT NULL \
                               OR name IN ('documentLoad', 'documentFetch') OR (name LIKE 'Pageview %' OR name = 'documentLoad'))";
    const RUM_PAGEVIEW: &str = "(name LIKE 'Pageview %' OR name = 'documentLoad')";
    const RUM_ERROR: &str = "(status_code = 'ERROR' OR lower(COALESCE(level, '')) = 'error' OR attributes___exception___type IS NOT NULL)";

    /// Every RUM summary widget routes and reads the measures declared for it —
    /// the promoted scope resolves to its guard, the aggregate to its state.
    #[test_case::test_case(
        &format!("SELECT distinct_count(approx_count_distinct(attributes___session___id))::float FROM {SOURCE} \
                  WHERE {RUM_SCOPE} AND {RUM_BROWSER} AND attributes___session___id IS NOT NULL"),
        &["rum_session_hll", "rum_session_count"] ; "sessions")]
    #[test_case::test_case(
        &format!("SELECT extract(epoch from time_bucket('5 minutes', timestamp))::integer, 'value', count(*)::float FROM {SOURCE} \
                  WHERE {RUM_SCOPE} AND {RUM_PAGEVIEW} GROUP BY time_bucket('5 minutes', timestamp)"),
        &["rum_pageview_count"] ; "page views")]
    #[test_case::test_case(
        &format!("SELECT extract(epoch from time_bucket('5 minutes', timestamp))::integer, 'value', count(*)::float FROM {SOURCE} \
                  WHERE {RUM_SCOPE} AND {RUM_BROWSER} AND {RUM_ERROR} GROUP BY time_bucket('5 minutes', timestamp)"),
        &["rum_error_count"] ; "browser errors")]
    #[test_case::test_case(
        &format!("SELECT approx_percentile(0.75, percentile_agg(duration)) / 1000000.0 FROM {SOURCE} \
                  WHERE {RUM_SCOPE} AND {RUM_PAGEVIEW} AND duration IS NOT NULL"),
        &["rum_pageview_duration_digest", "rum_pageview_duration_count"] ; "p75 page load")]
    #[test_case::test_case(
        &format!("SELECT extract(epoch from time_bucket('5 minutes', timestamp))::integer AS time, \
                  count(*) FILTER (WHERE {RUM_PAGEVIEW})::float AS page_views, count(*) FILTER (WHERE {RUM_BROWSER} AND {RUM_ERROR})::float AS errors \
                  FROM {SOURCE} WHERE {RUM_SCOPE} AND resource___service___name = 'web' GROUP BY time_bucket('5 minutes', timestamp)"),
        &["rum_pageview_count", "rum_error_count"] ; "page views and errors chart under a service scope")]
    // The chart as monoscope sends it: one aggregate, unpivoted to (time, series, value) above it.
    #[test_case::test_case(
        &format!("SELECT a.time, s.series, CASE s.series WHEN 'Page views' THEN a.page_views ELSE a.errors END AS value FROM (\
                  SELECT extract(epoch from time_bucket('5 minutes', timestamp))::integer AS time, \
                  count(*) FILTER (WHERE {RUM_PAGEVIEW})::float AS page_views, count(*) FILTER (WHERE {RUM_BROWSER} AND {RUM_ERROR})::float AS errors \
                  FROM {SOURCE} WHERE {RUM_SCOPE} GROUP BY time_bucket('5 minutes', timestamp)) a \
                  CROSS JOIN (VALUES ('Page views'), ('Errors')) AS s(series) ORDER BY a.time DESC"),
        &["rum_pageview_count", "rum_error_count"] ; "the activity chart unpivoted to long form")]
    #[tokio::test]
    async fn rum_widgets_route_to_their_declared_measures(sql: &str, measures: &[&str]) {
        let state = session().await;
        // The dashboard's Application variable as monoscope lowers it from KQL: absent, none selected, one selected.
        // Unselected must fold away; selected must survive as a filter on the tier's service dimension.
        for application in ["TRUE", "(('' = '' OR resource___service___name = ''))", "(('web' = '' OR resource___service___name = 'web'))"] {
            let (_, generated) = assert_substitutes(&state, &sql.replace("{{application}}", application), None).await;
            for measure in measures {
                assert!(generated.contains(measure), "{application}: {measure} must be read: {generated}");
            }
            assert!(!generated.contains("resource___service___name = ''"), "{application}: {generated}");
            assert!(!application.contains("'web'") || generated.contains("resource___service___name = 'web'"), "{application}: {generated}");
        }
    }

    /// Shapes that must decline with exactly the reason named — the reason IS the
    /// `rollup_misses` label a dashboard is diagnosed from, so a wrong one is a
    /// silent misdiagnosis.
    // A spec disqualified by GRAIN ALONE must not report the miss, or the 1h tier's complaint masks the 1m tier's real reason. The window is day-wide on
    // purpose: the 1h tier must be disqualified by the BUCKET WIDTH (`PartialBucket`), not by a window too narrow to hold two of its grains.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('30 minutes', timestamp) AS tb, status_message, COUNT(*) FROM {SOURCE} \
             WHERE project_id = 'project' AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(86400000000) GROUP BY 1, 2"
        ),
        MissReason::UnknownGroupBy ; "a sub hour bucket reports the group by not the grain")]
    // No timestamp truncates to an unaligned instant: inventing `[X, X+width)` would serve an hour of rows for a query that must return none.
    #[test_case::test_case(
        &format!(
            "SELECT project_id, COUNT(*) FROM {SOURCE} \
             WHERE timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(86400000000) \
             AND date_trunc('hour', timestamp) = to_timestamp_micros(90061000000) GROUP BY 1"
        ),
        MissReason::UnknownFilter ; "a date trunc equality against an unaligned literal is refused")]
    // Grouping by project_id is what makes a filterless query answerable; without a group key the rewrite would fold every project into one row.
    #[test_case::test_case(&format!("SELECT COUNT(*) FROM {SOURCE} WHERE {WINDOW}"), MissReason::MissingProject
        ; "a query with neither a project filter nor a project group is refused")]
    // `status_message` appears in no declared measure filter: the *not eligible* half of the split, which nothing could ever have answered.
    #[test_case::test_case(
        &format!(
            "SELECT COUNT(*) AS c FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} AND status_message = 'nope' \
             GROUP BY time_bucket('1 hours', timestamp)"
        ),
        MissReason::FilterNotEligible ; "a residual filter with no declared measure still refuses")]
    // The other half: a drifted panel whose residual constrains a column a declared measure DOES filter on is a near-miss worth its own counter.
    #[test_case::test_case(
        &format!(
            "SELECT COUNT(*) AS c FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} AND {SERVER} AND status_message = 'nope' \
             GROUP BY time_bucket('1 hours', timestamp)"
        ),
        MissReason::UnknownFilter ; "a near miss on a declared column is distinguished from an ineligible one")]
    // `duration` is no declared dimension, so it can only *select* a pre-filtered measure — and groups the raw query eliminates would come back as 0/NULL rows.
    #[test_case::test_case(
        &format!("SELECT COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND duration = 1000 AND {WINDOW}"),
        MissReason::UnknownFilter ; "a residual row filter refuses the route rather than inventing zero rows")]
    // Sub-grain server-scope panels: the dashboard tiers accept the scope and decline on
    // bucket size; the sessions tier's filter miss must not relabel that.
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('10 seconds', timestamp), COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND {SERVER} \
             AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(960000000) GROUP BY 1"
        ),
        MissReason::PartialBucket ; "a grain decline is not masked by a tier that cannot serve the scope")]
    #[test_case::test_case(
        &format!(
            "SELECT time_bucket('30 seconds', timestamp), \
                    COUNT(*) FILTER (WHERE status_code = 'ERROR' OR COALESCE(attributes___http___response___status_code, 0) >= 500) AS errors, \
                    COUNT(*) AS requests FROM {SOURCE} WHERE project_id = 'project' AND {SERVER} \
             AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(10800000000) GROUP BY 1"
        ),
        MissReason::PartialBucket ; "the status percentage cannot split a minute grain into 30-second buckets")]
    #[tokio::test]
    async fn a_shape_the_matcher_refuses_names_its_reason(sql: &str, reason: MissReason) {
        let miss = route_alone(sql).await.err();
        assert_eq!(miss, Some(reason), "expected {reason:?}, got {miss:?} for: {sql}");
    }

    /// Shapes that must decline rather than route to a column the matcher cannot
    /// prove is there. Declining is the invariant; WHICH reason each declines
    /// with is deliberately not.
    // `kind AS status_code` walked through would read the declared `status_code` dimension off `kind` and answer the wrong rows silently.
    #[test_case::test_case(
        &format!(
            "SELECT t.status_code, count(*) \
             FROM (SELECT kind AS status_code, timestamp, project_id FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) t GROUP BY 1"
        ) ; "a derived table that renames a column still declines")]
    // A group expression may read declared dimensions only.
    #[test_case::test_case(
        &format!("SELECT COALESCE(status_message, 'null') AS g, COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1")
        ; "a column that is not a declared dimension")]
    #[test_case::test_case(
        &format!("SELECT COALESCE(resource___service___name, name, 'null') AS g, COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1")
        ; "three-argument coalesce")]
    // `extract(epoch …)` is accepted because it is 1:1 over buckets; every other field is many-to-one and would merge groups the raw path keeps apart.
    #[test_case::test_case(
        &format!(
            "SELECT extract(hour from time_bucket('1 hours', timestamp))::integer AS tb, COUNT(*) \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1"
        ) ; "extracting any field but epoch from a bucket still declines")]
    #[tokio::test]
    async fn a_shape_the_matcher_cannot_prove_still_declines(sql: &str) {
        let route = route_alone(sql).await;
        assert!(matches!(route, Err(_) | Ok(None)), "must not route, got {route:?} for: {sql}");
    }

    // Isolate requirements from Monoscope LogQueries.fetchSessions (8f1aaa2fe).
    // These are routing probes, not a full-client-query or consumer-frequency test.
    #[test_case::test_case("attributes___session___id", "COUNT(*)"
        => None; "no tier declares the session id")]
    #[test_case::test_case(
        "COALESCE(NULLIF(attributes___session___id, ''), NULLIF(attributes___user___id, ''), NULLIF(attributes___user___email, ''))", "COUNT(*)"
        => None; "fallback session identity is not stored")]
    #[test_case::test_case("attributes___session___id", "MAX(COALESCE(end_time, timestamp))"
        => None; "session end expression is not stored")]
    #[test_case::test_case("attributes___session___id",
        "(ARRAY_AGG(attributes___url___path ORDER BY timestamp) FILTER (WHERE attributes___url___path IS NOT NULL AND attributes___url___path <> ''))[1]"
        => None; "ordered landing context cannot use current states")]
    #[test_case::test_case("attributes___session___id", "distinct_count(approx_count_distinct(context___trace_id))"
        => None; "session trace sketch is not stored")]
    #[test_case::test_case("attributes___session___id",
        "MAX(COALESCE(NULLIF(attributes___user___full_name, ''), NULLIF(attributes___user___name, '')))"
        => None; "user name fallback is not stored")]
    #[tokio::test]
    async fn current_session_requirements_have_explicit_routing_eligibility(group: &str, aggregate: &str) -> Option<String> {
        route_alone(&format!(
            "SELECT {group}, {aggregate} FROM {SOURCE} WHERE project_id = 'project' \
             AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(86400000000) AND {RUM_BROWSER} GROUP BY 1"
        ))
        .await
        .ok()
        .flatten()
        .map(|route| route.target)
    }

    #[tokio::test]
    async fn current_full_session_list_plans_but_has_no_rollup_route() -> anyhow::Result<()> {
        let db = Arc::new(crate::database::Database::with_config(crate::support::test_helpers::TestConfigBuilder::new("session-list-routing").build()).await?);
        db.cancel_maintenance();
        let mut ctx = Arc::clone(&db).create_session_context_for(true);
        db.setup_session_context(&mut ctx)?;
        let state = ctx.state();
        let plan = optimized(&state, include_str!("../tests/fixtures/session_list_rollup.sql")).await;
        assert!(!outermost_aggregates(&plan).is_empty(), "the client fixture must exercise aggregate matching");
        let routes = match_aggregates(&plan, &state).await.expect("diagnose the nested client query");
        assert!(routes.is_empty(), "the current session-list query must use raw fallback: {routes:?}");
        Ok(())
    }

    #[tokio::test]
    async fn matcher_rewrites_a_certifiable_count_aggregate() {
        let state = session().await;
        let route = route_for(&state, &format!("SELECT COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}"))
            .await
            .expect("match count")
            .expect("declared rollup route");
        assert!(route.target.contains("_1m_"), "a minute-bucketed count must route to a 1m tier, got {}", route.target);
        assert_eq!(route.project_id.as_deref(), Some("project"));
        assert!(generated_sql(&route).contains("COALESCE(SUM(request_count), 0)"));
    }

    #[test_case::test_case(false, 2 ; "full rollup")]
    #[test_case::test_case(true, 2 ; "raw fringe")]
    #[test_case::test_case(false, 0 ; "empty replacement")]
    #[test_case::test_case(true, 0 ; "empty replacement with raw fringe")]
    #[tokio::test]
    async fn a_generation_cannot_authorize_rows_outside_its_covered_range(hybrid: bool, replacement: i64) -> anyhow::Result<()> {
        use datafusion::{arrow::array::AsArray, prelude::SessionContext};

        let minute = 60_000_000;
        let state = session().await;
        let hi = if hybrid { 3 * minute } else { 2 * minute };
        let route = route_for(
            &state,
            &format!(
                "SELECT COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros({hi})"
            ),
        )
        .await
        .expect("match")
        .expect("route");
        let ctx = SessionContext::new_with_state(state);
        let rows = ctx.sql(&format!(
            "SELECT 'project' AS project_id, '1970-01-01' AS date, to_timestamp_micros(ts) AS timestamp, generation AS rollup_generation, n AS request_count \
             FROM (VALUES (0, 'old', 1::BIGINT), ({minute}, 'old', 100::BIGINT), ({minute}, 'new', {replacement}::BIGINT)) AS states(ts, generation, n) WHERE n > 0"
        )).await?.collect().await?;
        ctx.deregister_table(&route.target)?;
        ctx.register_table(&route.target, std::sync::Arc::new(datafusion::datasource::MemTable::try_new(rows[0].schema(), vec![rows])?))?;
        // Only the first minute still belongs to old. Its second-minute output
        // remains physically present but cannot join the new generation there.
        let generations: Vec<_> = std::iter::once(generation_range("project", "old", (0, minute)))
            .chain((replacement != 0).then(|| generation_range("project", "new", (minute, 2 * minute))))
            .collect();
        let sql = route.sql(&generations, &[(0, 2 * minute)], &ProjectSplit::default());
        assert_eq!(sql.contains("UNION ALL"), hybrid, "exercise both physical query shapes");
        let result = ctx.sql(&sql).await?.collect().await?;
        assert_eq!(
            result[0].column(0).as_primitive::<datafusion::arrow::datatypes::Int64Type>().value(0),
            1 + replacement,
            "obsolete output cannot cross a generation's range"
        );
        Ok(())
    }

    /// A cross-project overview GROUPS BY project_id instead of filtering on it.
    /// `project_id` is a real column on the rollup table (`to_rollup_batches`
    /// writes it), so grouping by it is answerable without an equality literal.
    #[tokio::test]
    async fn a_query_grouping_by_project_id_routes_without_an_equality_filter() {
        let state = session().await;
        let sql = format!("SELECT project_id, COUNT(*) FROM {SOURCE} WHERE {WINDOW} GROUP BY 1");
        let route = route_for(&state, &sql).await.expect("match count").expect("declared rollup route");
        assert_eq!(route.project_id, None, "no equality filter pins a project");
        let generated = generated_sql(&route);
        assert!(!generated.contains("WHERE project_id ="), "a cross-project rewrite must not pin one project: {generated}");
        assert!(generated.contains("SELECT project_id AS"), "project_id must survive as a group key: {generated}");
        // A generation id hashes the project, so the generation predicate must
        // name one per (project, date) rather than accepting any project's
        // generation for the day.
        assert!(generated.contains("(project_id = 'project' AND date = '1970-01-01'"), "generations must be qualified by project: {generated}");
        assert_substitutes(&state, &sql, None).await;
    }

    /// `date_trunc(unit, timestamp) = X` is a WINDOW, not a dimension filter;
    /// treated as a residual it has no declared measure filter to match.
    #[tokio::test]
    async fn a_date_trunc_equality_narrows_the_window_instead_of_being_promoted() {
        let state = session().await;
        // A day-wide window plus the hour the panel wants.
        let hour = 3_600_000_000i64;
        let sql = format!(
            "SELECT project_id, COUNT(*) FROM {SOURCE} \
             WHERE timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(86400000000) \
             AND date_trunc('hour', timestamp) = to_timestamp_micros({}) GROUP BY 1",
            2 * hour
        );
        let route = route_for(&state, &sql).await.expect("match count").expect("declared rollup route");
        assert_eq!((route.lo, route.hi), (2 * hour, 3 * hour), "the window must narrow to the truncated hour");
        assert_substitutes(&state, &sql, None).await;
    }

    /// One project short of coverage must not refuse the query for every other
    /// project. The legs must PARTITION (project x time): covered projects read
    /// the rollup over the interior and raw over the fringes, uncovered projects
    /// read raw over the whole window.
    #[tokio::test]
    async fn an_uncovered_project_reads_raw_while_the_others_still_route() {
        let state = session().await;
        let sql = format!("SELECT project_id, COUNT(*) FROM {SOURCE} WHERE {WINDOW} GROUP BY 1");
        let route = route_for(&state, &sql).await.expect("match").expect("route");
        let split = ProjectSplit { covered: Some(vec!["good".into(), "fine".into()]), raw_only: vec!["lagging".into()] };
        let generated = route.sql(&[generation_range("good", "generation", (route.lo, route.hi))], &[(route.lo, route.hi)], &split);

        // The rollup leg answers only for the projects that proved coverage...
        assert!(
            generated.contains(&format!("FROM {} WHERE project_id IN ('good', 'fine')", route.target)),
            "rollup leg must be restricted to covered projects: {generated}"
        );
        // ...and the uncovered one is read raw across the WHOLE window, not dropped.
        assert!(generated.contains(&format!("FROM {SOURCE} WHERE project_id IN ('lagging')")), "the uncovered project must still be read, raw: {generated}");
        assert!(generated.contains("UNION ALL"), "the two must be unioned: {generated}");
        assert!(generated.contains(&format!("timestamp >= to_timestamp_micros({})", route.lo)), "raw-only leg must start at the window start: {generated}");
    }

    /// With every project covered the rewrite must carry no `IN` list and no
    /// extra leg — this is the common case, and a needless predicate is a tax.
    #[tokio::test]
    async fn an_all_covered_query_emits_exactly_the_unsplit_rewrite() {
        let state = session().await;
        let sql = format!("SELECT project_id, COUNT(*) FROM {SOURCE} WHERE {WINDOW} GROUP BY 1");
        let route = route_for(&state, &sql).await.expect("match").expect("route");
        let generations = [generation_range("p", "generation", (route.lo, route.hi))];
        let unsplit = route.sql(&generations, &[(route.lo, route.hi)], &ProjectSplit::default());
        let all_covered = route.sql(&generations, &[(route.lo, route.hi)], &ProjectSplit { covered: None, raw_only: Vec::new() });
        assert_eq!(unsplit, all_covered);
        assert!(!unsplit.contains("project_id IN"), "no project list when every project is covered: {unsplit}");
    }

    /// The three ranges must PARTITION `[lo, hi)`, and both interior endpoints
    /// must be grain-aligned: a rollup row is indivisible, so half of one cannot
    /// be handed to a fringe.
    #[test]
    fn the_interior_and_its_fringes_partition_the_window() {
        let grain = 60_000_000;
        for lo in [0_i64, 1, 59_999_999, 60_000_000, 137_000_017] {
            for width in [grain, grain * 3, grain * 40, grain * 40 + 7] {
                for horizon_offset in [0_i64, 1, grain, grain * 7, width] {
                    let hi = lo + width;
                    let horizon = lo + horizon_offset;
                    let Some((start, end)) = interior(lo, hi, grain, horizon) else { continue };
                    assert_eq!(start.rem_euclid(grain), 0, "interior start {start} must be grain-aligned");
                    assert_eq!(end.rem_euclid(grain), 0, "interior end {end} must be grain-aligned");
                    assert!(lo <= start && start < end && end <= hi, "interior ({start},{end}) must sit inside [{lo},{hi})");
                    assert!(end <= horizon, "interior must not reach past the certified horizon {horizon}");
                    // Contiguity: fringe, interior, fringe, back to back.
                    let covered = (start - lo) + (end - start) + (hi - end);
                    assert_eq!(covered, hi - lo, "the three ranges must cover [{lo},{hi}) exactly once");
                }
            }
        }
    }

    /// Microsecond-precision bounds ending at wall-clock `now` — the shape
    /// production sends — must emit a raw fringe and a live tail.
    #[tokio::test]
    async fn an_unaligned_live_window_emits_a_raw_fringe_and_a_live_tail() {
        let state = session().await;
        let (lo, hi) = (60_000_017_i64, 660_000_042_i64);
        let sql = format!(
            "SELECT resource___service___name, COUNT(*) AS c FROM {SOURCE} \
             WHERE project_id = 'project' AND timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros({hi}) GROUP BY 1"
        );
        let route = route_for(&state, &sql).await.expect("match").expect("route");
        let horizon = 540_000_000;
        let generated = hybrid_sql(&route, horizon);
        assert!(generated.contains("UNION ALL"), "an uncertified tail must union a raw leg: {generated}");
        // The rollup leg owns exactly [ceil_g(lo), floor_g(horizon)); the raw leg
        // owns the two fringes. Shared endpoints appear once as `<` and once as
        // `>=`, never as an inclusive bound on both sides.
        assert!(generated.contains(&format!("timestamp >= to_timestamp_micros(120000000) AND timestamp < to_timestamp_micros({horizon})")));
        assert!(generated.contains(&format!("timestamp >= to_timestamp_micros({lo}) AND timestamp < to_timestamp_micros(120000000)")));
        assert!(generated.contains(&format!("timestamp >= to_timestamp_micros({horizon}) AND timestamp < to_timestamp_micros({hi})")));
        assert!(!generated.contains("<="), "an inclusive bound at a shared boundary double counts a bucket: {generated}");
        assert!(generated.contains(TARGET) && generated.contains(&format!("FROM {SOURCE}")), "both legs must be present: {generated}");
    }

    /// An average is not a mergeable state. If the legs carried `avg` each, the
    /// union would average two averages and silently weight a 3-row minute the
    /// same as a 3-million-row one.
    #[tokio::test]
    async fn avg_unions_as_separate_sum_and_count_states() {
        let state = session().await;
        let route =
            route_for(&state, &format!("SELECT avg(duration) FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}")).await.expect("match").expect("route");
        let generated = hybrid_sql(&route, WIDE_HORIZON);
        // The query's own output name contains `avg(`, so only the union body can
        // be checked for a leg-level average.
        let legs = generated.split_once("FROM (").expect("union body").1;
        assert!(!legs.contains("avg("), "no leg may compute an average: {legs}");
        assert!(generated.contains("SUM(duration_sum) AS __s0_0") && generated.contains("SUM(duration_count) AS __s0_1"), "rollup leg states: {generated}");
        assert!(generated.contains("SUM(duration) AS __s0_0") && generated.contains("COUNT(duration) AS __s0_1"), "raw leg states: {generated}");
        assert!(generated.contains("CAST(SUM(__s0_0) AS DOUBLE) / CAST(SUM(__s0_1) AS DOUBLE)"), "the merge must divide in floating point: {generated}");
    }

    /// The raw leg must apply the SAME predicate the stored measure was built
    /// with, or the two legs answer different questions and the union is a
    /// plausible-looking wrong number.
    #[tokio::test]
    async fn the_raw_leg_reproduces_the_measure_filter_verbatim() {
        let state = session().await;
        let filter = "kind = 'server' OR name = 'apitoolkit-http-span' OR name = 'monoscope.http'";
        let sql = format!(
            "SELECT approx_percentile(0.95, percentile_agg(CAST(duration AS DOUBLE)) FILTER (WHERE {filter})) AS p95 \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}"
        );
        let route = route_for(&state, &sql).await.expect("match").expect("route");
        let generated = hybrid_sql(&route, WIDE_HORIZON);
        assert!(
            generated.contains(&format!("percentile_agg(CAST(duration AS DOUBLE)) FILTER (WHERE {filter})")),
            "raw leg must carry the declared filter: {generated}"
        );
        assert!(generated.contains("tdigest_merge(server_duration_digest) AS __s0_0"), "rollup leg merges stored digest state: {generated}");
        assert!(generated.contains("tdigest_merge(__s0_0)"), "the outer merge folds both legs' digests: {generated}");
    }

    /// The union widens nullability and re-types every state column, so the
    /// acceptance gate in `dml.rs` is doing more work here than on the single-leg
    /// path. This is also what catches a `Binary` state unifying to `BinaryView`,
    /// which `tdigest_merge` cannot downcast.
    #[tokio::test]
    async fn the_union_rewrite_matches_the_original_schema() {
        let state = session().await;
        let sql = format!(
            "SELECT time_bucket('10 minutes', timestamp) AS bucket, resource___service___name, COUNT(*) AS c, avg(duration) AS mean, \
                    min(duration) AS lo, max(duration) AS hi \
             FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1, 2 ORDER BY 1 DESC LIMIT 10"
        );
        let (_, generated) = assert_substitutes(&state, &sql, Some(WIDE_HORIZON)).await;
        assert!(generated.contains("UNION ALL"), "precondition: this is the union path");
    }

    /// The metrics dashboard's shape: `AVG(value)` and a percentile, grouped by
    /// `metric_name`, selected with `metric_name IN (…)`.
    #[tokio::test]
    async fn a_metrics_panel_routes_with_an_in_filter_and_a_digest() {
        let state = session_over(["otel_metrics", "otel_metrics_rollup_metrics_1m_v2"].map(str::to_owned));
        let sql = format!(
            "SELECT time_bucket('1 minute', timestamp) AS bucket, metric_name, AVG(value) AS mean, \
                    approx_percentile(0.95, percentile_agg(CAST(value AS DOUBLE))) AS p95 \
             FROM otel_metrics \
             WHERE project_id = 'project' \
               AND metric_name IN ('system.cpu.load_average.1m', 'system.cpu.load_average.5m', 'redis.memory.used', 'redis.memory.rss') \
               AND {WINDOW} \
             GROUP BY 1, 2 ORDER BY 1 DESC"
        );
        let original = optimized(&state, &sql).await;
        let route = match_aggregates(&original, &state).await.expect("match").into_iter().next().expect("route");
        assert_eq!(route.target, "otel_metrics_rollup_metrics_1m_v2");
        let generated = hybrid_sql(&route, WIDE_HORIZON);
        // DataFusion inlines a short `IN` to `OR`s, so this list is deliberately
        // long enough to survive as an `InList` and exercise that branch.
        assert_eq!(
            generated.matches("metric_name IN ('system.cpu.load_average.1m', 'system.cpu.load_average.5m', 'redis.memory.used', 'redis.memory.rss')").count(),
            2,
            "the IN filter must be pushed into BOTH legs, not left residual: {generated}"
        );
        assert!(generated.contains("tdigest_merge(value_digest)") && generated.contains("percentile_agg(CAST(value AS DOUBLE))"), "{generated}");
        // `approx_percentile(…)` is a scalar over the aggregate, so the query's
        // own projection sits above it and must survive the substitution.
        assert_substitutes(&state, &sql, Some(WIDE_HORIZON)).await;
    }

    /// An aggregate over a derived one routes the inner aggregate; the outer runs over its rewrite.
    #[tokio::test]
    async fn an_aggregate_over_a_derived_aggregate_routes_the_inner_one() {
        let sql = format!("SELECT count(DISTINCT status_code) FROM (SELECT DISTINCT status_code FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}) d");
        assert_substitutes(&session().await, &sql, Some(WIDE_HORIZON)).await;
    }

    /// monoscope's KQL `rate()` reads 5-minute per-series cells, under an `IN` filter.
    #[tokio::test]
    async fn per_series_cells_route_to_the_series_tier() {
        let tiers =
            crate::schema::get_schema("otel_metrics").expect("metrics schema").rollups.iter().map(|spec| spec.table_name("otel_metrics")).collect::<Vec<_>>();
        let state = session_over(std::iter::once("otel_metrics".to_string()).chain(tiers));
        let sql = format!(
            "SELECT time_bucket('5 minutes', timestamp), series_id, aggregation_temporality, max(timestamp), max(value), first_value(value ORDER BY timestamp), sum(value) \
             FROM otel_metrics WHERE project_id = 'project' AND metric_name IN ('a', 'b', 'c', 'd') \
               AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros({}) GROUP BY 1, 2, 3",
            30 * 86_400_000_000i64
        );
        assert_eq!(route_for(&state, &sql).await.expect("match").expect("route").target, "otel_metrics_rollup_series_5m_v1");
        assert_substitutes(&state, &sql, None).await;
    }

    /// `::float` is Float32 in DataFusion while `value_max` is stored Float64, so
    /// the rewrite must be cast back to the query's own output type or the schema
    /// gate discards it (`rewrite_schema_mismatch`, the TF self-metrics dashboard).
    #[test_case::test_case("(value)::float", DataType::Float32; "float is float32")]
    #[test_case::test_case("value::real", DataType::Float32; "real")]
    #[test_case::test_case("value::float8", DataType::Float64; "float8")]
    #[test_case::test_case("value::double precision", DataType::Float64; "double precision")]
    #[test_case::test_case("value", DataType::Float64; "no cast")]
    #[tokio::test]
    async fn a_float_cast_measure_substitutes_with_the_querys_type(measure: &str, want: DataType) {
        let state = session_over(["otel_metrics", "otel_metrics_rollup_metrics_1m_v2"].map(str::to_owned));
        let sql =
            format!("SELECT time_bucket('1 minute', timestamp) AS b, max({measure}) FROM otel_metrics WHERE project_id = 'project' AND {WINDOW} GROUP BY 1");
        assert_eq!(optimized(&state, &sql).await.schema().field(1).data_type(), &want, "precondition: the query's own output type");
        assert_substitutes(&state, &sql, Some(WIDE_HORIZON)).await;
    }

    /// Only a cast to float commutes with every merge; `max(CAST(value AS VARCHAR))`
    /// is a lexicographic max, so it must keep failing the schema gate.
    #[tokio::test]
    async fn a_non_float_cast_measure_still_fails_the_schema_gate() {
        let state = session_over(["otel_metrics", "otel_metrics_rollup_metrics_1m_v2"].map(str::to_owned));
        let sql = format!("SELECT max(value::varchar) FROM otel_metrics WHERE project_id = 'project' AND {WINDOW}");
        let original = optimized(&state, &sql).await;
        let route = match_aggregates(&original, &state)
            .await
            .expect("match")
            .into_iter()
            .find(|route| route.target == "otel_metrics_rollup_metrics_1m_v2")
            .expect("route");
        let rewrite = state.create_logical_plan(&hybrid_sql(&route, WIDE_HORIZON)).await.expect("parse rewrite");
        let rewrite = crate::dml::requalified(rewrite, route.matched.schema()).expect("requalify");
        let rebuilt = crate::dml::substitute(&original, &route.matched, rewrite).expect("substitute");
        assert!(rebuilt.schema().has_equivalent_names_and_types(original.schema()).is_err(), "a string max must not be served from a numeric max");
    }

    /// `now()` folds to a NANOSECOND literal, so a microsecond-only matcher would
    /// refuse every `timestamp < now()` window.
    #[test]
    fn a_timestamp_bound_is_read_at_any_precision() {
        use datafusion::{logical_expr::Expr, scalar::ScalarValue};
        let literal = |value: ScalarValue| Expr::Literal(value, None);
        assert_eq!(timestamp_literal(&literal(ScalarValue::TimestampMicrosecond(Some(1_500), None))), Some(1_500));
        assert_eq!(timestamp_literal(&literal(ScalarValue::TimestampMillisecond(Some(2), None))), Some(2_000));
        assert_eq!(timestamp_literal(&literal(ScalarValue::TimestampSecond(Some(3), None))), Some(3_000_000));
        // Rounds UP, which is exact against a microsecond column: a row at 2µs
        // satisfies `ts >= 1500ns`, a row at 1µs does not.
        assert_eq!(timestamp_literal(&literal(ScalarValue::TimestampNanosecond(Some(1_500), None))), Some(2));
        assert_eq!(timestamp_literal(&literal(ScalarValue::TimestampNanosecond(Some(2_000), None))), Some(2));
        assert_eq!(timestamp_literal(&literal(ScalarValue::Utf8(Some("nope".into())))), None);
    }

    /// Coarsest-first selection must still respect the window: a 1h tier cannot
    /// answer a 10-minute one, and being tried FIRST it would shadow the 1m tier.
    #[tokio::test]
    async fn grain_selection_prefers_the_coarsest_tier_the_window_can_use() {
        let state = session().await;
        let wide = format!(
            "SELECT COUNT(*) FROM {SOURCE} WHERE project_id = 'project' \
               AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(864000000000) \
             GROUP BY time_bucket('1 hours', timestamp)"
        );
        // The GRAIN is what this pins, not which 1h tier wins: the candidate sort
        // breaks ties toward the narrower dimension set.
        let coarse = route_for(&state, &wide).await.expect("match").expect("route").target;
        assert!(coarse.contains("_1h_"), "a 10-day window bucketed hourly must use a coarse tier, got {coarse}");

        // Ten minutes: the 1h tier cannot cover it, so the 1m tier must win.
        let narrow = format!(
            "SELECT COUNT(*) FROM {SOURCE} WHERE project_id = 'project' \
               AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(600000000) \
             GROUP BY time_bucket('5 minutes', timestamp)"
        );
        let fine = route_for(&state, &narrow).await.expect("match").expect("route").target;
        assert!(fine.contains("_1m_"), "a 10-minute window must fall back to a fine tier, got {fine}");
    }

    /// Grouping by a bucket without SELECTing it is an ordinary dashboard shape
    /// ("count per hour, ordered by count"). The aggregate then has one more
    /// output than the projection above it, so the rewrite must be named for the
    /// AGGREGATE, not by absorbing the projection's names positionally.
    #[tokio::test]
    async fn a_group_key_that_is_not_selected_does_not_steal_a_measure_name() {
        let state = session().await;
        let sql = format!(
            "SELECT COUNT(*) AS c, avg(duration) AS m FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} \
             GROUP BY time_bucket('1 hours', timestamp) ORDER BY 1 DESC"
        );
        let (_, generated) = assert_substitutes(&state, &sql, None).await;
        assert!(!generated.contains("timestamp) AS \"c\""), "the bucket must not be aliased with a measure's name: {generated}");
    }

    /// `ORDER BY <an aggregate> LIMIT n` puts the Sort BELOW the outer projection
    /// (the sort key must still exist when the sort runs, and is dropped after),
    /// giving `Projection(Sort(Projection(Aggregate)))`. The layers above an
    /// aggregate are whatever the session's analyzer rules produced, not a
    /// grammar, so the matcher searches rather than peels.
    #[tokio::test]
    async fn the_shape_that_defeated_every_peeling_matcher_routes() {
        let state = session().await;
        let sql = format!(
            "SELECT COUNT(*) AS c, avg(duration)::BIGINT AS m FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} \
             GROUP BY time_bucket('1 hours', timestamp) ORDER BY 1 DESC LIMIT 2"
        );
        let (rebuilt, _) = assert_substitutes(&state, &sql, None).await;
        // A routed query that lost its sort returns rows in rollup order and
        // silently truncates the wrong two.
        let sorts = rebuilt.exists(|node| Ok(matches!(node, datafusion::logical_expr::LogicalPlan::Sort(sort) if sort.fetch == Some(2)))).expect("walk");
        assert!(sorts, "the ORDER BY … LIMIT 2 must survive the substitution: {rebuilt}");
    }

    /// A sliver of certified interior is strictly worse than the raw plan: the
    /// fringes still scan nearly the whole window, and the rollup leg plus the
    /// union barrier are pure overhead on top.
    #[test]
    fn a_sliver_of_certified_interior_declines_the_union() {
        let grain = 60_000_000;
        let (lo, hi) = (0, grain * 100);
        assert_eq!(interior(lo, hi, grain, grain * 3), None, "3 of 100 buckets is not worth a second scan");
        assert_eq!(interior(lo, hi, grain, grain), None, "one bucket is below the floor even when it is the whole horizon");
        assert!(interior(lo, hi, grain, grain * 40).is_some(), "40 of 100 buckets is worth it");
    }

    /// A rewrite is a SELECT, so its aliases are unqualified, while the
    /// aggregate's group-by column keeps its table qualifier. Nodes above resolve
    /// columns on `(qualifier, name)`, so the substitute must reproduce BOTH.
    #[tokio::test]
    async fn the_substituted_rewrite_carries_the_aggregates_qualifiers() {
        let state = session().await;
        let sql = format!("SELECT resource___service___name, COUNT(*) FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1");
        let original = optimized(&state, &sql).await;
        let route = match_aggregates(&original, &state).await.expect("match").into_iter().next().expect("route");
        let fields = |plan: &datafusion::logical_expr::LogicalPlan| {
            plan.schema().iter().map(|(qualifier, field)| (qualifier.cloned(), field.name().clone())).collect::<Vec<_>>()
        };
        let bare = state.create_logical_plan(&generated_sql(&route)).await.expect("parse rollup query");
        assert_ne!(fields(&bare), fields(&route.matched), "precondition: the raw rewrite really is missing the qualifiers");
        let requalified = crate::dml::requalified(bare, route.matched.schema()).expect("requalify");
        assert_eq!(fields(&requalified), fields(&route.matched), "the substitute must be field-for-field the aggregate it replaces");
        requalified.schema().has_equivalent_names_and_types(route.matched.schema()).expect("names and types must match");
        assert_substitutes(&state, &sql, None).await;
    }

    /// The rewrite must be aliased with the aggregate's OWN field names, however
    /// arbitrary they are — never a name derived from the expression. The plan
    /// cache lifts literals to `$N` and substitutes the values back, leaving
    /// field names frozen as the template's, so a field can be named for an
    /// expression that is no longer there.
    #[tokio::test]
    async fn the_rewrite_is_aliased_with_the_aggregates_own_field_names() {
        let state = session().await;
        // `replace_params_with_values` aliases the new literal back to the
        // placeholder's name to keep the schema stable.
        let sql = format!(
            "SELECT time_bucket($1, timestamp) AS bucket, COUNT(*) AS c FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1 ORDER BY 1 DESC"
        );
        let template = state.create_logical_plan(&sql).await.expect("plan the template");
        let bound = template
            .replace_params_with_values(&datafusion::common::ParamValues::List(vec![datafusion::scalar::ScalarValue::Utf8(Some("1 hours".into())).into()]))
            .expect("substitute the literal");
        let original = state.optimize(&bound).expect("optimize");
        let route = match_aggregates(&original, &state).await.expect("match").into_iter().next().expect("route");

        let name = route.matched.schema().field(0).name().clone();
        assert!(name.contains("$1"), "precondition: the aggregate's field name must still carry the template's placeholder, got {name}");
        let generated = generated_sql(&route);
        assert!(
            generated.contains(&format!("AS \"{name}\"")),
            "the rollup leg must carry the aggregate's own field name, not one derived from the expression: {generated}"
        );

        let rewrite = state.create_logical_plan(&generated).await.expect("parse rewrite");
        let rewrite = crate::dml::requalified(rewrite, route.matched.schema()).expect("requalify");
        let rebuilt = crate::dml::substitute(&original, &route.matched, rewrite).expect("substitute");
        rebuilt.schema().has_equivalent_names_and_types(original.schema()).expect("names and types must match");
    }

    /// `timestamp_window` decides how much rollup coverage a DML statement
    /// destroys, so a window narrower than the statement's true reach would leave
    /// coverage standing for a partition that changed.
    #[tokio::test]
    async fn a_timestamp_window_is_read_only_from_conjuncts_that_bound_both_ends() {
        async fn predicate(state: &datafusion::execution::context::SessionState, sql: &str) -> Option<(i64, i64)> {
            let plan = optimized(state, &format!("SELECT id FROM {SOURCE} WHERE {sql}")).await;
            let mut filters = Vec::new();
            source_and_filters(&plan, &mut filters).expect("source");
            filters.into_iter().reduce(datafusion::logical_expr::and).and_then(|filter| timestamp_window(&filter))
        }
        let state = session().await;
        let predicate = |sql: &'static str| predicate(&state, sql);
        assert_eq!(
            predicate("project_id = 'p' AND timestamp >= to_timestamp_micros(100) AND timestamp < to_timestamp_micros(500)").await,
            Some((100, 500)),
            "a half-open conjunction is the shape enrichment sends"
        );
        // Inclusive upper: the exclusive bound is one microsecond past it, or a
        // row exactly on the boundary sits outside the invalidated dates.
        assert_eq!(predicate("project_id = 'p' AND timestamp BETWEEN to_timestamp_micros(100) AND to_timestamp_micros(499)").await, Some((100, 500)));
        // One-sided, and disjunctions, leave the window open — the caller must
        // fall back to invalidating everything.
        assert_eq!(predicate("project_id = 'p' AND timestamp >= to_timestamp_micros(100)").await, None, "an open-ended range must not narrow anything");
        assert_eq!(
            predicate("project_id = 'p' AND (timestamp < to_timestamp_micros(100) OR timestamp >= to_timestamp_micros(500))").await,
            None,
            "a disjunction reaches outside any single range"
        );
    }

    /// A hole in the middle of a window must cost only the days it covers, not
    /// every day after it, and the rollup intervals plus the raw complement must
    /// still partition `[lo, hi)` exactly.
    #[test]
    fn a_gap_in_coverage_costs_only_the_days_it_covers() {
        const DAY: i64 = 86_400_000_000;
        let grain = 3_600_000_000;
        let (lo, hi) = (0, 7 * DAY);
        // Days 0-1 and 4-6 covered; day 2-3 is the hole.
        let covered = [(0, 2 * DAY), (4 * DAY, 7 * DAY)];
        let intervals = interiors(lo, hi, grain, hi, &covered);
        assert_eq!(intervals, vec![(0, 2 * DAY), (4 * DAY, 7 * DAY)], "both runs must be kept, not just the prefix");

        let gaps = complement(lo, hi, &intervals);
        assert_eq!(gaps, vec![(2 * DAY, 4 * DAY)], "only the hole is read raw");
        let total: i64 = intervals.iter().chain(gaps.iter()).map(|(start, end)| end - start).sum();
        assert_eq!(total, hi - lo, "the two legs must cover the window exactly once");

        let prefix_only: i64 = intervals.iter().map(|(start, end)| end - start).sum();
        assert_eq!(prefix_only, 5 * DAY, "five of seven days must still come from the rollup");
    }

    /// The complement must stay a partition for any interval set, including the
    /// degenerate ones — empty, whole-window, and touching either end.
    #[test]
    fn the_rollup_intervals_and_their_complement_always_partition_the_window() {
        let (lo, hi) = (100_i64, 1_000_i64);
        for ranges in [vec![], vec![(lo, hi)], vec![(lo, 400)], vec![(400, hi)], vec![(200, 300), (500, 600)], vec![(lo, 300), (300, 600)], vec![(900, hi)]] {
            let gaps = complement(lo, hi, &ranges);
            let total: i64 = ranges.iter().chain(gaps.iter()).map(|(start, end)| end - start).sum();
            assert_eq!(total, hi - lo, "ranges {ranges:?} + gaps {gaps:?} must cover [{lo},{hi}) exactly once");
            for gap in &gaps {
                assert!(gap.0 < gap.1, "empty gaps must not be emitted: {gaps:?}");
                assert!(ranges.iter().all(|range| gap.1 <= range.0 || gap.0 >= range.1), "gap {gap:?} overlaps {ranges:?}");
            }
        }
    }

    /// The guard that stops the tier serving an aggregate built from a partition
    /// that has since moved.
    #[test_case::test_case(&[Some(100)], Some(100), true ; "single slice, partition unchanged")]
    #[test_case::test_case(&[Some(100), Some(100)], Some(100), true ; "every slice witnessed the same partition")]
    #[test_case::test_case(&[Some(100)], Some(150), false ; "rows arrived after the build: the 08-20 shape")]
    #[test_case::test_case(&[Some(100)], Some(90), false ; "rows REMOVED after the build — dedup and vacuum shrink num_records, so the check is two-sided")]
    #[test_case::test_case(&[Some(100), Some(150)], Some(150), false ; "slices disagree with each other: one was built before a change")]
    #[test_case::test_case(&[None], Some(100), false ; "a slice written before the tag cannot be verified, so it is refused")]
    #[test_case::test_case(&[Some(100), None], Some(100), false ; "one unverifiable slice condemns the date")]
    #[test_case::test_case(&[], Some(100), false ; "no slices cover the date")]
    #[test_case::test_case(&[Some(100)], None, false ; "the source partition reports no row count")]
    fn slice_coverage_is_trusted_only_when_every_witness_matches_the_partition_now(witnesses: &[Option<u64>], current: Option<u64>, trusted: bool) {
        assert_eq!(slice_coverage_agrees(witnesses, current), trusted);
    }

    /// One live file, spelled the way a Delta add action does: `max_ts` inclusive.
    fn file(rows: u64, min_ts: i64, max_ts: i64) -> SourceFile {
        SourceFile { min_ts: Some(min_ts), max_ts: Some(max_ts), rows }
    }

    /// The scenario every case below is a transition of: a slice covering
    /// `[0, 600)` of a date whose live files at build time were `A[0,299]` and
    /// `B[300,599]`, 100 physical rows each, of which 180 are logically distinct.
    /// `C[700,900]` is later-in-the-day ingest no slice of this build claimed.
    const BOUND: i64 = 600;

    #[test_case::test_case(
        Some(SliceWitness::Physical(200)), &[file(100, 0, 299), file(100, 300, 599)], None, WitnessVerdict::Valid
        ; "v1 baseline: nothing moved")]
    #[test_case::test_case(
        Some(SliceWitness::Physical(200)), &[file(100, 0, 299), file(100, 300, 599), file(50, 700, 900)], None, WitnessVerdict::Stale
        ; "THE grew defect: hour-23 ingest voids an hour-00 slice under the v1 whole-partition witness")]
    #[test_case::test_case(
        Some(SliceWitness::PhysicalBelow { rows: 200, bound: BOUND }), &[file(100, 0, 299), file(100, 300, 599), file(50, 700, 900)], None, WitnessVerdict::Valid
        ; "and the bounded witness survives it — ingest past covered_through is not this slice's business")]
    #[test_case::test_case(
        Some(SliceWitness::Physical(200)), &[file(200, 0, 599)], None, WitnessVerdict::Valid
        ; "benign bin-pack compaction preserves num_records, so even v1 survives it")]
    #[test_case::test_case(
        Some(SliceWitness::PhysicalBelow { rows: 200, bound: BOUND }), &[file(200, 0, 599)], None, WitnessVerdict::Valid
        ; "benign bin-pack compaction under the bounded witness")]
    #[test_case::test_case(
        Some(SliceWitness::Physical(200)), &[file(180, 0, 599)], None, WitnessVerdict::Stale
        ; "benign DEDUP collapses 20 merge-on-read versions: physical witnesses call a correct slice stale")]
    #[test_case::test_case(
        Some(SliceWitness::Physical(180)), &[file(180, 0, 599)], None, WitnessVerdict::Valid
        ; "carry-forward: maintenance restamps the witness it knowingly invalidated, and the same slice is valid again")]
    #[test_case::test_case(
        Some(SliceWitness::Logical { rows: 180, lo: 0, hi: BOUND }), &[file(180, 0, 599)], Some((0, BOUND, 180)), WitnessVerdict::Valid
        ; "the logical witness needs no carry-forward: dedup cannot change what it counts")]
    #[test_case::test_case(
        Some(SliceWitness::PhysicalBelow { rows: 200, bound: BOUND }), &[file(100, 0, 299), file(100, 300, 599), file(10, 100, 200)], None, WitnessVerdict::Stale
        ; "genuine LATE ingest inside the covered range is stale, which is the whole point of keeping a witness")]
    #[test_case::test_case(
        Some(SliceWitness::Logical { rows: 180, lo: 0, hi: BOUND }), &[file(190, 0, 599)], Some((0, BOUND, 190)), WitnessVerdict::Stale
        ; "genuine late ingest under the logical witness")]
    #[test_case::test_case(
        Some(SliceWitness::PhysicalBelow { rows: 200, bound: BOUND }), &[file(90, 0, 299), file(100, 300, 599)], None, WitnessVerdict::Stale
        ; "a DML DELETE inside the covered range is stale under the bounded witness")]
    #[test_case::test_case(
        Some(SliceWitness::Logical { rows: 180, lo: 0, hi: BOUND }), &[file(170, 0, 599)], Some((0, BOUND, 170)), WitnessVerdict::Stale
        ; "a DML DELETE inside the covered range is stale under the logical witness")]
    #[test_case::test_case(
        Some(SliceWitness::PhysicalBelow { rows: 200, bound: BOUND }), &[file(100, 0, 299), file(150, 400, 800)], None, WitnessVerdict::Unverifiable
        ; "STRADDLE POISON: a file spanning the bound cannot be split by arithmetic, so it refuses instead of guessing")]
    #[test_case::test_case(
        Some(SliceWitness::PhysicalBelow { rows: 200, bound: BOUND }), &[file(250, 0, 900)], None, WitnessVerdict::Unverifiable
        ; "THE COST of that rule: a day packed to one file per date straddles every slice bound and reads unverifiable")]
    #[test_case::test_case(
        Some(SliceWitness::PhysicalBelow { rows: 200, bound: BOUND }), &[SourceFile { min_ts: None, max_ts: None, rows: 200 }], None, WitnessVerdict::Unverifiable
        ; "a file with no timestamp statistic cannot be placed against the bound")]
    #[test_case::test_case(
        Some(SliceWitness::Logical { rows: 180, lo: 0, hi: BOUND }), &[file(180, 0, 599)], None, WitnessVerdict::Unverifiable
        ; "a logical witness with no resident index is unverifiable, never assumed fresh")]
    #[test_case::test_case(
        Some(SliceWitness::Logical { rows: 180, lo: 0, hi: BOUND }), &[file(180, 0, 599)], Some((0, 300, 180)), WitnessVerdict::Unverifiable
        ; "a count over a DIFFERENT window is not evidence about this slice, even when the numbers agree")]
    #[test_case::test_case(None, &[file(200, 0, 599)], None, WitnessVerdict::Unverifiable ; "no witness at all")]
    #[test_case::test_case(Some(SliceWitness::Physical(200)), &[], None, WitnessVerdict::Stale ; "an emptied partition is a disagreement, not an absence")]
    fn witness_survives_benign_maintenance_and_still_catches_real_change(
        witness: Option<SliceWitness>, files: &[SourceFile], logical: Option<(i64, i64, u64)>, expected: WitnessVerdict,
    ) {
        assert_eq!(verify_slice_witness(witness, LiveSource { files: Some(files), logical }), expected);
    }

    #[test]
    fn hybrid_branch_count_includes_rollup_and_raw_ranges() {
        let ranges = vec![(10, 20), (30, 40), (50, 60)];
        assert_eq!(hybrid_branch_count(0, 70, &ranges), 7);
        assert_eq!(hybrid_branch_count(10, 60, &ranges), 5);
    }

    /// The buffer horizon caps EVERY interval, not just the last one: a row still
    /// in the MemBuffer is missing from every rollup partition.
    #[test]
    fn the_buffer_horizon_caps_every_interval() {
        const DAY: i64 = 86_400_000_000;
        let grain = 3_600_000_000;
        let covered = [(0, 2 * DAY), (2 * DAY, 4 * DAY)];
        let intervals = interiors(0, 4 * DAY, grain, 3 * DAY, &covered);
        assert!(intervals.iter().all(|(_, end)| *end <= 3 * DAY), "nothing may reach past the horizon: {intervals:?}");
    }

    /// The rebuilt hours and the carried-forward hours must PARTITION the day:
    /// a gap silently drops buckets from the rollup, an overlap double-counts
    /// them, and neither is visible from the read side — the partition still
    /// looks like a complete day.
    #[test]
    fn rebuilt_and_carried_forward_hours_partition_the_day() {
        const DAY: i64 = 86_400_000_000;
        for day_start in [0_i64, 1_754_784_000_000_000, -DAY] {
            for hours in [1u32, 0b101, 1 << 23, 0xFF_FF00, ALL_HOURS, 0b1010_1010_1010_1010_1010_1010] {
                let ranges = dirty_ranges(day_start, hours);
                let covered: i64 = ranges.iter().map(|(start, end)| end - start).sum();
                assert_eq!(covered, i64::from(hours.count_ones()) * 3_600_000_000, "ranges must cover exactly the marked hours");
                // Merged, disjoint and ascending — the SQL ORs them, so an
                // overlap would double-count a bucket.
                for pair in ranges.windows(2) {
                    assert!(pair[0].1 < pair[1].0, "ranges must be disjoint and non-adjacent after merging: {ranges:?}");
                }
                assert!(ranges.iter().all(|(start, end)| start < end && *start >= day_start && *end <= day_start + DAY), "{ranges:?}");
            }
        }
        assert!(dirty_ranges(0, 0).is_empty(), "nothing dirty must rebuild nothing");
        assert_eq!(dirty_ranges(0, ALL_HOURS), vec![(0, DAY)], "a fully dirty day must merge to one range");
    }

    /// A filter's canonical form must not depend on which Arrow string scalar the
    /// planner happened to produce.
    #[test]
    fn a_string_literal_canonicalizes_the_same_whatever_its_arrow_type() {
        use datafusion::{logical_expr::Expr, scalar::ScalarValue};
        let literal = |value: ScalarValue| canonical(&Expr::Literal(value, None));
        let utf8 = literal(ScalarValue::Utf8(Some("server".into())));
        assert_eq!(utf8, literal(ScalarValue::Utf8View(Some("server".into()))), "Utf8 and Utf8View must agree");
        assert_eq!(utf8, literal(ScalarValue::LargeUtf8(Some("server".into()))), "LargeUtf8 must agree too");
        assert_ne!(utf8, literal(ScalarValue::Utf8(Some("client".into()))), "different values must still differ");
        // Non-string scalars keep their type, so an integer cannot collide with
        // a string that merely prints the same.
        assert_ne!(literal(ScalarValue::Int64(Some(1))), literal(ScalarValue::Utf8(Some("1".into()))));
    }

    /// A matcher that only accepts a bare aggregate root would never fire:
    /// `ORDER BY ... DESC` sits above the aggregate on real dashboard queries.
    #[tokio::test]
    async fn an_order_by_above_the_aggregate_survives_the_substitution() {
        let state = session().await;
        let sql = format!(
            "SELECT resource___service___name, COUNT(*) AS c FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1 ORDER BY 1 DESC LIMIT 10"
        );
        let (rebuilt, _) = assert_substitutes(&state, &sql, None).await;
        // The optimizer folds the LIMIT into the Sort's `fetch`, so the Sort at
        // the root carries both. Losing either returns rows in rollup order.
        let datafusion::logical_expr::LogicalPlan::Sort(sort) = &rebuilt else { panic!("the ORDER BY must still be on top: {rebuilt}") };
        assert_eq!(sort.fetch, Some(10), "the LIMIT folded into the Sort must survive too");
    }

    /// `HAVING` plans to a `Filter` between the aggregate and the projection;
    /// dropping it would return the rows the query excluded.
    #[tokio::test]
    async fn a_having_clause_still_filters_the_rewritten_plan() {
        let state = session().await;
        let sql = format!("SELECT kind, COUNT(*) AS c FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW} GROUP BY 1 HAVING COUNT(*) > 0");
        let (rebuilt, _) = assert_substitutes(&state, &sql, None).await;
        assert!(
            rebuilt.exists(|node| Ok(matches!(node, datafusion::logical_expr::LogicalPlan::Filter(_)))).expect("walk"),
            "the HAVING filter must survive: {rebuilt}"
        );
    }

    /// An aggregate no spec can serve must reach `rollup_miss`; a plan that
    /// simply is not our business must stay uncounted, or every ordinary SELECT
    /// would pollute the counter.
    #[tokio::test]
    async fn an_unsupported_aggregate_is_counted_but_an_unrelated_query_is_not() {
        let state = session().await;
        // The window is deliberately wide enough for every tier, or the reported
        // reason would be the coarsest tier's `TinyInterior` instead.
        let stddev = format!(
            "SELECT stddev(duration) AS s FROM {SOURCE} WHERE project_id = 'project' \
               AND timestamp >= to_timestamp_micros(0) AND timestamp < to_timestamp_micros(864000000000)"
        );
        assert_eq!(
            route_for(&state, &stddev).await.err(),
            Some(MissReason::NonDecomposableAggregate),
            "an aggregate over a rollup source that no spec can serve must be visible"
        );
        let unrelated = route_for(&state, &format!("SELECT kind FROM {SOURCE} WHERE project_id = 'project' AND {WINDOW}")).await;
        assert!(matches!(unrelated, Ok(None)), "a non-aggregate query must not be counted as a miss: {unrelated:?}");
    }

    /// `project_id = <column>` must not be consumed and dropped, or the rollup
    /// answers without a predicate the raw query enforces.
    #[tokio::test]
    async fn a_non_literal_project_id_predicate_is_not_silently_dropped() {
        let route = route_alone(&format!("SELECT COUNT(*) FROM {SOURCE} WHERE project_id = name AND project_id = 'project' AND {WINDOW}")).await;
        assert!(matches!(route, Err(MissReason::UnknownFilter) | Ok(None)), "must not route while ignoring `project_id = name`: {route:?}");
    }

    /// The aggregate batch a rollup build hands to the shapers: `timestamp` and
    /// every declared dimension and measure, one row per `(micros, dimension
    /// value, digest bytes, integer measure)`. `projects` prepends the
    /// `project_id` column the cohort shaper needs and the single-project one
    /// must not see.
    fn aggregate_batch(spec: &RollupSpec, projects: Option<&[&str]>, rows: &[(i64, &str, &[u8], i64)]) -> RecordBatch {
        let mut fields: Vec<Arc<Field>> = Vec::new();
        let mut columns: Vec<arrow::array::ArrayRef> = Vec::new();
        if let Some(projects) = projects {
            fields.push(Arc::new(Field::new("project_id", DataType::Utf8, false)));
            columns.push(Arc::new(StringArray::from(projects.iter().map(|project| Some(*project)).collect::<Vec<_>>())));
        }
        fields.push(Arc::new(Field::new("timestamp", DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())), false)));
        columns.push(Arc::new(TimestampMicrosecondArray::from(rows.iter().map(|row| row.0).collect::<Vec<_>>()).with_timezone("UTC")));
        fields.extend(spec.dimensions.iter().map(|name| Arc::new(Field::new(name, DataType::Utf8, true))));
        let dims: Vec<Option<&str>> = rows.iter().map(|row| Some(row.1)).collect();
        columns.extend(spec.dimensions.iter().map(|_| Arc::new(StringArray::from(dims.clone())) as arrow::array::ArrayRef));
        fields.extend(spec.measures.iter().map(|measure| {
            Arc::new(Field::new(&measure.name, if measure.agg == "tdigest" { DataType::Binary } else { DataType::Int64 }, measure.agg != "count"))
        }));
        columns.extend(spec.measures.iter().map(|measure| {
            if measure.agg == "tdigest" {
                Arc::new(BinaryArray::from(rows.iter().map(|row| Some(row.2)).collect::<Vec<_>>())) as arrow::array::ArrayRef
            } else {
                Arc::new(Int64Array::from(rows.iter().map(|row| Some(row.3)).collect::<Vec<_>>())) as arrow::array::ArrayRef
            }
        }));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("aggregate batch")
    }

    /// The first value of a shaped batch's `column`, which the shapers always
    /// write as a `StringViewArray`.
    fn utf8(batch: &RecordBatch, column: &str) -> String {
        batch.column_by_name(column).expect("column").as_any().downcast_ref::<StringViewArray>().expect("utf8 column").value(0).to_owned()
    }

    #[test]
    fn shaped_batches_preserve_binary_measure_and_generation() {
        let spec = spec();
        let input = aggregate_batch(&spec, None, &[(1_000_000, "value", &[1_u8, 2, 3][..], 1)]);
        let output = to_rollup_batches(&spec, SOURCE, "project", "1970-01-01", "generation-a", std::slice::from_ref(&input)).expect("shape rollup");
        let other = to_rollup_batches(&spec, SOURCE, "project", "1970-01-01", "generation-b", &[input]).expect("shape rollup");
        let batch = output.first().expect("one output batch");
        assert_eq!(utf8(batch, "rollup_generation"), "generation-a");
        let digest = batch.column_by_name("server_duration_digest").expect("digest");
        assert_eq!(digest.data_type(), &DataType::Binary);
        assert_eq!(digest.as_any().downcast_ref::<BinaryArray>().expect("binary digest").value(0), &[1, 2, 3]);
        assert_ne!(utf8(batch, "id"), utf8(&other[0], "id"), "generations must not share a dedup identity");
    }

    #[test]
    fn cohort_batch_shaping_preserves_project_generations() {
        let spec = spec();
        let input = aggregate_batch(&spec, Some(&["project-b", "project-a"]), &[(2_000_000, "b", &[2_u8][..], 2), (1_000_000, "a", &[1_u8][..], 1)]);
        let generations =
            std::collections::HashMap::from([("project-a".to_string(), "generation-a".to_string()), ("project-b".to_string(), "generation-b".to_string())]);
        let mut columns = input.columns().to_vec();
        let col = input.schema().index_of("project_id").unwrap();
        columns[col] = arrow::compute::cast(&columns[col], &DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))).unwrap();
        let input = RecordBatch::try_from_iter(input.schema().fields().iter().map(|f| f.name().as_str()).zip(columns)).unwrap();
        assert!(to_rollup_batches_by_project(&spec, SOURCE, "1970-01-01", &HashMap::new(), std::slice::from_ref(&input), false).is_err());
        let output = to_rollup_batches_by_project(&spec, SOURCE, "1970-01-01", &generations, &[input], false).expect("shape cohort");
        for (project, generation) in [("project-a", "generation-a"), ("project-b", "generation-b")] {
            assert_eq!(utf8(&output[project][0], "project_id"), project);
            assert_eq!(utf8(&output[project][0], "rollup_generation"), generation);
        }
    }
}

#[cfg(test)]
mod rows_below_tests {
    use super::{carried_witness, rows_below};

    /// A strip of one file holding 10 physical rows, 4 of them masked, now live as
    /// a 6-row output beside a 5-row neighbour. Returns the carried witness.
    #[test_case::test_case(15, (Some(500), Some(500)), 1_000 => Some(11) ; "below the bound: carried by the masked rows")]
    #[test_case::test_case(11, (Some(500), Some(500)), 1_000 => None ; "a witness taken after the commit is not carried twice")]
    #[test_case::test_case(16, (Some(500), Some(500)), 1_000 => None ; "a stale witness is never made valid")]
    #[test_case::test_case(5, (Some(1_500), Some(1_500)), 1_000 => Some(5) ; "above the bound: the bounded witness does not move")]
    #[test_case::test_case(5, (Some(1_500), Some(900)), 1_000 => Some(11) ; "a straddler's output that shrank below the bound joins it")]
    #[test_case::test_case(15, (Some(1_500), Some(900)), i64::MAX => Some(11) ; "the whole-partition witness falls by exactly the masked rows")]
    fn a_rewrite_carries_only_the_witness_it_proved(held: u64, (input_max, output_max): (Option<i64>, Option<i64>), bound: i64) -> Option<u64> {
        carried_witness(held, &[(output_max, 6), (Some(100), 5)], &[(input_max, 10)], &[(output_max, 6)], bound)
    }

    /// The rescue's whole soundness argument is that this rule matches
    /// `partition_stats_bounded` exactly: excluded iff the max timestamp is KNOWN
    /// and reaches the bound. Prod measured 96.8% of rollup staleness as ingest
    /// past the build's own bound — rows this sum, by construction, cannot see.
    #[test_case::test_case(&[(Some(500), 10), (Some(1_500), 90)], 1_000 => Some(10) ; "a tail append past the bound is invisible")]
    #[test_case::test_case(&[(Some(999), 10)], 1_000 => Some(10) ; "a file ending just below the bound counts")]
    #[test_case::test_case(&[(Some(1_000), 10)], 1_000 => Some(0) ; "max == bound is excluded: the write side tests hi >= bound")]
    #[test_case::test_case(&[(None, 10), (Some(500), 5)], 1_000 => Some(15) ; "a file with no statistics is COUNTED, matching the write side")]
    #[test_case::test_case(&[], 1_000 => Some(0) ; "no files sum to zero, which still compares")]
    fn the_read_rule_matches_the_write_rule(files: &[(Option<i64>, i64)], bound: i64) -> Option<u64> {
        rows_below(files, bound)
    }

    /// A straddler is excluded WHOLESALE — never split by arithmetic — which is
    /// what lets compaction across the bound read as stale (a rebuild) rather
    /// than as a silently wrong partial count.
    #[test]
    fn a_straddling_file_is_excluded_wholesale() {
        // min far below the bound is irrelevant: only max decides.
        assert_eq!(rows_below(&[(Some(2_000), 100), (Some(500), 7)], 1_000), Some(7));
    }
}
