//! Searches in-window sidecar indexes and unions their hits.
//!
//! Disk cache layout (under `cache_root`):
//!   tantivy_cache/{table}/{project_id}/{file_uuid}/  (extracted index dir)
//!
//! Blob paths are immutable, so cached dirs are never stale — only evicted
//! (see [`TantivySearchService::reap_disk_cache`], which bounds the tree since
//! object-store GC cannot see it).

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    ops::Bound,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime},
};

use anyhow::{Context, Result, anyhow};
use dashmap::{DashMap, DashSet};
use futures::{StreamExt, TryStreamExt};
use itertools::{Either, Itertools};
use lru::LruCache;
use object_store::{ObjectStore, ObjectStoreExt, path::Path as ObjPath};
use parking_lot::Mutex;
use tantivy::{Index, IndexReader};

use crate::tantivy::{
    MANIFEST_SHARD_FETCHES, Manifest, ManifestRoot, ManifestShard, SCHEMA_VERSION, ShardDates,
    histogram::Membership,
    udf::{PredNode, TextMatchPred},
    upsert_manifest,
};

/// Per-phase timings and counts for one process's tantivy read path, surfaced
/// via `timefusion_stats`. Sums and counts only; they divide into means.
#[derive(Debug, Default)]
pub struct SearchStats {
    pub histogram_snapshots: AtomicU64,
    pub histogram_delta_cache_hits: AtomicU64,
    pub histogram_parquet_prepares: AtomicU64,
    pub histogram_unique_partitions: AtomicU64,
    pub manifest_loads: AtomicU64,
    pub manifest_load_us: AtomicU64,
    pub manifest_hits: AtomicU64,
    pub blob_fetches: AtomicU64,
    pub blob_fetch_us: AtomicU64,
    /// Bytes downloaded by whole-blob installs; what range reads exist to shrink.
    pub blob_fetch_bytes: AtomicU64,
    /// Ranged reads of bundles in place of whole-blob installs.
    pub range_reads: AtomicU64,
    pub range_hedges: AtomicU64,
    pub range_hedge_wins: AtomicU64,
    pub range_read_bytes: AtomicU64,
    /// Bundle ranges served by the disk cache instead of the object store.
    pub range_disk_hits: AtomicU64,
    pub range_disk_hit_bytes: AtomicU64,
    /// `range_read_bytes` by index file kind; the rest is everything else.
    pub range_read_fast_bytes: AtomicU64,
    pub range_read_terms_bytes: AtomicU64,
    pub range_read_store_bytes: AtomicU64,
    /// Positions: what phrase queries over installs that left them remote cost.
    pub range_read_pos_bytes: AtomicU64,
    pub phrase_pruned: AtomicU64,
    pub phrase_indexes_reduced: AtomicU64,
    pub bundle_opens: AtomicU64,
    /// Per-index searches running at once, and the most ever; 1 means the fan-out serialized.
    pub parallel_searches: AtomicU64,
    pub parallel_searches_peak: AtomicU64,
    pub index_opens: AtomicU64,
    pub index_open_us: AtomicU64,
    pub reader_hits: AtomicU64,
    pub searches: AtomicU64,
    pub search_us: AtomicU64,
    /// Indexes consulted across all queries; divided by `queries`, this is
    /// indexes-per-query.
    pub indexes_searched: AtomicU64,
    pub queries: AtomicU64,
    /// Hits actually materialized (doc-store reads) by prefilter searches.
    /// The fat-needle abort must keep this O(max_hits), never O(matches).
    pub hits_materialized: AtomicU64,
    /// Extracted-index dirs seeded by the indexer at publish time.
    pub cache_seeded: AtomicU64,
    pub cache_seed_failures: AtomicU64,
    /// Turning the manifest into the work list (schema scan, time-prune,
    /// `covered_files` union), all of which walk every entry.
    pub plans: AtomicU64,
    pub plan_us: AtomicU64,
    /// Per-index setup preceding the search proper; `search_us` starts after it.
    pub prepares: AtomicU64,
    pub prepare_us: AtomicU64,
    /// Wall time of the whole fan-out. `fanout_us - prepare_us - search_us` is
    /// the result-merge bookkeeping, which no other counter can see.
    pub fanouts: AtomicU64,
    pub fanout_us: AtomicU64,
    /// Background installs queued by prefilter searches refused as cold, and
    /// those dropped because the warm queue was full.
    pub cold_warms_spawned: AtomicU64,
    pub cold_warms_dropped: AtomicU64,
    /// Cold in-window indexes a search left out while its warm ones still pruned.
    pub cold_indexes_left_raw: AtomicU64,
    pub over_cap_indexes_left_raw: AtomicU64,
}

impl SearchStats {
    /// Race one extra copy of a stalled, small immutable GET. A failed
    /// second attempt must never cancel a working first one.
    async fn read_range(&self, store: &dyn ObjectStore, path: &ObjPath, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        static EXTRA: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(4);
        let get = || async {
            Self::add(&self.range_reads, 1);
            Self::add(&self.range_read_bytes, range.end - range.start);
            let bytes = store.get_range(path, range.clone()).await.map_err(std::io::Error::other)?;
            if bytes.len() as u64 != range.end - range.start {
                return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "short index range"));
            }
            Ok(bytes)
        };
        let first = get();
        tokio::pin!(first);
        if range.end - range.start > 1 << 20 {
            return first.await;
        }
        if let Ok(result) = tokio::time::timeout(Duration::from_millis(750), &mut first).await {
            return result;
        }
        let Ok(_permit) = EXTRA.try_acquire() else { return first.await };
        Self::add(&self.range_hedges, 1);
        let second = get();
        tokio::pin!(second);
        tokio::select! {
            biased;
            result = &mut first => if result.is_ok() { result } else { second.await },
            result = &mut second => if result.is_ok() {
                Self::add(&self.range_hedge_wins, 1);
                result
            } else { first.await },
        }
    }

    fn disk_hit(&self, len: u64) {
        Self::add(&self.range_disk_hits, 1);
        Self::add(&self.range_disk_hit_bytes, len);
    }

    fn warm(&self, searcher: &Searcher, query: &mut Box<dyn Query>, fanout: usize, local_postings: bool) -> Result<bool> {
        use super::hotcache::{Warm, warm};
        match warm(searcher, &**query, fanout, local_postings)? {
            Warm::Miss => {
                self.phrase_pruned.fetch_add(1, Ordering::Relaxed);
                return Ok(false);
            }
            Warm::Reduced(reduced) => {
                self.phrase_indexes_reduced.fetch_add(1, Ordering::Relaxed);
                *query = reduced;
            }
            Warm::Exact => {}
        }
        Ok(true)
    }

    fn add(c: &AtomicU64, n: u64) {
        c.fetch_add(n, Ordering::Relaxed);
    }
    /// Record an elapsed duration against a (count, micros) pair.
    fn timed(count: &AtomicU64, micros: &AtomicU64, started: Instant) {
        Self::add(count, 1);
        Self::add(micros, started.elapsed().as_micros() as u64);
    }
}

#[derive(Debug)]
pub struct SearchResult {
    pub hits: Vec<Hit>,
    /// In-window rows covered by queried manifest entries; an entry with no match
    /// anywhere counts all its rows, which skips the window count and hides no match.
    pub indexed_rows: u64,
    /// Files covered by every successful entry, including time-pruned entries.
    pub covered_files: HashSet<String>,
    /// Covered files proven to have no hits and safe to skip.
    pub zero_hit_files: HashSet<String>,
    /// Matching row ordinals for single-file, parquet-ordered indexes.
    pub row_selections: HashMap<String, Vec<u64>>,
    /// Whether an in-window index lacks a queried field, requiring a full scan.
    pub field_coverage_gap: bool,
}

/// One file and its winner mask, captured by the query's visibility resolver.
/// The entry is pinned by the caller, not refreshed from the manifest TTL cache.
pub struct HistogramFile<'a> {
    pub table_root: &'a url::Url,
    pub manifest_key: &'a str,
    pub entry: &'a ManifestEntry,
    pub source_file: &'a str,
    pub visible: arrow::buffer::BooleanBuffer,
}

/// All inputs are retained from one resolved query view, with memory last.
pub struct HistogramSnapshot<'a> {
    pub table_root: &'a url::Url,
    pub files: &'a [super::visibility::SnapshotFile],
    pub manifest: &'a Manifest,
    pub rows: &'a super::visibility::ResolvedSnapshot,
}

#[derive(Default)]
pub struct HistogramSnapshotResult {
    pub counts: std::collections::BTreeMap<i64, u64>,
    pub indexed_sources: usize,
    pub scanned_sources: usize,
    pub index_errors: Vec<anyhow::Error>,
}

/// A project's manifest root and the shards read through it, each stamped with its load time.
#[derive(Debug, Default)]
struct CachedManifest {
    root: Option<(Instant, Arc<ManifestRoot>)>,
    shards: HashMap<String, (Instant, Arc<ManifestShard>)>,
}

#[derive(Debug)]
pub struct TantivySearchService {
    pub object_store: Arc<dyn ObjectStore>,
    pub cache_root: PathBuf,
    pub config: Arc<TantivyConfig>,
    pub stats: Arc<SearchStats>,
    readers: Mutex<LruCache<PathBuf, (Index, IndexReader)>>,
    /// TTL cache of parsed manifest shards, keyed (table, project). Per-service
    /// (not global) so distinct object stores never cross-contaminate.
    manifests: DashMap<(String, String), CachedManifest>,
    block_cache: super::hotcache::BlockCache,
    /// Disk tier under `block_cache`: bundles are immutable (every publish takes a fresh
    /// generation path), so their ranges survive restarts there.
    disk_cache: Option<Arc<crate::storage::SharedFoyerCache>>,
    /// Last time each cache dir was served to a query — the reaper's recency
    /// signal, since mmap reads don't reliably move a directory's atime. Dirs
    /// absent here fall back to dir mtime, which is their unpack time.
    last_used: DashMap<PathBuf, SystemTime>,
    /// Bounds cold-cache installs independently of `search_concurrency`, so a
    /// wide cold search cannot hold dozens of downloads + unpacks at once.
    install_permits: Arc<tokio::sync::Semaphore>,
    /// Per-dir install lock: concurrent misses on one blob fetch it once.
    installing: DashMap<PathBuf, Arc<tokio::sync::Mutex<()>>>,
    /// Predicates whose search recently overflowed `max_hits`, with the narrowest overlapping window
    /// that did. A common value (`status_code = 'ERROR'`) overflows on every wide query of a
    /// busy project — after paying for every cold blob download in the window — while a
    /// narrower or disjoint window of the same predicate may still fit. A search the caller
    /// declined as unselective (`kind IN (...)` matching nearly every span) is remembered
    /// the same way; the value carries the reason the memo answers with.
    cap_exceeded: DashMap<CapKey, CachedRefusal>,
    /// Background warms queued or running, keyed by cache dir so a hot cold
    /// window queues each blob once however many queries see it cold.
    warming: DashMap<PathBuf, ()>,
    /// Bounds queued background warms; a full queue drops the warm.
    warm_queue: Arc<tokio::sync::Semaphore>,
    /// Background warms that may hold an install permit at once, leaving the
    /// rest of `install_permits` to installs a caller is waiting on.
    warm_permits: tokio::sync::Semaphore,
}

type CapKey = (String, String, PredNode, usize, bool);

#[derive(Debug)]
struct CachedRefusal {
    since: Instant,
    time_range: Option<(i64, i64)>,
    reason: &'static str,
}

const HIT_CAP: usize = 1_000_000;
const MAX_CONCURRENT_INSTALLS: usize = 4;
const MAX_CONCURRENT_WARMS: usize = 2;
const MAX_QUEUED_WARMS: usize = 64;
/// Conversions in flight; each holds one packed bundle (up to ~1.4 GB) in memory.
const BUNDLE_CONVERSIONS: usize = 2;
const CAP_EXCEEDED_TTL: Duration = Duration::from_secs(600);

/// Index entries a rewrite may carry onto its output before it is rebuilt as one. Today's
/// partition stays below the packing target, so the backfill never consolidates it: at 8,
/// 33 files of one project were searched as 260 indexes. Hot-tail outputs are small, so a
/// rebuild is cheap.
const MAX_CARRIED_ENTRIES: usize = 2;
/// Indexed docs per live output row a merged index may reach before a rebuild resets it.
const MAX_MERGED_DRIFT: u64 = 2;
/// Source docs one remap merge may key: 16 bytes per source row plus 32 per output row, so
/// ~190 MB at the cap, times the backfill's build concurrency (6 in prod).
const MAX_REMAP_ROWS: u64 = 4_000_000;

pub(crate) const PREFILTER_WINDOW_US: i64 = 3_600_000_000;

fn window_width(time_range: Option<(i64, i64)>) -> u64 {
    time_range.map_or(u64::MAX, |(lo, hi)| hi.abs_diff(lo))
}

/// Whether a refusal remembered at width `remembered` answers a window of `width`. A
/// hybrid's edge window shrinks a little with every refresh, so a refusal also covers
/// windows within 10% narrower; a much narrower window may be selective and searches.
fn covers_width(remembered: u64, width: u64) -> bool {
    u128::from(width) * 10 >= u128::from(remembered) * 9
}

/// Keep the moving-window heuristic for overlapping searches. A distant window
/// can be selective even when it has the same width as a remembered refusal.
fn covers_window(remembered: Option<(i64, i64)>, requested: Option<(i64, i64)>) -> bool {
    if !covers_width(window_width(remembered), window_width(requested)) {
        return false;
    }
    match (remembered, requested) {
        (_, None) => true,
        (None, Some(_)) => false,
        (Some((a, b)), Some((c, d))) => {
            let (lo, hi) = (a.max(c), b.min(d));
            a <= b && c <= d && lo <= hi && covers_width(a.abs_diff(b).min(c.abs_diff(d)), lo.abs_diff(hi))
        }
    }
}

/// Outcome of one [`TantivySearchService::reap_disk_cache`] sweep.
#[derive(Debug, Default, Clone, Copy)]
pub struct ReapReport {
    pub dirs_scanned: usize,
    pub bytes_before: u64,
    pub dirs_removed: usize,
    pub bytes_removed: u64,
    pub errors: usize,
}

impl TantivySearchService {
    /// Combines indexed files, uncovered files, and memory using pinned winners.
    /// An unavailable sidecar falls back to the captured rows of that source.
    pub async fn histogram_snapshot(
        &self, table: &str, project_id: &str, window: super::histogram::HistogramWindow, membership: Option<&super::histogram::Membership>,
        snapshot: HistogramSnapshot<'_>,
    ) -> Result<HistogramSnapshotResult> {
        Self::record_histogram_snapshot(&self.stats);
        anyhow::ensure!(snapshot.rows.sources.len() == snapshot.files.len() + 1, "histogram snapshot must contain files followed by memory");
        anyhow::ensure!(snapshot.rows.winners.len() == snapshot.rows.sources.len(), "histogram snapshot is missing winner masks");
        let entries = snapshot.manifest.histogram_entries(snapshot.table_root, snapshot.files)?;
        let mut result = HistogramSnapshotResult::default();
        for (ordinal, (source, visible)) in snapshot.rows.sources.iter().zip(&snapshot.rows.winners).enumerate() {
            let file = entries.get(ordinal).and_then(Option::as_ref).map(|entry| HistogramFile {
                table_root: snapshot.table_root,
                manifest_key: entry.key,
                entry: entry.entry,
                source_file: &snapshot.files[ordinal].path,
                visible: visible.clone(),
            });
            let indexed = match file {
                Some(file) => self
                    .histogram_file(table, project_id, window, membership, file)
                    .await
                    .map_err(|error| result.index_errors.push(error.context(format!("histogram source {}", snapshot.files[ordinal].path))))
                    .ok(),
                None => None,
            };
            let counts = match indexed {
                Some(counts) => {
                    result.indexed_sources += 1;
                    counts
                }
                None => {
                    result.scanned_sources += 1;
                    crate::support::without_blocking_the_worker(|| window.count_rows(&source.batches, visible, membership))?
                }
            };
            crate::tantivy::histogram::merge_counts(&mut result.counts, counts)?;
        }
        Ok(result)
    }

    pub(crate) fn record_histogram_snapshot(stats: &SearchStats) {
        SearchStats::add(&stats.histogram_snapshots, 1);
        metrics::counter!("timefusion_tantivy_histogram_snapshots_total").increment(1);
    }

    pub fn new(object_store: Arc<dyn ObjectStore>, cache_root: PathBuf, config: Arc<TantivyConfig>) -> Self {
        Self {
            object_store,
            cache_root,
            readers: Mutex::new(LruCache::new(config.reader_cache_entries())),
            block_cache: super::hotcache::block_cache(config.timefusion_tantivy_block_cache_mb << 20),
            disk_cache: None,
            config,
            stats: Default::default(),
            manifests: DashMap::new(),
            last_used: DashMap::new(),
            install_permits: Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_INSTALLS)),
            installing: DashMap::new(),
            cap_exceeded: DashMap::new(),
            warming: DashMap::new(),
            warm_queue: Arc::new(tokio::sync::Semaphore::new(MAX_QUEUED_WARMS)),
            warm_permits: tokio::sync::Semaphore::new(MAX_CONCURRENT_WARMS),
        }
    }

    pub fn with_disk_cache(mut self, cache: Option<Arc<crate::storage::SharedFoyerCache>>) -> Self {
        self.disk_cache = cache;
        self
    }

    /// Single-predicate convenience used by tests/tools.
    pub async fn search(self: &Arc<Self>, table: &str, project_id: &str, field: &str, query_str: &str) -> Result<Option<Vec<Hit>>> {
        let node = PredNode::Leaf(TextMatchPred { column: field.to_string(), query: query_str.to_string() });
        Ok(self.search_with_stats(table, project_id, &node, usize::MAX, None).await?.map(|r| r.hits))
    }

    /// Returns buckets directly from one snapshot-bound sidecar.
    ///
    /// The caller must obtain `file.visible` from complete version resolution
    /// across its Delta/memory snapshot, or equivalent certification. Errors
    /// require canonical fallback for that same source snapshot.
    pub async fn histogram_file(
        &self, table: &str, project_id: &str, window: super::histogram::HistogramWindow, membership: Option<&super::histogram::Membership>,
        file: HistogramFile<'_>,
    ) -> Result<std::collections::BTreeMap<i64, u64>> {
        let entry = file.entry;
        let covered = match entry.covered_files.as_slice() {
            [source] => super::visibility::relative_source_path(file.table_root, source)?,
            _ => None,
        };
        anyhow::ensure!(entry.physical_ordinals() && covered.as_deref() == Some(file.source_file), "histogram requires exact single-file ordinal coverage");
        anyhow::ensure!(u64::try_from(file.visible.len())? == entry.rows, "histogram mask does not cover the physical source rows");
        let (index, searcher) = self.histogram_reader(table, project_id, file.manifest_key, entry).await?;
        crate::support::without_blocking_the_worker(|| {
            let query = match membership {
                Some(predicate) => predicate.query(&index.schema(), &entry.element_fields)?,
                None => Box::new(tantivy::query::AllQuery),
            };
            let visible = file.visible;
            window.search(&searcher, query, move |row| visible.value(row as usize))
        })
    }

    /// Checks physical candidates in an entry pinned by the captured manifest.
    /// A false result needs complete file coverage and memory checks at the caller.
    pub(crate) async fn histogram_file_has_matches(
        &self, table: &str, project_id: &str, window: super::histogram::HistogramWindow, membership: &super::histogram::Membership,
        entry: super::HistogramEntry<'_>,
    ) -> Result<bool> {
        let (index, searcher) = self.histogram_reader(table, project_id, entry.key, entry.entry).await?;
        crate::support::without_blocking_the_worker(|| window.has_physical_matches(&searcher, membership.query(&index.schema(), &entry.entry.element_fields)?))
    }

    async fn histogram_reader(&self, table: &str, project_id: &str, key: &str, entry: &ManifestEntry) -> Result<(Index, tantivy::Searcher)> {
        anyhow::ensure!(entry.schema_version == SCHEMA_VERSION && entry.error.is_none(), "histogram index is not usable");
        anyhow::ensure!(entry.physical_ordinals() && entry.covered_files.len() == 1, "histogram requires physical single-file coverage");
        let blob = entry.index.as_deref().context("histogram index is missing")?;
        let opened = self.open_index(table, project_id, file_uuid(key), blob, entry.bundle_head).await?;
        crate::support::without_blocking_the_worker(|| {
            let (index, reader) = self.opened(opened)?;
            let searcher = reader.searcher();
            anyhow::ensure!(searcher.num_docs() == entry.rows, "histogram index row count differs from its manifest");
            for segment in searcher.segment_readers().iter().filter(|s| s.num_docs() != 0) {
                let ordinals = super::Ordinals::of(&index, segment)?;
                anyhow::ensure!(ordinals.max_value() < entry.rows, "histogram index ordinal exceeds its physical source");
            }
            Ok((index, searcher))
        })
    }

    /// Search every usable in-window index with ONE combined boolean query
    /// per index and union the hits (indexes cover disjoint row sets).
    /// Hits, the cap and `indexed_rows` count only in-window docs.
    /// Aborts (returns `Ok(None)`) once cumulative hits exceed `max_hits` —
    /// the caller treats the result as "too noisy to push down" and falls
    /// back to full scan.
    ///
    /// `time_range` is the query's `[lo, hi]` timestamp window (micros), if any.
    /// Entries whose `[min,max]_timestamp_micros` can't overlap it are skipped
    /// without downloading their blob. Pruning is sound: a non-overlapping index
    /// only covers rows the query's own timestamp filter excludes anyway.
    ///
    /// Returns:
    /// - `Ok(None)` — no usable index, or hit cap exceeded.
    /// - `Ok(Some(SearchResult))` — search ran to completion within bounds.
    pub async fn search_with_stats(
        self: &Arc<Self>, table: &str, project_id: &str, node: &PredNode, max_hits: usize, time_range: Option<(i64, i64)>,
    ) -> Result<Option<SearchResult>> {
        Ok(self.search_detailed(table, project_id, node, max_hits, time_range, true).await?.ok())
    }

    /// Skip this predicate's search for overlapping equal-or-wider windows until the memo expires:
    /// the hits were too many to prune with. Always sound — the scan still evaluates
    /// the predicate itself.
    pub fn remember_unselective(&self, table: &str, project_id: &str, node: &PredNode, max_hits: usize, time_range: Option<(i64, i64)>) {
        self.remember_refusal(
            (table.to_string(), project_id.to_string(), node.clone(), max_hits, phrase_queries_enabled()),
            time_range,
            "low_selectivity_memo",
        );
    }

    fn remember_refusal(&self, key: CapKey, time_range: Option<(i64, i64)>, reason: &'static str) {
        if self.cap_exceeded.len() >= 4096 {
            self.cap_exceeded.retain(|_, e| e.since.elapsed() < CAP_EXCEEDED_TTL);
        }
        let mut e = self.cap_exceeded.entry(key).or_insert(CachedRefusal { since: Instant::now(), time_range, reason });
        let narrowest =
            if e.since.elapsed() < CAP_EXCEEDED_TTL && window_width(e.time_range) <= window_width(time_range) && covers_window(e.time_range, time_range) {
                e.time_range
            } else {
                time_range
            };
        *e = CachedRefusal { since: Instant::now(), time_range: narrowest, reason };
    }

    /// `search_with_stats`, but the `Err` says WHY it could not answer: the
    /// refusals want opposite fixes (backfill / bigger cap / reindex).
    ///
    /// Without `wait_for_cold`, an in-window index not installed locally is left out
    /// and warmed in the background: its files drop out of `covered_files`, so the
    /// scan reads them as if unindexed, with the predicate itself. The prefilter
    /// only accelerates that scan, so it must never wait on downloads. A window with
    /// no warm index at all is refused as `delta_cold_index`.
    pub async fn search_detailed(
        self: &Arc<Self>, table: &str, project_id: &str, node: &PredNode, max_hits: usize, time_range: Option<(i64, i64)>, wait_for_cold: bool,
    ) -> Result<std::result::Result<SearchResult, &'static str>> {
        let cap_key: CapKey = (table.to_string(), project_id.to_string(), node.clone(), max_hits, phrase_queries_enabled());
        if let Some(e) = self.cap_exceeded.get(&cap_key).filter(|e| e.since.elapsed() < CAP_EXCEEDED_TTL && covers_window(e.time_range, time_range)) {
            return Ok(Err(e.reason));
        }
        let cap_exceeded = |reason: &'static str| {
            self.remember_refusal(cap_key.clone(), time_range, "delta_cap_exceeded_memo");
            Ok(Err(reason))
        };
        let m = self.load_manifest_cached(table, project_id, time_range.and_then(|(lo, hi)| crate::tantivy::shard_dates(lo, hi))).await?;
        if m.entries.is_empty() {
            return Ok(Err("delta_no_index"));
        }
        let plan_started = Instant::now();
        let redundant = m.redundant_keys();
        let current = || m.entries.iter().filter(|(key, e)| e.schema_version == SCHEMA_VERSION && !redundant.contains(*key));
        // This API evaluates joined-text predicates. Element indexes require
        // their own exact-membership query; a field name alone is not coverage.
        if current().any(|(_, e)| {
            entry_overlaps(e.min_timestamp_micros, e.max_timestamp_micros, time_range) && node.columns().iter().any(|column| e.element_fields.contains(*column))
        }) {
            return Ok(Err("field_representation_mismatch"));
        }
        // Coverage ignores the time-prune below: a pruned entry still covers its
        // file, its rows are merely out of window (see SearchResult docs).
        let mut covered_files: HashSet<String> = current().filter(|(_, e)| usable_entry(e)).flat_map(|(_, e)| e.covered_files.iter().cloned()).collect();
        // Work item: (manifest key, blob_path, rows, entry covered_files, ordinals_valid, window, bundle_head).
        let mut work: Vec<_> = current()
            .filter_map(|(key, e)| {
                let (blob_path, window) = windowed_blob(e, time_range)?;
                Some((
                    key.clone(),
                    blob_path.to_string(),
                    e.rows,
                    e.covered_files.clone(),
                    e.physical_ordinals() && e.covered_files.len() == 1,
                    window,
                    e.bundle_head,
                ))
            })
            .collect();
        let local_only = !wait_for_cold && max_hits == 0;
        if !wait_for_cold {
            // On short attribute lookups, scanning small files costs less
            // than opening their indexes and then scanning the survivors.
            if time_range.is_some_and(|(lo, hi)| hi.saturating_sub(lo) < PREFILTER_WINDOW_US)
                && !work.is_empty()
                && work.iter().all(|(_, _, rows, ..)| *rows < 8192)
            {
                return Ok(Err("narrow_window"));
            }
            if local_only && work.iter().any(|(key, blob, ..)| !has_any_segment(&self.cache_dir(table, project_id, file_uuid(key), blob))) {
                return Ok(Err("narrow_window"));
            }
            let cold;
            (work, cold) = work.into_iter().partition(|(key, blob, .., bundle)| self.is_warm(table, project_id, key, blob, *bundle));
            if !cold.is_empty() {
                // All-or-nothing here made one cold day of a 30-day window full-scan all 30.
                cold.iter().flat_map(|(_, _, _, covered, ..)| covered).for_each(|file| _ = covered_files.remove(file));
                SearchStats::add(&self.stats.cold_indexes_left_raw, cold.len() as u64);
                self.warm_in_background(table, project_id, cold.into_iter().map(|(key, blob, .., bundle)| (key, blob, bundle.is_none())).collect());
                if work.is_empty() {
                    return Ok(Err("delta_cold_index"));
                }
            }
        }

        // One download+open+search task per index, SEARCH_CONCURRENCY-wide.
        // `None` hits = the index lacks a queried field (coverage gap).
        SearchStats::add(&self.stats.queries, 1);
        SearchStats::add(&self.stats.indexes_searched, work.len() as u64);
        SearchStats::timed(&self.stats.plans, &self.stats.plan_us, plan_started);
        // A guard, so the fan-out is charged on every early return too.
        let _fanout = scopeguard::guard(Instant::now(), |started| SearchStats::timed(&self.stats.fanouts, &self.stats.fanout_us, started));
        // One count budget for the whole fan-out: once the in-flight counts pass the cap the
        // result is refused anyway, so no further index materializes hits.
        // Only the scan can read uncovered files directly. Keep early refusal
        // for broad terms rather than paying for a second scan of most files.
        let raw_limit = if wait_for_cold { 0 } else { work.len() / 4 };
        let mut left_raw = 0;
        let counted = &Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fanout = work.len().min(self.config.search_concurrency());
        let mut tasks = futures::stream::iter(work.into_iter().map(|(key, blob_path, rows, entry_covered, ordinals_valid, window, bundle)| async move {
            let prepare_started = Instant::now();
            let opened = if local_only {
                Either::Right(self.cache_dir(table, project_id, file_uuid(&key), &blob_path))
            } else {
                self.open_index(table, project_id, file_uuid(&key), &blob_path, bundle).await?
            };
            let bundled = reads_by_range(&opened);
            let local_postings = opened.is_right();
            // The rest is synchronous, CPU-bound tantivy work that yields nowhere. On a
            // blocking thread of its own, not `block_in_place`: that parks this whole fan-out
            // task, so `buffer_unordered` ran the searches one at a time (30d: 377 x ~17 ms).
            let (me, node, counted) = (Arc::clone(self), node.clone(), Arc::clone(counted));
            tokio::task::spawn_blocking(move || {
                let running = me.stats.parallel_searches.fetch_add(1, Ordering::Relaxed) + 1;
                me.stats.parallel_searches_peak.fetch_max(running, Ordering::Relaxed);
                let _running = scopeguard::guard((), |()| _ = me.stats.parallel_searches.fetch_sub(1, Ordering::Relaxed));
                let uuid = file_uuid(&key);
                let (index, reader) = me.opened(opened).with_context(|| format!("open index {uuid}"))?;
                SearchStats::timed(&me.stats.prepares, &me.stats.prepare_us, prepare_started);
                let started = Instant::now();
                let out = match build_node_query(&index, &node)? {
                    PredsQuery::MissingField => Ok((None, rows, entry_covered, ordinals_valid)),
                    PredsQuery::Query(mut q) => {
                        let searcher = reader.searcher();
                        let excluded = bundled && !me.stats.warm(&searcher, &mut q, fanout, local_postings).with_context(|| format!("warm index {uuid}"))?;
                        // Match and count only in-window docs: a sealed-day index spans the whole
                        // day, so its whole-index count overflows the cap for a few-hour fringe
                        // of a busy project. Sound for the zero-hit/row-selection sets because
                        // the window is a superset of the scan's own timestamp filter, and
                        // merge-on-read versions share their row's timestamp.
                        let count = |q: &dyn Query| searcher.search(q, &tantivy::collector::Count).context("count");
                        let (q, rows, hits): (Box<dyn Query>, u64, usize) = match window {
                            _ if excluded => (q, rows, 0),
                            None => {
                                let hits = count(&*q)?;
                                (q, rows, hits)
                            }
                            // A whole-index miss needs neither the timestamp field nor another search.
                            Some(_) if count(&*q)? == 0 => (q, rows, 0),
                            Some((lo, hi)) => {
                                let range = ts_range(searcher.schema(), Bound::Included(lo), Bound::Included(hi))?;
                                let in_window = count(&*range)?;
                                let q = BooleanQuery::intersection(vec![q, range]);
                                let hits = count(&q)?;
                                (Box::new(q), in_window as u64, hits)
                            }
                        };
                        if hits > max_hits.min(HIT_CAP) {
                            Err(("delta_cap_exceeded_one_index", entry_covered))
                        } else if counted.fetch_add(hits, Ordering::Relaxed).saturating_add(hits) > max_hits {
                            Err(("delta_cap_exceeded_combined", entry_covered))
                        } else {
                            let hits = if hits == 0 { Vec::new() } else { query_with_searcher(&searcher, &*q, Some(hits))? };
                            SearchStats::add(&me.stats.hits_materialized, hits.len() as u64);
                            Ok((Some(hits), rows, entry_covered, ordinals_valid))
                        }
                    }
                };
                SearchStats::timed(&me.stats.searches, &me.stats.search_us, started);
                Ok::<_, anyhow::Error>(out)
            })
            .await?
        }))
        .buffer_unordered(self.config.search_concurrency());

        let mut all_hits: Vec<Hit> = Vec::new();
        let mut seen: HashSet<(i64, String)> = HashSet::new();
        let mut any_usable = false;
        let mut indexed_rows: u64 = 0;
        let mut field_coverage_gap = false;
        let mut zero_hit_files: HashSet<String> = HashSet::new();
        // Files covered by a hitting or field-gapped entry can never be
        // pruned, even if another (double-covering) entry saw zero hits.
        let mut unprunable_files: HashSet<String> = HashSet::new();
        let mut row_selections: HashMap<String, Vec<u64>> = HashMap::new();
        // Files where some covering entry can't express its hits as ordinals
        // — a partial selection would UNDER-select, so drop theirs entirely.
        let mut unselectable_files: HashSet<String> = HashSet::new();
        while let Some(res) = tasks.next().await {
            // Overflow: one index alone, or the fan-out's shared count, exceeds `max_hits`.
            let (hits, rows, entry_covered, ordinals_valid) = match res? {
                Ok(searched) => searched,
                Err(_) if local_only => return Ok(Err("narrow_window")),
                Err(("delta_cap_exceeded_one_index", files)) if left_raw < raw_limit && !files.is_empty() => {
                    left_raw += 1;
                    for uri in files {
                        covered_files.remove(&uri);
                    }
                    continue;
                }
                Err((reason, _)) => return cap_exceeded(reason),
            };
            let Some(hits) = hits else {
                // An index that can't answer a queried field is a coverage hole
                // `covered_files` can't see — the caller must skip the prefilter
                // rather than drop this file's matches.
                field_coverage_gap = true;
                unprunable_files.extend(entry_covered);
                continue;
            };
            indexed_rows = indexed_rows.saturating_add(rows);
            if ordinals_valid && hits.iter().all(|h| h.row_ordinal.is_some()) {
                // covered_files.len()==1 guaranteed by the work-item gate; the
                // empty-hits filter avoids materializing an empty selection.
                if let Some(uri) = entry_covered.first().filter(|_| !hits.is_empty()) {
                    row_selections.entry(uri.clone()).or_default().extend(hits.iter().filter_map(|h| h.row_ordinal));
                }
            } else {
                unselectable_files.extend(entry_covered.iter().cloned());
            }
            if hits.is_empty() {
                zero_hit_files.extend(entry_covered);
            } else {
                unprunable_files.extend(entry_covered);
            }
            for h in hits {
                if seen.insert((h.timestamp_micros, h.id.clone())) {
                    all_hits.push(h);
                    if all_hits.len() > max_hits {
                        return cap_exceeded("delta_cap_exceeded_combined");
                    }
                }
            }
            any_usable = true;
        }
        if !any_usable {
            return Ok(Err("delta_no_usable_index"));
        }
        SearchStats::add(&self.stats.over_cap_indexes_left_raw, left_raw as u64);
        zero_hit_files.retain(|f| covered_files.contains(f) && !unprunable_files.contains(f));
        row_selections.retain(|f, _| covered_files.contains(f) && !unselectable_files.contains(f));
        Ok(Ok(SearchResult { hits: all_hits, indexed_rows, covered_files, zero_hit_files, row_selections, field_coverage_gap }))
    }

    /// The timestamp of the `n`-th newest indexed match of `node` in `time_range`, or `None`
    /// when the warm indexes hold fewer. A lower bound for a newest-first page whose
    /// soundness never depends on it (a short page falls back), so cold indexes are skipped
    /// rather than installed.
    pub async fn nth_newest_timestamp(
        self: &Arc<Self>, table: &str, project_id: &str, node: &PredNode, n: usize, time_range: Option<(i64, i64)>,
    ) -> Result<Option<i64>> {
        let node = node.clone();
        let query = move |index: &Index, _: &BTreeSet<String>| {
            Ok(match build_node_query(index, &node)? {
                PredsQuery::Query(q) => Some(q),
                PredsQuery::MissingField => None,
            })
        };
        let (mut newest, _) = self.newest_matches(table, project_id, query, n, time_range).await?;
        if n == 0 || newest.len() < n {
            return Ok(None);
        }
        newest.select_nth_unstable_by(n - 1, |a, b| b.cmp(a));
        Ok(Some(newest[n - 1]))
    }

    /// Every in-window timestamp where an indexed row physically matches `membership` (any
    /// version, visible or not), with the files whose indexes answered; `None` past `cap`.
    pub async fn membership_timestamps(
        self: &Arc<Self>, table: &str, project_id: &str, membership: &Membership, cap: usize, time_range: Option<(i64, i64)>,
    ) -> Result<Option<(HashSet<i64>, HashSet<String>)>> {
        // A page polling a common hash would otherwise pay the whole search every time only to
        // overflow; the refusal is remembered like the prefilter's.
        fn key(m: &Membership) -> PredNode {
            match m {
                Membership::Contains { column, value } => PredNode::Leaf(TextMatchPred { column: column.clone(), query: format!("\0member:{value}") }),
                Membership::And(l, r) => PredNode::And(vec![key(l), key(r)]),
                Membership::Or(l, r) => PredNode::Or(vec![key(l), key(r)]),
            }
        }
        let cap_key = (table.to_string(), project_id.to_string(), key(membership), cap, false);
        if self.cap_exceeded.get(&cap_key).is_some_and(|e| e.since.elapsed() < CAP_EXCEEDED_TTL && covers_window(e.time_range, time_range)) {
            return Ok(None);
        }
        let membership = membership.clone();
        let query = move |index: &Index, elements: &BTreeSet<String>| {
            membership.columns().iter().all(|c| elements.contains(*c)).then(|| membership.query(&index.schema(), elements)).transpose()
        };
        let (found, covered) = self.newest_matches(table, project_id, query, cap.saturating_add(1), time_range).await?;
        if found.len() > cap {
            self.remember_refusal(cap_key, time_range, "delta_cap_exceeded_memo");
            return Ok(None);
        }
        Ok(Some((found.into_iter().collect(), covered)))
    }

    /// Up to `n` newest match timestamps from each warm in-window index, and the files covered
    /// by the indexes `query` could answer (`None` = it cannot).
    async fn newest_matches(
        self: &Arc<Self>, table: &str, project_id: &str, query: impl Fn(&Index, &BTreeSet<String>) -> Result<Option<Box<dyn Query>>> + Clone + Send + 'static,
        n: usize, time_range: Option<(i64, i64)>,
    ) -> Result<(Vec<i64>, HashSet<String>)> {
        let m = self.load_manifest_cached(table, project_id, time_range.and_then(|(lo, hi)| crate::tantivy::shard_dates(lo, hi))).await?;
        // A short probe should not pull a remote term dictionary.
        let remote = time_range.is_none_or(|(lo, hi)| hi.saturating_sub(lo) >= PREFILTER_WINDOW_US);
        let redundant = m.redundant_keys();
        let work: Vec<_> = m
            .entries
            .iter()
            .filter(|(key, e)| !redundant.contains(*key) && usable_entry(e))
            .filter_map(|(key, e)| {
                let (blob, window) =
                    windowed_blob(e, time_range).filter(|(blob, _)| self.is_warm(table, project_id, key, blob, e.bundle_head.filter(|_| remote)))?;
                Some((key.clone(), blob.to_string(), window, e.bundle_head, e.element_fields.clone(), e.covered_files.clone()))
            })
            .collect();
        let fanout = work.len().min(self.config.search_concurrency());
        let found: Vec<(Vec<i64>, Vec<String>)> = futures::stream::iter(work.into_iter().map(|(key, blob, window, bundle, elements, covered)| {
            let query = query.clone();
            async move {
                let opened = self.open_index(table, project_id, file_uuid(&key), &blob, bundle).await?;
                let bundled = reads_by_range(&opened);
                let local_postings = opened.is_right();
                let me = Arc::clone(self);
                tokio::task::spawn_blocking(move || -> Result<(Vec<i64>, Vec<String>)> {
                    let (index, reader) = me.opened(opened)?;
                    let Some(mut q) = query(&index, &elements)? else { return Ok((Vec::new(), Vec::new())) };
                    let searcher = reader.searcher();
                    if bundled && !me.stats.warm(&searcher, &mut q, fanout, local_postings)? {
                        return Ok((Vec::new(), covered));
                    }
                    let q: Box<dyn Query> = match window {
                        None => q,
                        Some((lo, hi)) => Box::new(BooleanQuery::intersection(vec![q, ts_range(searcher.schema(), Bound::Included(lo), Bound::Included(hi))?])),
                    };
                    let top =
                        searcher.search(&*q, &TopDocs::with_limit(n).order_by_fast_field::<i64>(TS_FIELD, Order::Desc)).map_err(|e| anyhow!("newest: {e}"))?;
                    Ok((top.into_iter().filter_map(|(ts, _)| ts).collect(), covered))
                })
                .await?
            }
        }))
        .buffer_unordered(self.config.search_concurrency())
        .try_collect()
        .await?;
        let (ts, files): (Vec<_>, Vec<_>) = found.into_iter().unzip();
        Ok((ts.concat(), files.into_iter().flatten().collect()))
    }

    /// Warm the local disk cache with every blob whose data is at most `days`
    /// old, across all projects of `table`. Best-effort: individual blob
    /// failures are skipped. Returns the number of blobs warmed.
    pub async fn warm_recent(self: &Arc<Self>, table: &str, days: u32) -> Result<usize> {
        let cutoff = crate::support::now_micros() - i64::from(days) * 86_400_000_000;
        let mut warmed = 0usize;
        for project in &crate::tantivy::list_manifest_projects(self.object_store.as_ref(), table).await? {
            let Ok(m) = self.load_manifest_cached(table, project, None).await else {
                continue;
            };
            // Owned, not borrowed from `m`: the warm tasks below must be 'static.
            let recent: Vec<(String, String)> = m
                .entries
                .iter()
                .filter(|(_, e)| e.schema_version == SCHEMA_VERSION && e.max_timestamp_micros.is_some_and(|mx| mx >= cutoff))
                .filter_map(|(key, e)| Some((file_uuid(key).to_string(), e.index.as_ref()?.clone())))
                .collect();
            // Concurrent, at the same width as a query's fan-out; already-resident
            // blobs cost one `has_any_segment` stat each.
            warmed += futures::stream::iter(recent.into_iter().map(|(uuid, blob)| {
                let (me, table, project) = (Arc::clone(self), table.to_string(), project.to_string());
                async move { me.ensure_cached(&table, &project, &uuid, &blob).await }
            }))
            .buffer_unordered(self.config.search_concurrency())
            .filter(|r| futures::future::ready(r.is_ok()))
            .count()
            .await;
        }
        Ok(warmed)
    }

    /// Queue background installs of cold `(key, blob, tar_zst)` indexes, deduplicated against
    /// queued warms and dropped once `MAX_QUEUED_WARMS` are pending. With bundle writes on, a
    /// `tar.zst` is repacked as a bundle instead, so what users search converts first.
    fn warm_in_background(self: &Arc<Self>, table: &str, project_id: &str, blobs: Vec<(String, String, bool)>) {
        for (key, blob, tar_zst) in blobs {
            let dir = self.cache_dir(table, project_id, file_uuid(&key), &blob);
            let dashmap::mapref::entry::Entry::Vacant(slot) = self.warming.entry(dir.clone()) else { continue };
            let Ok(queued) = Arc::clone(&self.warm_queue).try_acquire_owned() else {
                SearchStats::add(&self.stats.cold_warms_dropped, 1);
                continue;
            };
            slot.insert(());
            SearchStats::add(&self.stats.cold_warms_spawned, 1);
            let (me, table, project_id) = (Arc::clone(self), table.to_string(), project_id.to_string());
            tokio::spawn(async move {
                let _queued = queued;
                if let Ok(_warm) = me.warm_permits.acquire().await {
                    let warmed = if tar_zst && me.config.timefusion_tantivy_bundle_writes {
                        let level = me.config.compression_level();
                        convert_entry(me.object_store.as_ref(), Some(&me), &table, &project_id, &key, &blob, level, &me.cache_root, true).await.map(drop)
                    } else {
                        me.ensure_cached(&table, &project_id, file_uuid(&key), &blob).await.map(drop)
                    };
                    if let Err(e) = warmed {
                        tracing::debug!("background tantivy warm of {blob} failed: {e:#}");
                    }
                }
                me.warming.remove(&dir);
            });
        }
    }

    /// TTL-cached manifest of the shards dated within `dates` (all when `None`), removing
    /// the per-query S3 GETs + JSON parse.
    pub async fn load_manifest_cached(&self, table: &str, project_id: &str, dates: Option<ShardDates>) -> Result<Arc<Manifest>> {
        let (store, key, ttl) = (self.object_store.as_ref(), (table.to_string(), project_id.to_string()), self.config.manifest_ttl());
        let started = Instant::now();
        let cached_root = self.manifests.get(&key).and_then(|c| c.root.clone()).filter(|(at, _)| at.elapsed() < ttl);
        let hit = cached_root.is_some();
        let root = match cached_root {
            Some((_, root)) => root,
            None => {
                let (root, legacy) = crate::tantivy::load_manifest_root(store, table, project_id).await?;
                let (now, root) = (Instant::now(), Arc::new(root));
                let mut cached = self.manifests.entry(key.clone()).or_default();
                cached.root = Some((now, root.clone()));
                cached.shards.extend(legacy.into_iter().flatten().map(|(name, shard)| (name, (now, Arc::new(shard)))));
                root
            }
        };
        let wanted = root.shards.iter().filter(|name| crate::tantivy::shard_in_window(name, dates.as_ref()));
        let (mut shards, missing): (Vec<_>, Vec<_>) = {
            let cached = self.manifests.get(&key);
            wanted
                .map(|name| match cached.as_ref().and_then(|c| c.shards.get(name)).filter(|(at, _)| at.elapsed() < ttl) {
                    Some((_, shard)) => Either::Left((name.clone(), shard.clone())),
                    None => Either::Right(name.clone()),
                })
                .partition_map(|e| e)
        };
        if hit && missing.is_empty() {
            SearchStats::add(&self.stats.manifest_hits, 1);
        } else {
            let loaded: Vec<(String, Arc<ManifestShard>)> = futures::stream::iter(missing)
                .map(|name| async move { anyhow::Ok((name.clone(), Arc::new(crate::tantivy::load_manifest_shard(store, table, project_id, &name).await?))) })
                .buffer_unordered(MANIFEST_SHARD_FETCHES)
                .try_collect()
                .await?;
            let now = Instant::now();
            self.manifests.entry(key).or_default().shards.extend(loaded.iter().map(|(name, shard)| (name.clone(), (now, shard.clone()))));
            shards.extend(loaded);
            SearchStats::timed(&self.stats.manifest_loads, &self.stats.manifest_load_us, started);
        }
        Ok(Arc::new(Manifest::from_shards(root.version, shards.iter().map(|(name, shard)| (name.as_str(), &**shard)))))
    }

    /// Fold a just-published entry into the cached manifest instead of dropping
    /// it, so this process sees its own write without reloading. Dropping
    /// instead would drive the hit rate to zero on busy projects, which publish
    /// far more often than they are queried.
    pub fn apply_published_entry(&self, table: &str, project_id: &str, key: &str, entry: ManifestEntry) {
        // `get_mut()` holds the shard lock across the read-modify-write; a plain
        // get-clone-insert would let concurrent publishes drop each other's entry.
        let Some(mut cached) = self.manifests.get_mut(&(table.to_string(), project_id.to_string())) else {
            // Nothing cached: the next read loads it, including this entry.
            return;
        };
        let shard = crate::tantivy::shard_of(key);
        if cached.root.as_ref().is_some_and(|(_, root)| !root.shards.contains(&shard)) {
            // A new shard: re-read the root so readers look for it.
            cached.root = None;
        }
        // Keep the ORIGINAL load time, or a frequently-publishing project would
        // never re-read its manifest and never see other writers.
        if let Some((_, current)) = cached.shards.get_mut(&shard) {
            Arc::make_mut(current).entries.insert(key.to_string(), entry);
        }
    }

    /// Drop a cached manifest so the next read reloads it from S3, the GC
    /// counterpart of `apply_published_entry`. Drop rather than install the
    /// pruned manifest: a concurrent publish may have folded in an entry the
    /// GC's snapshot predates, and installing would silently drop it. Only
    /// affordable because GC is rare; on the publish path this would destroy
    /// the cache hit rate.
    pub fn invalidate_manifest(&self, table: &str, project_id: &str) {
        self.manifests.remove(&(table.to_string(), project_id.to_string()));
    }

    /// LRU-cached open, keyed by cache dir — 1:1 with the immutable blob path,
    /// so entries are never stale and the reaper can drop a deleted dir's reader
    /// under the same key.
    fn open_cached(&self, dir: &Path) -> Result<(Index, IndexReader)> {
        if let Some(v) = self.cached_reader(dir) {
            return Ok(v);
        }
        let started = Instant::now();
        let index = match std::fs::read(dir.join(super::hotcache::HEAD_FILE)) {
            Ok(head) => {
                let blob = std::fs::read_to_string(dir.join(super::hotcache::SOURCE_FILE)).context("read bundle source")?;
                let local = tantivy::directory::MmapDirectory::open(dir).map_err(|e| anyhow!("open mmap dir: {e}"))?;
                super::open_index_in(super::hotcache::LocalFirst { local, remote: self.bundle_directory(&blob, head.into())? })?
            }
            Err(_) => super::open_index(dir)?,
        };
        let reader = super::immutable_reader(&index).map_err(|e| anyhow!("open reader: {e}"))?;
        SearchStats::timed(&self.stats.index_opens, &self.stats.index_open_us, started);
        self.readers.lock().put(dir.to_path_buf(), (index.clone(), reader.clone()));
        Ok((index, reader))
    }

    fn cached_reader(&self, key: &Path) -> Option<(Index, IndexReader)> {
        self.readers.lock().get(key).cloned().inspect(|_| SearchStats::add(&self.stats.reader_hits, 1))
    }

    fn cache_dir(&self, table: &str, project_id: &str, file_uuid: &str, blob_path: &str) -> PathBuf {
        super::local_cache_path(&self.cache_root, table, project_id, &cache_generation_key(file_uuid, blob_path))
    }

    /// Searchable without a download: a bundle read by range, or installed locally.
    fn is_warm(&self, table: &str, project_id: &str, key: &str, blob: &str, bundle_head: Option<u64>) -> bool {
        (self.config.range_reads() && bundle_head.is_some()) || has_any_segment(&self.cache_dir(table, project_id, file_uuid(key), blob))
    }

    /// An index to search: its installed directory when one exists (seeded at publish, or
    /// a `tar.zst`), else a bundle opened for range reads.
    async fn open_index(
        &self, table: &str, project_id: &str, file_uuid: &str, blob_path: &str, bundle_head: Option<u64>,
    ) -> Result<Either<(Index, IndexReader), PathBuf>> {
        let installed = has_any_segment(&self.cache_dir(table, project_id, file_uuid, blob_path));
        match bundle_head.filter(|_| self.config.range_reads() && !installed) {
            Some(head) => Ok(Either::Left(self.open_bundle(blob_path, head).await?)),
            None => Ok(Either::Right(self.ensure_cached(table, project_id, file_uuid, blob_path).await?)),
        }
    }

    fn opened(&self, opened: Either<(Index, IndexReader), PathBuf>) -> Result<(Index, IndexReader)> {
        opened.either(Ok, |dir| self.open_cached(&dir))
    }

    /// `blob_path`'s bundle, read by range through the block and disk caches. Building one is
    /// IO-free: `head` already holds what opening reads.
    fn bundle_directory(&self, blob_path: &str, head: bytes::Bytes) -> Result<super::hotcache::BundleDirectory> {
        let source = Arc::new(StoreSource::new(self.object_store.clone(), blob_path.into(), self.stats.clone(), self.disk_cache.clone()));
        let bundle = std::hash::BuildHasher::hash_one(&std::hash::BuildHasherDefault::<std::collections::hash_map::DefaultHasher>::default(), blob_path);
        let directory = super::hotcache::BundleDirectory::new(head, source.clone())?;
        let _ = source.len.set(directory.bundle_len());
        Ok(directory.with_cache(bundle, self.block_cache.clone()))
    }

    /// A bundle searched in place: one GET of its head opens it, later reads go by range
    /// through the shared block cache. Cached alongside installed indexes, keyed by blob.
    async fn open_bundle(&self, blob_path: &str, head_len: u64) -> Result<(Index, IndexReader)> {
        let key = PathBuf::from(format!("bundle:{blob_path}"));
        if let Some(v) = self.cached_reader(&key) {
            return Ok(v);
        }
        let open = |head| -> Result<_> {
            let index = super::open_index_in(self.bundle_directory(blob_path, head)?)?;
            let reader = super::immutable_reader(&index).map_err(|e| anyhow!("open bundle reader: {e}"))?;
            Ok((index, reader))
        };
        let disk_key = format!("tantivy-head:{blob_path}:{head_len}");
        let (index, reader) = if let Some(cache) = &self.disk_cache
            && let Some(head) = cache.get_immutable(&disk_key).await
            && head.len() as u64 == head_len
            && let Ok(opened) = open(head)
        {
            self.stats.disk_hit(head_len);
            opened
        } else {
            let head = self
                .stats
                .read_range(self.object_store.as_ref(), &ObjPath::from(blob_path), 0..head_len)
                .await
                .with_context(|| format!("get head of {blob_path}"))?;
            let opened = open(head.clone())?;
            if let Some(cache) = &self.disk_cache {
                cache.put_immutable(disk_key, head);
            }
            opened
        };
        SearchStats::add(&self.stats.bundle_opens, 1);
        self.readers.lock().put(key, (index.clone(), reader.clone()));
        Ok((index, reader))
    }

    async fn ensure_cached(&self, table: &str, project_id: &str, file_uuid: &str, blob_path: &str) -> Result<PathBuf> {
        let dir = self.cache_dir(table, project_id, file_uuid, blob_path);
        // Stamped on every hit, not only on miss: recency is what the reaper
        // sorts by, so a frequently-served dir must not look as old as its unpack.
        self.last_used.insert(dir.clone(), SystemTime::now());
        if has_any_segment(&dir) {
            return Ok(dir);
        }
        let lock = self.installing.entry(dir.clone()).or_default().clone();
        let result = async {
            let _installing = lock.lock().await;
            if has_any_segment(&dir) {
                return Ok(());
            }
            let permit = Arc::clone(&self.install_permits).acquire_owned().await?;
            let started = Instant::now();
            let path = ObjPath::from(blob_path);
            let blob = self.object_store.get(&path).await.with_context(|| format!("get {path}"))?;
            SearchStats::add(&self.stats.blob_fetch_bytes, blob.meta.size);
            let stream = blob.into_stream().map_err(std::io::Error::other);
            // Streamed end to end (object store -> zstd -> tar -> disk) on a
            // blocking thread: buffering a blob whole cost ~100 GB of heap in prod.
            // The permit moves in so a cancelled query frees it only when the unpack ends.
            let target = dir.clone();
            tokio::task::spawn_blocking(move || {
                let _permit = permit;
                install_blob_into_cache(&target, tokio_util::io::SyncIoBridge::new(tokio_util::io::StreamReader::new(stream)), path.as_ref())
            })
            .await??;
            SearchStats::timed(&self.stats.blob_fetches, &self.stats.blob_fetch_us, started);
            anyhow::Ok(())
        }
        .await;
        self.installing.remove(&dir);
        result.map(|()| dir)
    }

    /// Bound the extracted-index disk tree at `budget_bytes`, evicting
    /// least-recently-used dirs until it fits. Blocking IO — call from
    /// `spawn_blocking`.
    ///
    /// Eviction is pure cache loss, never a correctness risk: every dir is an
    /// immutable extraction of a blob `ensure_cached` can re-download, which is
    /// why this consults nothing but the filesystem. Racing `ensure_cached` is
    /// likewise only ever a cache miss.
    ///
    /// Unlinking a dir whose index is still mmap'd is safe on Unix, but the
    /// space is not reclaimed until the last mapping drops — so the reader-LRU
    /// entry must be dropped with the dir.
    pub fn reap_disk_cache(&self, budget_bytes: u64) -> ReapReport {
        let root = self.cache_root.join("tantivy_cache");
        let mut entries = collect_index_dirs(&root);
        let mut report = ReapReport { dirs_scanned: entries.len(), bytes_before: entries.iter().map(|e| e.bytes).sum(), ..Default::default() };
        let mut live = report.bytes_before;
        if live <= budget_bytes {
            return report;
        }
        // Coldest first; a `last_used` stamp from this process beats dir mtime.
        entries.sort_by_key(|e| self.last_used.get(&e.dir).map_or(e.mtime, |v| *v));
        for entry in entries {
            if live <= budget_bytes {
                break;
            }
            self.readers.lock().pop(&entry.dir);
            self.last_used.remove(&entry.dir);
            match std::fs::remove_dir_all(&entry.dir) {
                Ok(()) => {
                    live = live.saturating_sub(entry.bytes);
                    report.dirs_removed += 1;
                    report.bytes_removed += entry.bytes;
                    prune_empty_parents(&entry.dir, &root);
                }
                // Already gone, or racing an unpack; retried on the next sweep.
                Err(_) => report.errors += 1,
            }
        }
        report
    }
}

/// One extracted index directory, as the reaper sees it.
struct CachedDir {
    dir: PathBuf,
    bytes: u64,
    /// Unpack time, the recency fallback for dirs this process never served.
    mtime: SystemTime,
}

/// Walk `root` and return every extracted index directory with its size. A
/// directory is a leaf index iff it holds `meta.json`; anything else is an
/// interior node of the `{table}/{project}/{file_uuid}` tree and is descended
/// into. Crashed-unpack leftovers (`tempfile`'s `.tmpXXXX` dirs) hold a
/// `meta.json` too, so they are collected and sort to the front of eviction.
fn collect_index_dirs(root: &Path) -> Vec<CachedDir> {
    let mut out = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(rd) = std::fs::read_dir(&dir) else { continue };
        // Materialized so the leaf test can be made before descending.
        let children: Vec<_> = rd.flatten().collect();
        if children.iter().any(|c| c.file_name() == "meta.json") {
            let (bytes, mtime) = children
                .iter()
                .filter_map(|c| c.metadata().ok())
                .fold((0u64, SystemTime::UNIX_EPOCH), |(b, t), m| (b + m.len(), t.max(m.modified().unwrap_or(SystemTime::UNIX_EPOCH))));
            out.push(CachedDir { dir, bytes, mtime });
        } else {
            stack.extend(children.iter().filter(|c| c.file_type().is_ok_and(|t| t.is_dir())).map(|c| c.path()));
        }
    }
    out
}

/// Remove now-empty ancestors of a reaped dir, stopping at `root` (kept) or at
/// the first non-empty directory.
fn prune_empty_parents(dir: &Path, root: &Path) {
    // An error is a non-empty dir, or one racing a concurrent unpack: leave it and stop.
    let _ = std::iter::successors(dir.parent(), |p| p.parent()).take_while(|p| *p != root && p.starts_with(root)).try_for_each(std::fs::remove_dir);
}

/// The reader's usability predicate: an entry it would consult for coverage.
/// Anything this rejects cannot be evidence that a file is covered.
fn usable_entry(e: &ManifestEntry) -> bool {
    e.index.is_some() && e.error.is_none() && e.schema_version == SCHEMA_VERSION
}

/// Whether a manifest entry's `[min,max]` timestamp span could contain rows in
/// the query's `[lo,hi]` window. Unknown bounds and a `None` range always
/// overlap. Correctness rests on this never returning `false` for an entry that
/// covers an in-window row.
fn entry_overlaps(min: Option<i64>, max: Option<i64>, range: Option<(i64, i64)>) -> bool {
    range.is_none_or(|(lo, hi)| max.unwrap_or(i64::MAX) >= lo && min.unwrap_or(i64::MIN) <= hi)
}

/// Time-prune: an entry's blob only when its span can overlap `time_range` (no download
/// otherwise), with the window its search must still apply, set only when the span sticks out.
fn windowed_blob(e: &ManifestEntry, time_range: Option<(i64, i64)>) -> Option<(&str, Option<(i64, i64)>)> {
    let (min, max) = (e.min_timestamp_micros, e.max_timestamp_micros);
    let blob = e.index.as_deref().filter(|_| entry_overlaps(min, max, time_range))?;
    Some((blob, time_range.filter(|&(lo, hi)| !(min.is_some_and(|m| m >= lo) && max.is_some_and(|m| m <= hi)))))
}

pub(super) fn ts_range(schema: &tantivy::schema::Schema, lo: Bound<i64>, hi: Bound<i64>) -> Result<Box<dyn Query>> {
    let field = schema.get_field(TS_FIELD)?;
    let term = |ts| Term::from_field_i64(field, ts);
    Ok(Box::new(RangeQuery::new(lo.map(term), hi.map(term))))
}

/// Strips the manifest key's `bucket-` tag to recover the bare file UUID
/// (see `service.rs`'s `bucket_key` format).
fn file_uuid(key: &str) -> &str {
    key.strip_prefix("bucket-").unwrap_or(key)
}

/// Legacy manifests (no generation in the blob path) keep the bare key, so
/// existing caches are retained.
fn cache_generation_key(key: &str, blob: &str) -> String {
    super::split_blob_generation(blob).map_or_else(|| key.to_string(), |(_, generation)| format!("{key}.generation-{generation}"))
}

/// Unpack `blob` into a temp dir adjacent to `dir`, then atomically rename it
/// into place. Shared by the reader (after a download) and the indexer (seeding
/// a blob it just built).
///
/// Concurrency-safe by construction: only the rename is observable, and blob
/// paths are immutable so racing copies are byte-identical.
///
/// Deliberately does NOT stamp `last_used` — a seeded dir's mtime is its unpack
/// time, which already sorts it as newest for the reaper.
/// Positions stay in the bundle (`blob_path`), read by range only by phrase queries: they are
/// most of a positional index, and installing them would not fit the hot window on local disk.
fn install_blob_into_cache(dir: &Path, blob: impl std::io::Read, blob_path: &str) -> Result<()> {
    let parent = dir.parent().ok_or_else(|| anyhow!("cache path has no parent"))?;
    std::fs::create_dir_all(parent).context("mkdir cache parent")?;
    let tmp = tempfile::TempDir::new_in(parent).context("tempdir for unpack")?;
    super::unpack_to_dir(blob, tmp.path(), true)?;
    if tmp.path().join(super::hotcache::HEAD_FILE).exists() {
        std::fs::write(tmp.path().join(super::hotcache::SOURCE_FILE), blob_path).context("write bundle source")?;
    }
    // Bound in a `let` so the `tmp.path()` borrow ends before the arms move `tmp`.
    let renamed = std::fs::rename(tmp.path(), dir);
    match renamed {
        Ok(()) => drop(tmp.keep()),  // disarm cleanup: the dir now lives at `dir`
        Err(_) if dir.exists() => {} // someone else won the race
        Err(e) => return Err(e).context("rename into cache"),
    }
    Ok(())
}

/// Repack `old` as a bundle and point `key` at it. The unpacked index is installed under the
/// new path when `install` or when `old` was installed, since the content is identical and a
/// hot index must not fall back to range reads; the reader's cached manifest learns the entry.
#[allow(clippy::too_many_arguments)]
async fn convert_entry(
    store: &dyn ObjectStore, reader: Option<&TantivySearchService>, table: &str, project: &str, key: &str, old: &str, level: i32, scratch: &Path, install: bool,
) -> Result<bool> {
    let (new, head, unpacked) = super::convert_blob(store, old, level, scratch).await?;
    let Some(entry) = super::swap_to_bundle(store, table, project, key, old, new.as_ref(), head).await? else {
        let _ = store.delete(&new).await;
        return Ok(false);
    };
    if let Some(reader) = reader {
        let (from, to) = (reader.cache_dir(table, project, file_uuid(key), old), reader.cache_dir(table, project, file_uuid(key), new.as_ref()));
        let installed = has_any_segment(&from);
        if (install || installed) && to.parent().is_some_and(|p| std::fs::create_dir_all(p).is_ok()) && std::fs::rename(unpacked.path(), &to).is_ok() {
            drop(unpacked.keep());
            reader.last_used.insert(to, SystemTime::now());
            if installed {
                let _ = std::fs::remove_dir_all(&from);
            }
        }
        reader.apply_published_entry(table, project, key, entry);
    }
    Ok(true)
}

/// Serves a bundle's ranges from the object store through the captured runtime. Tantivy
/// reads are synchronous and may run on a thread that drives a runtime, where `block_on`
/// is illegal, so such a read waits on the fetch from a thread of its own.
#[derive(Debug)]
struct StoreSource {
    store: Arc<dyn ObjectStore>,
    path: ObjPath,
    rt: tokio::runtime::Handle,
    stats: Arc<SearchStats>,
    disk_cache: Option<Arc<crate::storage::SharedFoyerCache>>,
    /// Bundle length, known once its head is parsed; clamps the last disk chunk.
    len: std::sync::OnceLock<u64>,
}

/// Disk-cache granularity for bundle ranges. Aligned, so a read is served whatever runs of
/// blocks the in-memory cache happens to be missing: exact-range keys missed whenever a
/// partly evicted index asked for a different run (prod: 828 MB refetched from S3).
/// Two bundle blocks: replaying real cold phrase searches, 1 MiB fetched 5.5x the bytes
/// asked for and 128 KiB 1.6x, for 8% more GETs (each read is one run either way).
const DISK_CHUNK: u64 = 128 << 10;

/// The chunk's disk-cache key. It names the chunk size, because the disk tier outlives the
/// process: a chunk cached at another size holds other bytes under the same index.
fn disk_chunk_key(path: &ObjPath, chunk: u64) -> String {
    format!("tantivy-chunk-{DISK_CHUNK}:{path}:{chunk}")
}

impl StoreSource {
    fn new(store: Arc<dyn ObjectStore>, path: ObjPath, stats: Arc<SearchStats>, disk_cache: Option<Arc<crate::storage::SharedFoyerCache>>) -> Self {
        Self { store, path, rt: tokio::runtime::Handle::current(), stats, disk_cache, len: std::sync::OnceLock::new() }
    }

    async fn fetch(&self, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        self.stats.read_range(self.store.as_ref(), &self.path, range).await
    }

    async fn read_chunked(&self, range: std::ops::Range<u64>, cache: &crate::storage::SharedFoyerCache, len: u64) -> std::io::Result<bytes::Bytes> {
        let chunks: Vec<u64> = (range.start / DISK_CHUNK..=(range.end - 1) / DISK_CHUNK).collect();
        let key = |chunk: u64| disk_chunk_key(&self.path, chunk);
        let mut got = futures::future::join_all(chunks.iter().map(|&chunk| async move { cache.get_immutable(&key(chunk)).await })).await;
        for bytes in got.iter().flatten() {
            self.stats.disk_hit(bytes.len() as u64);
        }
        let missing = (0..chunks.len()).filter(|&i| got[i].is_none()).collect_vec();
        for run in missing.chunk_by(|a, b| a + 1 == *b) {
            let (lo, hi) = (chunks[run[0]], chunks[run[run.len() - 1]]);
            let span = self.fetch(lo * DISK_CHUNK..((hi + 1) * DISK_CHUNK).min(len)).await?;
            for &i in run {
                let at = ((chunks[i] - lo) * DISK_CHUNK) as usize;
                let chunk = span.slice(at..(at + DISK_CHUNK as usize).min(span.len()));
                cache.put_immutable(key(chunks[i]), chunk.clone());
                got[i] = Some(chunk);
            }
        }
        let mut out = Vec::with_capacity((range.end - range.start) as usize);
        for (chunk, bytes) in chunks.iter().zip(got.iter().flatten()) {
            let start = (range.start.saturating_sub(chunk * DISK_CHUNK) as usize).min(bytes.len());
            let end = ((range.end - chunk * DISK_CHUNK) as usize).min(bytes.len());
            out.extend_from_slice(&bytes[start..end]);
        }
        Ok(out.into())
    }
}

impl super::hotcache::BundleSource for StoreSource {
    fn read_file(&self, range: std::ops::Range<u64>, file: &Path) -> std::io::Result<bytes::Bytes> {
        let kind = match file.extension().and_then(|e| e.to_str()) {
            Some("fast") => Some(&self.stats.range_read_fast_bytes),
            Some("term" | "idx") => Some(&self.stats.range_read_terms_bytes),
            Some("pos") => Some(&self.stats.range_read_pos_bytes),
            Some("store") => Some(&self.stats.range_read_store_bytes),
            _ => None,
        };
        if let Some(kind) = kind {
            SearchStats::add(kind, range.end - range.start);
        }
        self.read(range)
    }
    fn read(&self, range: std::ops::Range<u64>) -> std::io::Result<bytes::Bytes> {
        let fetch = || {
            self.rt.block_on(async {
                match (&self.disk_cache, self.len.get()) {
                    (Some(cache), Some(&len)) if range.start < range.end => self.read_chunked(range.clone(), cache, len).await,
                    _ => self.fetch(range.clone()).await,
                }
            })
        };
        match tokio::runtime::Handle::try_current() {
            Ok(h) if h.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => tokio::task::block_in_place(fetch),
            Ok(_) => std::thread::scope(|s| s.spawn(fetch).join()).map_err(|_| std::io::Error::other("bundle fetch panicked"))?,
            Err(_) => fetch(),
        }
    }
}

/// Opened from a bundle, or installed with its positions left in one: reads it makes go by
/// range, so `hotcache::warm` must fetch them in parallel first.
fn reads_by_range(opened: &Either<(Index, IndexReader), PathBuf>) -> bool {
    opened.as_ref().right().is_none_or(|dir| dir.join(super::hotcache::HEAD_FILE).exists())
}

/// True if `dir` already holds an extracted index (a `seg*` file or `meta.json`).
fn has_any_segment(dir: &Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|rd| rd.flatten().any(|e| e.file_name() == "meta.json" || e.file_name().to_string_lossy().starts_with("seg")))
}

#[cfg(test)]
mod tests {
    use std::{path::PathBuf, sync::Arc, time::SystemTime};

    use proptest::prelude::*;
    use test_case::test_case;

    use super::{TantivySearchService, collect_index_dirs, covers_window, entry_overlaps};

    /// Fake extracted index of `bytes` bytes at `<root>/tantivy_cache/<rel>`.
    fn fake_index(root: &std::path::Path, rel: &str, bytes: usize) -> PathBuf {
        let dir = root.join("tantivy_cache").join(rel);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("meta.json"), "{}").unwrap();
        std::fs::write(dir.join("seg0.store"), vec![b'x'; bytes]).unwrap();
        dir
    }

    fn service(root: &std::path::Path) -> TantivySearchService {
        TantivySearchService::new(Arc::new(object_store::memory::InMemory::new()), root.to_path_buf(), Arc::new(crate::config::TantivyConfig::default()))
    }

    #[test]
    fn collect_walks_to_leaves_and_never_into_them() {
        let tmp = tempfile::tempdir().unwrap();
        fake_index(tmp.path(), "tbl/proj-a/0f0f-aaaa", 100);
        fake_index(tmp.path(), "tbl/proj-b/bucket-uuid", 50);
        let dirs = collect_index_dirs(&tmp.path().join("tantivy_cache"));
        assert_eq!(dirs.len(), 2, "one entry per leaf, regardless of nesting depth");
        // meta.json is 2 bytes; a leaf's size is the whole dir, not just the payload.
        let mut sizes: Vec<u64> = dirs.iter().map(|d| d.bytes).collect();
        sizes.sort_unstable();
        assert_eq!(sizes, vec![52, 102]);
    }

    #[test]
    fn reap_evicts_coldest_first_until_under_budget() {
        let tmp = tempfile::tempdir().unwrap();
        let svc = service(tmp.path());
        let (cold, warm) = (fake_index(tmp.path(), "tbl/p/cold", 1000), fake_index(tmp.path(), "tbl/p/warm", 1000));
        // `warm` was served by a query; `cold` never was.
        svc.last_used.insert(warm.clone(), SystemTime::now());

        let report = svc.reap_disk_cache(1500);
        assert_eq!(report.dirs_scanned, 2);
        assert_eq!(report.dirs_removed, 1, "evicts only as much as the budget demands");
        assert!(!cold.exists(), "the dir no query touched goes first");
        assert!(warm.exists(), "the recently-served dir survives");
        assert!(report.bytes_before - report.bytes_removed <= 1500);
        // Emptied ancestors go with it, but the cache root itself stays.
        assert!(tmp.path().join("tantivy_cache").exists());
        assert!(!tmp.path().join("tantivy_cache/tbl/p/cold").exists());
        // A stale reader pinning the mmap would hold the space despite the unlink.
        assert!(svc.readers.lock().peek(&cold).is_none(), "the reader LRU entry goes with the dir");
        assert!(svc.last_used.get(&cold).is_none(), "the recency stamp goes with the dir");
    }

    /// `seed` plants one 1000-byte index (1002 bytes on disk, meta.json included).
    /// Returns (dirs_scanned, dirs_removed, bytes_removed, dir survives).
    #[test_case(true, u64::MAX => (1, 0, 0, true) ; "reap under budget is a no-op")]
    #[test_case(true, 0 => (1, 1, 1002, false) ; "reap at budget zero removes the only dir")]
    #[test_case(false, 0 => (0, 0, 0, false) ; "reap on a missing root reports nothing")]
    fn reap_reports(seed: bool, budget: u64) -> (usize, usize, u64, bool) {
        let tmp = tempfile::tempdir().unwrap();
        let dir = seed.then(|| fake_index(tmp.path(), "tbl/p/only", 1000));
        let report = service(tmp.path()).reap_disk_cache(budget);
        (report.dirs_scanned, report.dirs_removed, report.bytes_removed, dir.is_some_and(|d| d.exists()))
    }

    /// A packed fake index whose segment is `bytes` of incompressible data.
    fn packed_blob(bytes: usize) -> bytes::Bytes {
        let src = tempfile::tempdir().unwrap();
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let noise: Vec<u8> = (0..bytes).map(|_| (x ^= x << 13, x ^= x >> 7, x ^= x << 17, x as u8).3).collect();
        std::fs::write(src.path().join("seg0.store"), noise).unwrap();
        std::fs::write(src.path().join("meta.json"), "{}").unwrap();
        crate::tantivy::pack_dir(src.path(), 1).unwrap()
    }

    fn disk_bytes(p: &std::path::Path) -> u64 {
        std::fs::read_dir(p)
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| if e.path().is_dir() { disk_bytes(&e.path()) } else { e.metadata().map_or(0, |m| m.len()) })
            .sum()
    }

    /// Prod OOM 2026-09-30: installs held the whole blob AND its decompressed tar
    /// in memory (~112 GB live). Streaming means output reaches disk while input
    /// is still unread; decode-then-unpack writes nothing until input is exhausted.
    #[test]
    fn install_streams_to_disk_before_the_blob_is_consumed() {
        struct Probe<'a> {
            inner: &'a [u8],
            root: &'a std::path::Path,
            streamed: bool,
        }
        impl std::io::Read for Probe<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.streamed |= !self.inner.is_empty() && disk_bytes(self.root) > 0;
                self.inner.read(buf)
            }
        }
        let (tmp, blob) = (tempfile::tempdir().unwrap(), packed_blob(8 << 20));
        let dir = tmp.path().join("idx");
        let mut probe = Probe { inner: &blob[..], root: tmp.path(), streamed: false };
        super::install_blob_into_cache(&dir, &mut probe, "blob").unwrap();
        assert!(probe.streamed, "unpack must write while the blob is still being read");
        assert_eq!(std::fs::metadata(dir.join("seg0.store")).unwrap().len(), 8 << 20);
    }

    /// 16 concurrent misses over 8 blobs: each blob is fetched once, and no more
    /// than `MAX_CONCURRENT_INSTALLS` fetches overlap (each `get` stalls 100ms).
    #[tokio::test(flavor = "multi_thread")]
    async fn cold_installs_are_deduped_and_bounded() {
        use object_store::{ObjectStoreExt, throttle::*};
        let (tmp, blob, mem) = (tempfile::tempdir().unwrap(), packed_blob(1024), object_store::memory::InMemory::new());
        for i in 0..8 {
            mem.put(&format!("b{i}").into(), blob.clone().into()).await.unwrap();
        }
        let wait = std::time::Duration::from_millis(100);
        let store = ThrottledStore::new(mem, ThrottleConfig { wait_get_per_call: wait, ..Default::default() });
        let svc = TantivySearchService::new(Arc::new(store), tmp.path().to_path_buf(), Arc::new(crate::config::TantivyConfig::default()));
        let started = std::time::Instant::now();
        let dirs = futures::future::try_join_all((0..16).map(|i| {
            let svc = &svc;
            async move { svc.ensure_cached("t", "p", &format!("f{}", i % 8), &format!("b{}", i % 8)).await }
        }))
        .await
        .unwrap();
        assert!(dirs.iter().all(|d| d.join("seg0.store").exists()));
        assert_eq!(svc.stats.blob_fetches.load(std::sync::atomic::Ordering::Relaxed), 8, "concurrent misses on one blob fetch it once");
        assert!(started.elapsed() >= wait * (8 / super::MAX_CONCURRENT_INSTALLS) as u32, "installs exceeded the concurrency bound");
    }

    #[test_case(Some((0, 100)), Some((200, 300)) => false ; "disjoint windows")]
    #[test_case(Some((0, 100)), Some((5, 105)) => true ; "nearby moving window")]
    #[test_case(Some((0, 100)), Some((50, 150)) => false ; "insufficient overlap")]
    #[test_case(Some((0, 100)), Some((5, 100)) => true ; "slightly narrower window")]
    #[test_case(Some((0, 100)), Some((0, 50)) => false ; "much narrower window")]
    #[test_case(Some((0, 100)), None => true ; "unbounded request includes refused window")]
    #[test_case(None, Some((0, 100)) => false ; "bounded request needs its own evidence")]
    #[test_case(None, None => true ; "same unbounded request")]
    #[test_case(Some((1, 1)), Some((1, 1)) => true ; "same point")]
    #[test_case(Some((1, 1)), Some((2, 2)) => false ; "different points")]
    #[test_case(Some((i64::MIN, i64::MAX)), Some((i64::MIN + 1, i64::MAX)) => true ; "full signed timestamp range")]
    #[test_case(Some((100, 0)), Some((100, 200)) => false ; "inverted window")]
    fn refusal_window_reuse(remembered: Option<(i64, i64)>, requested: Option<(i64, i64)>) -> bool {
        covers_window(remembered, requested)
    }

    /// An unknown bound is treated permissively (won't wrongly prune), but a
    /// KNOWN bound still prunes correctly even if the other side is unknown.
    #[test_case(Some(10), Some(20), Some((15, 25)) => true  ; "overlapping span is kept")]
    #[test_case(Some(10), Some(20), Some((5, 12))  => true  ; "window ends inside the span is kept")]
    #[test_case(Some(10), Some(20), Some((21, 30)) => false ; "entirely before the window is pruned")]
    #[test_case(Some(40), Some(50), Some((21, 30)) => false ; "entirely after the window is pruned")]
    #[test_case(None, None, Some((21, 30))         => true  ; "both bounds unknown keeps")]
    #[test_case(Some(10), None, Some((100, 200))   => true  ; "max unknown min below hi keeps")]
    #[test_case(None, Some(5), Some((100, 200))    => false ; "known max 5 below lo 100 safely prunes")]
    #[test_case(Some(300), None, Some((100, 200))  => false ; "known min 300 above hi 200 safely prunes")]
    #[test_case(Some(10), Some(20), None           => true  ; "no query range matches everything (today's behavior)")]
    fn time_prune_overlap_logic(min: Option<i64>, max: Option<i64>, range: Option<(i64, i64)>) -> bool {
        entry_overlaps(min, max, range)
    }

    proptest! {
        /// Soundness half of the doc contract: `entry_overlaps` must never return
        /// false for an entry covering an in-window row `t`, bounds known or not.
        #[test]
        fn overlaps_never_prunes_an_entry_covering_an_in_window_row(t in any::<i64>(), d in prop::array::uniform4(0i64..1 << 40)) {
            let (min, max) = (t.saturating_sub(d[0]), t.saturating_add(d[1]));
            let range = Some((t.saturating_sub(d[2]), t.saturating_add(d[3])));
            for (lo, hi) in [(Some(min), Some(max)), (None, Some(max)), (Some(min), None)] {
                prop_assert!(entry_overlaps(lo, hi, range), "covering entry pruned: {lo:?} {hi:?} {range:?}");
            }
        }
    }
}

// ===== reader =====
// Run queries against a built tantivy index and return `(timestamp_micros, id)`
// candidate pairs for downstream Delta filtering. `build_node_query` is the
// single place SQL-side `text_match` predicates become a tantivy query, shared
// by the Delta sidecar search and the MemBuffer bucket index.

use tantivy::{
    Order, Searcher, TantivyDocument, Term,
    collector::TopDocs,
    query::{BooleanQuery, Occur, PhraseQuery, Query, QueryParser, RangeQuery, TermQuery},
    schema::{Field, FieldType, IndexRecordOption, Value},
};

use crate::tantivy::{ID_FIELD, TS_FIELD};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct Hit {
    pub timestamp_micros: i64,
    pub id: String,
    /// Row offset within the covered parquet file, when the index carries the
    /// `_row_ordinal` fast field. Only meaningful for read-back-built indexes
    /// (`ManifestEntry.ordinals_valid`).
    pub row_ordinal: Option<u64>,
}

/// Outcome of compiling predicates against a concrete index's schema.
pub enum PredsQuery {
    Query(Box<dyn Query>),
    /// The index predates one of the queried fields (schema evolution) —
    /// it cannot answer the predicate; callers must treat this as a
    /// coverage gap, not an empty result.
    MissingField,
}

/// Compile a routable predicate tree into one tantivy query for `index`:
/// And→all-Must, Or→all-Should (matches ≥1). Leaf parsing is conjunctive
/// across tokens — critical for n-gram: "hello" tokenizes into trigrams
/// `hel`,`ell`,`llo` and ALL must match (a single matching trigram doesn't
/// imply substring presence).
pub fn build_node_query(index: &Index, node: &PredNode) -> Result<PredsQuery> {
    let q: Box<dyn Query> = match node {
        PredNode::Leaf(p) | PredNode::Literal(p) => {
            let schema = index.schema();
            let Some(field) = crate::tantivy::resolve_field(&schema, &p.column) else {
                return Ok(PredsQuery::MissingField);
            };
            let tokenizer = match schema.get_field_entry(field).field_type() {
                FieldType::Str(o) => o.get_indexing_options().map(|i| i.tokenizer().to_string()),
                _ => None,
            };
            match &tokenizer {
                // On ngram3 a trailing `*` is only a routing marker (prefix ⊆
                // substring). On raw/default it carries real prefix semantics
                // that a conjunction of whole terms would UNDER-match, so those
                // keep the parser.
                Some(tok) if super::is_ngram3_family(tok) || !p.query.ends_with('*') => {
                    analyzed_conjunction_query(index, field, tok, &p.query, phrase_queries_enabled(), matches!(node, PredNode::Literal(_)))?
                }
                // A raw value is ONE term, so a prefix is a walk of the term dictionary. The
                // parser's prefix query matched nothing on raw fields, and the prefilter then
                // dropped every indexed row (`id LIKE 'e%'`: 573 of 19,056).
                Some(tok) if tok.as_str() == super::RAW_TOKENIZER => Box::new(
                    tantivy::query::RegexQuery::from_pattern(&format!("{}.*", regex::escape(p.query.trim_end_matches('*'))), field)
                        .map_err(|e| anyhow!("prefix query '{}': {e}", p.query))?,
                ),
                _ => {
                    let mut qp = QueryParser::for_index(index, vec![field]);
                    qp.set_conjunction_by_default();
                    qp.parse_query(&p.query).map_err(|e| anyhow!("parse query '{}': {e}", p.query))?
                }
            }
        }
        PredNode::And(kids) | PredNode::Or(kids) => {
            let occur = if matches!(node, PredNode::And(_)) { Occur::Must } else { Occur::Should };
            // Collecting into `Result<Option<_>>` short-circuits on both errors
            // and the first unanswerable child.
            let subs = kids
                .iter()
                .map(|k| {
                    build_node_query(index, k).map(|r| match r {
                        PredsQuery::Query(q) => Some((occur, q)),
                        PredsQuery::MissingField => None,
                    })
                })
                .collect::<Result<Option<Vec<_>>>>()?;
            let Some(subs) = subs else { return Ok(PredsQuery::MissingField) };
            Box::new(BooleanQuery::new(subs))
        }
    };
    Ok(PredsQuery::Query(q))
}

/// `TIMEFUSION_TANTIVY_PHRASE_QUERIES`, the kill switch for positional phrases; on when unconfigured.
fn phrase_queries_enabled() -> bool {
    crate::config::try_config().is_none_or(|c| c.flag_value(crate::config::RuntimeFlag::TimefusionTantivyPhraseQueries) == 1)
}

/// Compile a routed literal against `field` WITHOUT tantivy's `QueryParser`:
/// run the field's own analyzer over the literal and AND the resulting terms.
///
/// The parser's grammar must not be used here — routed literals are user data,
/// and `-`, `AND`/`OR`/`NOT` or whitespace would parse as operators, yielding a
/// query that "succeeds" with ZERO hits and silently drops matching rows from
/// the intersecting `id IN (hits)` prefilter.
///
/// A conjunction over-selects relative to a phrase query, which is always sound
/// for a prefilter. A word too short to produce a token is dropped (broadens);
/// a literal yielding no token at all errors out into a full scan.
fn analyzed_conjunction_query(index: &Index, field: Field, tokenizer: &str, query: &str, phrases: bool, contiguous: bool) -> Result<Box<dyn Query>> {
    let phrase = phrases && super::is_positional_tokenizer(tokenizer);
    let windowed = tokenizer == super::NGRAM3W_TOKENIZER;
    // The same grams under both names; a query needs each one's offset.
    let name = if windowed { super::NGRAM3P_TOKENIZER } else { tokenizer };
    let mut analyzer = index.tokenizers().get(name).ok_or_else(|| anyhow!("tokenizer {name} not registered"))?;
    // Only word searches split. A positional literal also indexes grams across spaces.
    let split = super::is_ngram3_family(tokenizer) && !(phrase && contiguous);
    let words: Vec<&str> = if split { query.split_whitespace().collect() } else { vec![query] };
    // Plan-time classification appends `*` for `LIKE 'foo%'`; on a 3-gram
    // field prefix ⊆ substring, so dropping the marker keeps the prefilter a
    // superset. (Non-ngram3 `*` queries never reach here — see the caller.)
    let mut tokens = |word: &str| {
        let mut terms = Vec::new();
        analyzer.token_stream(word.trim_end_matches('*')).process(&mut |t| terms.push((t.position, Term::from_field_text(field, &t.text))));
        terms
    };
    let term = |t: Term| Box::new(TermQuery::new(t, IndexRecordOption::Basic)) as Box<dyn Query>;
    let adjacent = |mut grams: Vec<(usize, Term)>| if grams.len() == 1 { term(grams.remove(0).1) } else { Box::new(PhraseQuery::new_with_offset(grams)) };
    // Positional grams make each word one phrase: its grams at their own offsets, i.e. the word
    // as a substring of one indexed value. In a text numbered by windows, every run of up to
    // `WINDOW_OVERLAP` grams shares a window instead.
    let substring = |grams: Vec<(usize, Term)>| {
        if !windowed || grams.len() == 1 {
            return adjacent(grams);
        }
        let runs = grams.chunks(super::WINDOW_OVERLAP).map(|run| adjacent(run.iter().map(|(_, t)| (0, t.clone())).unique().collect()));
        let windows = Box::new(BooleanQuery::intersection(runs.collect()));
        Box::new(BooleanQuery::union(vec![adjacent(grams), windows]))
    };
    let clauses: Vec<(Occur, Box<dyn Query>)> = if phrase {
        words.iter().map(|w| tokens(w)).filter(|grams| !grams.is_empty()).map(|grams| (Occur::Must, substring(grams))).collect()
    } else {
        words.iter().flat_map(|w| tokens(w)).map(|(_, t)| t).unique().map(|t| (Occur::Must, term(t))).collect()
    };
    if clauses.is_empty() {
        return Err(anyhow!("query '{query}' produces no {tokenizer} terms"));
    }
    Ok(Box::new(BooleanQuery::new(clauses)))
}

/// Run a tantivy `Query` against the index and return hits up to `limit`.
/// `limit = None` returns up to a hard cap (currently 1M) to bound memory.
pub fn query_index(index: &Index, query: &dyn Query, limit: Option<usize>) -> Result<Vec<Hit>> {
    let reader = super::immutable_reader(index).map_err(|e| anyhow!("open reader: {e}"))?;
    query_with_searcher(&reader.searcher(), query, limit)
}

/// As `query_index`, but with a caller-provided (cached) searcher. Hit
/// extraction prefers fast fields and falls back per segment to the doc store
/// for older indexes that lack a fast `_id`.
pub fn query_with_searcher(searcher: &Searcher, query: &dyn Query, limit: Option<usize>) -> Result<Vec<Hit>> {
    let schema = searcher.schema();
    let ts_field = schema.get_field(TS_FIELD).map_err(|e| anyhow!("missing _timestamp: {e}"))?;
    let id_field = schema.get_field(ID_FIELD).map_err(|e| anyhow!("missing _id: {e}"))?;

    // Clamp even explicit limits: `search()` passes usize::MAX through
    // max_hits, and tantivy's TopDocs multiplies the limit internally —
    // an unclamped huge limit overflows (debug panic).
    let top = searcher.search(query, &TopDocs::with_limit(limit.unwrap_or(HIT_CAP).min(HIT_CAP)).order_by_score()).map_err(|e| anyhow!("search: {e}"))?;
    // Per-segment fast-field columns, resolved lazily on first hit in that
    // segment. `None` in the outer Option = not yet resolved; inner `None`
    // = this segment has no fast `_id` (pre-fast-field index) → doc store.
    type FfCols = (tantivy::columnar::Column<i64>, tantivy::columnar::StrColumn, Option<super::Ordinals>);
    let mut ff_cols: Vec<Option<Option<FfCols>>> = vec![None; searcher.segment_readers().len()];
    // Reused across hits so the fast path allocates once per hit, not twice.
    let mut id_buf = String::new();
    top.into_iter()
        .map(|(_score, addr)| {
            let cols = ff_cols[addr.segment_ord as usize].get_or_insert_with(|| {
                let segment = searcher.segment_reader(addr.segment_ord);
                let ff = segment.fast_fields();
                match (ff.i64(TS_FIELD), ff.str(ID_FIELD)) {
                    (Ok(ts), Ok(Some(id))) => Some((ts, id, super::Ordinals::of(searcher.index(), segment).ok())),
                    _ => None,
                }
            });
            // No fast columns for this segment, or no value for this doc — fall
            // through to the doc store.
            if let Some((ts_col, id_col, ord_col)) = cols
                && let (Some(ts), Some(ord)) = (ts_col.first(addr.doc_id), id_col.term_ords(addr.doc_id).next())
            {
                id_buf.clear();
                if id_col.ord_to_str(ord, &mut id_buf).map_err(|e| anyhow!("fast _id read: {e}"))? {
                    return Ok(Hit { timestamp_micros: ts, id: id_buf.clone(), row_ordinal: ord_col.as_ref().and_then(|c| c.get(addr.doc_id)) });
                }
            }
            let doc: TantivyDocument = searcher.doc(addr).map_err(|e| anyhow!("doc fetch: {e}"))?;
            Ok(Hit {
                timestamp_micros: doc.get_first(ts_field).and_then(|v| v.as_i64()).ok_or_else(|| anyhow!("hit missing _timestamp"))?,
                id: doc.get_first(id_field).and_then(|v| v.as_str()).map(str::to_string).ok_or_else(|| anyhow!("hit missing _id"))?,
                row_ordinal: None,
            })
        })
        .collect()
}

#[cfg(test)]
mod disk_chunk_tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn a_stalled_immutable_read_can_retry_without_delaying_a_healthy_read() -> anyhow::Result<()> {
        use object_store::{
            ObjectStoreExt,
            memory::InMemory,
            throttle::{ThrottleConfig, ThrottledStore},
        };
        let mem = InMemory::new();
        let path = ObjPath::from("index/bundle");
        mem.put(&path, bytes::Bytes::from_static(b"0123456789").into()).await?;
        let store = Arc::new(ThrottledStore::new(mem, ThrottleConfig::default()));
        let source = StoreSource::new(store.clone(), path, Default::default(), None);
        let now = tokio::time::Instant::now();
        assert_eq!(source.fetch(0..2).await?, b"01"[..]);
        assert!(now.elapsed() < Duration::from_millis(5));
        assert_eq!(source.stats.range_reads.load(Ordering::Relaxed), 1);
        store.config_mut(|c| c.wait_get_per_call = Duration::from_secs(57));
        let mut stalled = Box::pin(source.fetch(2..7));
        assert!(futures::poll!(&mut stalled).is_pending());
        store.config_mut(|c| c.wait_get_per_call = Duration::ZERO);
        assert_eq!(stalled.await?, b"23456"[..]);
        assert_eq!(source.stats.range_reads.load(Ordering::Relaxed), 3);
        assert_eq!(source.stats.range_hedge_wins.load(Ordering::Relaxed), 1);
        assert!(now.elapsed() < Duration::from_secs(2), "a healthy retry should win, took {:?}", now.elapsed());
        assert_eq!(source.fetch(5..12).await.unwrap_err().kind(), std::io::ErrorKind::UnexpectedEof);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_reads_share_a_fixed_retry_budget() -> anyhow::Result<()> {
        use object_store::{
            memory::InMemory,
            throttle::{ThrottleConfig, ThrottledStore},
        };
        let mem = InMemory::new();
        let path = ObjPath::from("index/bundle");
        mem.put(&path, bytes::Bytes::from(vec![9; (1 << 20) + 1]).into()).await?;
        let store = Arc::new(ThrottledStore::new(mem, ThrottleConfig { wait_get_per_call: Duration::from_secs(8), ..Default::default() }));
        let source = StoreSource::new(store.clone(), path, Default::default(), None);
        let mut stalled = Box::pin(futures::future::try_join_all((0..8).map(|_| source.fetch(2..7))));
        assert!(futures::poll!(&mut stalled).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(futures::poll!(&mut stalled).is_pending());
        assert_eq!(source.stats.range_hedges.load(Ordering::Relaxed), 4);
        assert!(stalled.await?.iter().all(|result| result.as_ref() == [9; 5]));
        assert_eq!(source.stats.range_reads.load(Ordering::Relaxed), 12);
        assert_eq!(source.stats.range_hedge_wins.load(Ordering::Relaxed), 0);
        source.fetch(0..(1 << 20) + 1).await?;
        assert_eq!(source.stats.range_reads.load(Ordering::Relaxed), 13);
        Ok(())
    }

    /// A range the disk tier has never seen whole is still served from its aligned chunks:
    /// a partly evicted index asks for different runs than the read that filled the cache.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_overlapping_range_is_served_from_disk_chunks() {
        use object_store::ObjectStoreExt;
        let len = 3 * DISK_CHUNK + 12_345;
        let blob: Vec<u8> = (0..len).map(|i| (i * 7 % 253) as u8).collect();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = ObjPath::from("indexes/x.bundle");
        store.put(&path, blob.clone().into()).await.unwrap();
        let disk = Arc::new(crate::storage::SharedFoyerCache::new(crate::storage::FoyerCacheConfig::test_config("disk_chunks")).await.unwrap());
        let source = || {
            let source = StoreSource::new(store.clone(), path.clone(), Default::default(), Some(disk.clone()));
            let _ = source.len.set(len);
            source
        };
        let first = source();
        assert_eq!(super::super::hotcache::BundleSource::read(&first, 0..len).unwrap(), &blob[..]);
        let deadline = Instant::now() + Duration::from_secs(10);
        // A new range per attempt, so only the first read's chunks can serve it.
        for attempt in 0u64.. {
            let later = source();
            let range = DISK_CHUNK / 2 + attempt..2 * DISK_CHUNK + 777 + attempt;
            assert_eq!(super::super::hotcache::BundleSource::read(&later, range.clone()).unwrap(), &blob[range.start as usize..range.end as usize]);
            if later.stats.range_reads.load(Ordering::Relaxed) == 0 {
                break;
            }
            assert!(Instant::now() < deadline, "an overlapping range must be served from the chunks the first read cached");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// A chunk left on disk by a binary with another chunk size is never served: the key
    /// names the size, so it misses instead of returning that size's bytes for this offset.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_chunk_cached_at_another_size_is_not_served() {
        use object_store::ObjectStoreExt;
        let len = 4 * DISK_CHUNK;
        let blob: Vec<u8> = (0..len).map(|i| (i * 7 % 253) as u8).collect();
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let path = ObjPath::from("indexes/y.bundle");
        store.put(&path, blob.clone().into()).await.unwrap();
        let disk = Arc::new(crate::storage::SharedFoyerCache::new(crate::storage::FoyerCacheConfig::test_config("disk_chunk_size")).await.unwrap());
        disk.put_immutable(format!("tantivy-chunk:{path}:1"), bytes::Bytes::from(vec![0xAA; DISK_CHUNK as usize]));
        let source = StoreSource::new(store, path, Default::default(), Some(disk));
        let _ = source.len.set(len);
        let range = DISK_CHUNK..2 * DISK_CHUNK;
        assert_eq!(super::super::hotcache::BundleSource::read(&source, range.clone()).unwrap(), &blob[range.start as usize..range.end as usize]);
    }
}

#[cfg(test)]
mod reader_tests {
    use std::sync::LazyLock;

    use proptest::prelude::*;
    use tantivy::doc;
    use test_case::test_case;

    use super::*;
    use crate::{
        schema::{FieldDef, TableSchema, TantivyFieldConfig},
        tantivy::{build_for_table, udf::PredNode},
    };

    /// Docs whose text contains tokens tantivy's `QueryParser` grammar would
    /// swallow (`-x` → MustNot, bare `NOT` → operator).
    fn ngram_index() -> Index {
        let table = TableSchema {
            rollups: vec![],
            table_name: "t".into(),
            partitions: vec![],
            sorting_columns: vec![],
            z_order_columns: vec![],
            time_column: None,
            dedup_keys: vec![],
            dedup_tiebreak: None,
            tombstone_column: None,
            version_append: false,
            fields: ["body", "level", "legacy"]
                .into_iter()
                .map(|name| FieldDef {
                    name: name.into(),
                    data_type: "String".into(),
                    nullable: true,
                    // body → positional ngram3 (default), level → raw single token, legacy → the
                    // position-free ngram3 every pre-`tf_ngram3p` index holds ("values" keeps it).
                    tantivy: Some(TantivyFieldConfig {
                        indexed: true,
                        tokenizer: (name == "level").then(|| "raw".to_string()),
                        flatten: (name == "legacy").then(|| "values".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .collect(),
        };
        let built = build_for_table(&table);
        let index = Index::create_in_ram(built.schema.clone());
        crate::tantivy::register_tokenizers(&index);
        let (body, level, legacy) = (built.user_fields["body"].field, built.user_fields["level"].field, built.user_fields["legacy"].field);
        let mut w = index.writer(15_000_000).expect("writer");
        let docs = [
            ("accept -header now", "-alpha"),
            ("err -1234 code", "ERROR"),
            ("foo NOT bar baz", "two words"),
            ("unrelated payload", "INFO"),
            ("deadlo then a lock", "INFO"),
            (r#"{"err":"ER_LOCK_DEADLOCK: Deadlock found"}"#, "WARN"),
            ("Ünïcödé façade straße", "INFO"),
        ];
        for (i, (text, lvl)) in docs.iter().enumerate() {
            w.add_document(doc!(built.timestamp => i as i64, built.id => format!("id{i}"), body => *text, level => *lvl, legacy => *text)).expect("add");
        }
        w.commit().expect("commit");
        index
    }

    static NGRAM_INDEX: LazyLock<Index> = LazyLock::new(ngram_index);

    /// Sorted hit ids, comma-joined (`""` = no hits). `Err` is what callers
    /// treat as "no prefilter available, scan everything".
    fn hit_ids_on(column: &str, query: &str) -> std::result::Result<String, String> {
        let node = PredNode::Leaf(TextMatchPred { column: column.into(), query: query.into() });
        hit_ids(&node)
    }

    fn hit_ids(node: &PredNode) -> std::result::Result<String, String> {
        let PredsQuery::Query(q) = build_node_query(&NGRAM_INDEX, node).map_err(|e| e.to_string())? else { panic!("field must exist") };
        Ok(query_index(&NGRAM_INDEX, &*q, None).map_err(|e| e.to_string())?.into_iter().map(|h| h.id).sorted().join(","))
    }

    #[test_case("dlo xx" => "" ; "a short trailing word can rule out every candidate")]
    #[test_case("DEADLO th" => "id4" ; "literal spaces preserve adjacency")]
    #[test_case("deadlo[^[:alnum:]]+lock" => "id4,id5" ; "separator patterns still use the broad word conjunction")]
    fn routed_regex_hits(pattern: &str) -> String {
        use datafusion::prelude::{col, lit};
        let hint = datafusion::logical_expr::ScalarUDF::from(crate::tantivy::udf::RoutingHintUdf::default());
        let expr = hint.call(vec![col("body"), lit(pattern), lit("regex")]);
        hit_ids(&crate::tantivy::udf::collect_text_match_tree(&[expr]).expect("routed")).expect("search")
    }

    // `body` (ngram3): query-grammar chars in routed substrings must still hit,
    // short tokens broaden instead of emptying, and an all-short literal scans.
    #[test_case("body", "accept -header" => Ok("id0".to_string()) ; "`-` adjacent to whitespace used to become a MustNot clause")]
    #[test_case("body", "err -1234" => Ok("id1".to_string()) ; "`-` before digits")]
    #[test_case("body", "foo NOT bar" => Ok("id2".to_string()) ; "bare `NOT` used to be parsed as an operator")]
    #[test_case("body", "header" => Ok("id0".to_string()) ; "single word")]
    #[test_case("body", "accept -header now" => Ok("id0".to_string()) ; "full literal")]
    #[test_case("body", "ACCEPT" => Ok("id0".to_string()) ; "case-insensitive (LowerCaser in tf_ngram3)")]
    #[test_case("body", "accept*" => Ok("id0".to_string()) ; "LIKE 'foo%' prefix marker dropped (substring superset of prefix)")]
    #[test_case("body", "zzzqqq" => Ok(String::new()) ; "still selective: literal in no doc returns nothing")]
    #[test_case("body", "header xy" => Ok("id0".to_string()) ; "a <3-char word yields no trigram, is dropped (broadens), never empties")]
    #[test_case("body", "xy" => matches Err(_) ; "nothing left to query: all-short literal errors so callers scan")]
    // Positional grams: a word matches only as a substring, so every trigram present but apart
    // (id4) is no longer a candidate; the position-free legacy index still over-selects.
    #[test_case("body", "deadlock" => Ok("id5".to_string()) ; "phrase needs the grams adjacent")]
    #[test_case("body", "DEADLOCK" => Ok("id5".to_string()) ; "phrase stays case-insensitive")]
    #[test_case("body", "ER_LOCK_DEADLOCK" => Ok("id5".to_string()) ; "a routable punctuated literal is one phrase")]
    #[test_case("body", "lock deadlock" => Ok("id5".to_string()) ; "one phrase per word, ANDed")]
    #[test_case("body", "lock" => Ok("id4,id5".to_string()) ; "a single gram is a plain term")]
    #[test_case("body", "dlo" => Ok("id4,id5".to_string()) ; "a three-char word is one gram")]
    #[test_case("legacy", "deadlock" => Ok("id4,id5".to_string()) ; "legacy ngram3 conjunction over-selects, a superset")]
    #[test_case("body", "facade" => Ok("id6".to_string()) ; "ASCII folding keeps the grams adjacent")]
    #[test_case("body", "FAÇADE" => Ok("id6".to_string()) ; "folded and lowercased query side")]
    #[test_case("body", "straße" => Ok("id6".to_string()) ; "a gram that folds to four chars keeps its offset")]
    #[test_case("body", "ünïcödé" => Ok("id6".to_string()) ; "multi-byte characters")]
    // `level` (raw): the whole indexed value is ONE token.
    #[test_case("level", "ERROR" => Ok("id1".to_string()) ; "raw term matches the whole indexed value")]
    #[test_case("level", "-alpha" => Ok("id0".to_string()) ; "a leading `-` used to parse as a lone MustNot clause (no hits)")]
    #[test_case("level", "two words" => Ok("id2".to_string()) ; "whitespace used to AND-split a value indexed as ONE raw token")]
    #[test_case("level", "error" => Ok(String::new()) ; "raw stays case-sensitive")]
    #[test_case("level", "two" => Ok(String::new()) ; "raw stays exact: no partial match")]
    fn text_match_prefilter_hits(column: &str, query: &str) -> std::result::Result<String, String> {
        hit_ids_on(column, query)
    }

    /// The kill switch: with phrases off, a positional field answers exactly as the legacy
    /// trigram conjunction over the same text does.
    #[test_case("deadlock" ; "scattered grams match again")]
    #[test_case("lock deadlock" ; "several words")]
    #[test_case("ER_LOCK_DEADLOCK" ; "punctuated literal")]
    #[test_case("straße" ; "folded text")]
    #[test_case("zzzqqq" ; "no match")]
    fn phrases_off_answers_as_the_legacy_conjunction(query: &str) {
        let hits = |column: &str| {
            let field = NGRAM_INDEX.schema().get_field(column).expect("field");
            let FieldType::Str(o) = NGRAM_INDEX.schema().get_field_entry(field).field_type().clone() else { panic!("text field") };
            let q =
                analyzed_conjunction_query(&NGRAM_INDEX, field, o.get_indexing_options().expect("indexed").tokenizer(), query, false, false).expect("query");
            query_index(&NGRAM_INDEX, &*q, None).expect("search").into_iter().map(|h| h.id).sorted().join(",")
        };
        assert_eq!(hits("body"), hits("legacy"), "{query}");
    }

    fn body_index(tokenizer: &str, texts: &[String]) -> (Index, Field) {
        let mut schema = tantivy::schema::Schema::builder();
        let indexing = tantivy::schema::TextFieldIndexing::default().set_tokenizer(tokenizer).set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let body = schema.add_text_field("body", tantivy::schema::TextOptions::default().set_indexing_options(indexing));
        let index = Index::create_in_ram(schema.build());
        crate::tantivy::register_tokenizers(&index);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).expect("writer");
        for text in texts {
            writer.add_document(doc!(body => text.as_str())).expect("add");
        }
        writer.commit().expect("commit");
        (index, body)
    }

    fn body_hits(index: &Index, body: Field, literal: &str) -> usize {
        let FieldType::Str(options) = index.schema().get_field_entry(body).field_type().clone() else { panic!("text field") };
        let tokenizer = options.get_indexing_options().expect("indexed").tokenizer().to_owned();
        let query = analyzed_conjunction_query(index, body, &tokenizer, literal, true, true).expect("query");
        index.reader().expect("reader").searcher().search(&*query, &tantivy::collector::Count).expect("search")
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]
        /// A missed substring is a row missing from an answer, wherever it falls in the windows.
        #[test]
        fn windowed_grams_find_every_substring(text in "([a-d]|[ABß Ü\\-Σ]){3,5000}", at in any::<prop::sample::Index>(), len in 3usize..400) {
            let chars: Vec<char> = text.chars().collect();
            let start = at.index(chars.len() - 2);
            let literal: String = chars[start..(start + len).min(chars.len())].iter().collect();
            for tokenizer in [crate::tantivy::NGRAM3W_TOKENIZER, crate::tantivy::NGRAM3P_TOKENIZER] {
                let (index, body) = body_index(tokenizer, std::slice::from_ref(&text));
                prop_assert_eq!(body_hits(&index, body, &literal), 1, "{}", tokenizer);
            }
        }
    }

    /// What windows give up and what they keep: a long text rejects grams far apart, a short one
    /// any that are not adjacent.
    #[test]
    fn windowed_grams_reject_scattered_ones() {
        let apart = |filler: usize| format!("deadlo {} lock", "x".repeat(filler));
        let (index, body) = body_index(crate::tantivy::NGRAM3W_TOKENIZER, &[apart(5), apart(4000), format!("{}deadlock", "x".repeat(4000))]);
        assert_eq!(body_hits(&index, body, "deadlock"), 1);
        assert_eq!(body_hits(&index, body, "lock"), 3);
    }

    /// `id LIKE 'e%'` on prod returned 573 of 19,056 rows: a raw `foo*` went through the
    /// query parser's prefix query, which silently expands to at most 50 terms, and the
    /// prefilter then excluded every other row. Raw prefixes must match every term.
    #[test_case("ab*" => 60 ; "more distinct terms than the parser's expansion cap")]
    #[test_case("ab-5*" => 11 ; "a narrower prefix")]
    #[test_case("two w*" => 1 ; "a raw value containing a space")]
    #[test_case("zz*" => 0 ; "no term has the prefix")]
    #[test_case("ab-5" => 1 ; "exact raw term sanity")]
    fn a_raw_prefix_matches_every_term(query: &str) -> usize {
        let mut index = ngram_index();
        let schema = index.schema();
        let (level, id, ts) = (schema.get_field("level").unwrap(), schema.get_field(ID_FIELD).unwrap(), schema.get_field(TS_FIELD).unwrap());
        let mut w = index.writer(15_000_000).expect("writer");
        (0..60).for_each(|i| _ = w.add_document(doc!(ts => 100 + i as i64, id => format!("p{i}"), level => format!("ab-{i}"))).expect("add"));
        w.commit().expect("commit");
        drop(w);
        index.set_default_multithread_executor().expect("executor");
        let node = PredNode::Leaf(TextMatchPred { column: "level".into(), query: query.into() });
        let PredsQuery::Query(q) = build_node_query(&index, &node).expect("query") else { panic!("field must exist") };
        query_index(&index, &*q, None).expect("search").len()
    }
}

/// How a published index's docs map to physical rows of the file it covers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Ordinality {
    /// Indexed before the writer's sort, or merged from other files: no physical claim.
    Unknown,
    /// `_row_ordinal` is the row position: built by reading the committed file back.
    Physical,
    /// The index's row remap holds the position.
    Remapped,
}

/// `columns` of every row of the parquet file at `rel`, row-encoded so equal values compare
/// equal across files and hashed to 128 bits (a collision is never expected at file scale);
/// `types` casts to another file's column types first. The last
/// column is the version tiebreak and must be non-null: a null tiebreak no longer separates
/// two versions of a key, so a row could be paired with the wrong one.
async fn version_keys(
    store: Arc<dyn ObjectStore>, rel: &str, columns: &[String], types: Option<&[arrow::datatypes::DataType]>,
) -> Result<(Vec<arrow::datatypes::DataType>, Vec<u128>)> {
    use deltalake::datafusion::parquet::arrow::{ProjectionMask, async_reader::ParquetRecordBatchStreamBuilder};
    use futures::TryStreamExt;
    let path = ObjPath::from(rel);
    let size = store.head(&path).await.with_context(|| format!("head {rel}"))?.size;
    let builder = ParquetRecordBatchStreamBuilder::new(crate::storage::ObjectStoreReader::new(store, path, size)).await?;
    let schema = builder.schema().clone();
    let indices = columns.iter().map(|c| schema.index_of(c)).collect::<std::result::Result<Vec<_>, _>>()?;
    let mask = ProjectionMask::roots(builder.parquet_schema(), indices.iter().copied());
    let types: Vec<arrow::datatypes::DataType> =
        types.map(<[_]>::to_vec).unwrap_or_else(|| indices.iter().map(|&i| schema.field(i).data_type().clone()).collect());
    let converter = arrow::row::RowConverter::new(types.iter().cloned().map(arrow::row::SortField::new).collect())?;
    let mut stream = builder.with_projection(mask).build()?;
    let mut keys = vec![];
    while let Some(batch) = stream.try_next().await? {
        let projected = batch.schema();
        let cols =
            columns.iter().zip(&types).map(|(name, ty)| Ok(arrow::compute::cast(batch.column(projected.index_of(name)?), ty)?)).collect::<Result<Vec<_>>>()?;
        anyhow::ensure!(cols.last().is_none_or(|tiebreak| tiebreak.null_count() == 0), "{rel} has rows without a version tiebreak");
        keys.extend(converter.convert_columns(&cols)?.iter().map(|row| twox_hash::XxHash3_128::oneshot(row.as_ref())));
    }
    Ok((types, keys))
}

// ===== service =====
// `TantivyIndexService` owns the object_store handle and produces the
// `TantivyIndexCallback` used by `BufferedWriteLayer`.
//
// Index keying: a commit that added exactly one parquet file is keyed by that
// file's table-relative path (partition-mirrored blob); anything else falls
// back to a fresh `"bucket-{uuid}"` key.

use std::{collections::BTreeMap, sync::atomic::AtomicI64};

use chrono::Utc;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::{
    config::TantivyConfig,
    tantivy::{ManifestEntry, MergeMode},
    write::TantivyIndexCallback,
};

/// Owns the object store + tantivy config and produces a callback.
#[derive(Debug)]
pub struct TantivyIndexService {
    pub object_store: Arc<dyn ObjectStore>,
    pub config: Arc<TantivyConfig>,
    /// Max `max_timestamp_micros` across every index this process has
    /// successfully published; `i64::MIN` until the first one. Feeds the
    /// `index_lag_seconds` gauge.
    newest_indexed_micros: AtomicI64,
    /// The reader this process serves queries from, if it has one, so a publish
    /// can seed its extracted-index cache and invalidate its manifest.
    /// `Weak` because both are `Arc`-held by `Database`; a strong ref here
    /// would make the pair mutually immortal.
    reader: Mutex<Option<std::sync::Weak<TantivySearchService>>>,
    /// Data-volume root for index-build scratch space. Explicit rather than
    /// `std::env::temp_dir()`, which is not sized for it.
    scratch_root: PathBuf,
    /// Files some task is producing an index for.
    claimed: DashSet<String>,
}

/// How a built index reaches the manifest and the reader.
#[derive(Clone, Copy, PartialEq)]
enum Publish {
    Now,
    /// The caller commits the returned entry.
    Batched,
    /// `Batched`, replacing an index that still serves: a failed build keeps the old one, and the
    /// new one stays out of the reader's disk cache, where a backlog of old files would evict hot ones.
    Conversion,
}

/// Exclusive right to index one file, released on drop.
pub struct IndexClaim<'a>(&'a DashSet<String>, String);

impl Drop for IndexClaim<'_> {
    fn drop(&mut self) {
        self.0.remove(&self.1);
    }
}

impl TantivyIndexService {
    /// `None` while another task holds `uri`.
    pub fn claim(&self, uri: &str) -> Option<IndexClaim<'_>> {
        self.claimed.insert(uri.to_owned()).then(|| IndexClaim(&self.claimed, uri.to_owned()))
    }

    /// Whether the stored manifest already holds an index backfill would keep for this file. A
    /// shard its root does not list, left by an interrupted publish, is invisible to searches.
    pub async fn covers_current(&self, table: &str, project_id: &str, rel: &str, uri: &str) -> bool {
        let (store, name) = (self.object_store.as_ref(), super::shard_of(rel));
        let Some(schema) = crate::schema::get_schema(table) else { return false };
        super::load_manifest_root(store, table, project_id).await.is_ok_and(|(root, _)| root.shards.contains(&name))
            && super::load_manifest_shard(store, table, project_id, &name)
                .await
                .is_ok_and(|shard| shard.entries.values().any(|e| e.covers_current_elements(schema) && e.covered_files.iter().any(|u| u == uri)))
    }

    /// Repack recent `tar.zst` indexes as bundles, newest first, until `deadline`. A cold
    /// `tar.zst` index is skipped by searches until a whole-blob install lands, and the warm
    /// queue drops most of those; a bundle is searched in place by range reads instead.
    pub async fn convert_to_bundles(&self, table: &str, days: u32, deadline: Instant) -> Result<usize> {
        let cutoff = crate::support::now_micros() - i64::from(days) * 86_400_000_000;
        let store = self.object_store.as_ref();
        let mut todo = vec![];
        for project in super::list_manifest_projects(store, table).await? {
            let manifest = super::load_manifest(store, table, &project).await?;
            let redundant = manifest.redundant_keys();
            todo.extend(manifest.entries.into_iter().filter_map(|(key, e)| {
                let current = e.bundle_head.is_none() && usable_entry(&e) && !redundant.contains(&key);
                Some((e.max_timestamp_micros.filter(|&t| current && t >= cutoff)?, project.clone(), key, e.index?))
            }));
        }
        todo.sort_unstable_by_key(|t| std::cmp::Reverse(t.0));
        let level = self.config.compression_level();
        Ok(futures::stream::iter(todo.into_iter().take_while(|_| Instant::now() < deadline))
            .map(|(_, project, key, old)| async move {
                convert_entry(store, self.reader().as_deref(), table, &project, &key, &old, level, &self.scratch_root, false).await
            })
            .buffer_unordered(BUNDLE_CONVERSIONS)
            .filter_map(|r| futures::future::ready(r.inspect_err(|e| warn!("tantivy bundle conversion failed for {table}: {e:#}")).ok().filter(|&s| s)))
            .count()
            .await)
    }

    fn pack(&self) -> super::Pack {
        super::Pack { level: self.config.compression_level(), bundle: self.config.timefusion_tantivy_bundle_writes }
    }

    pub fn new(object_store: Arc<dyn ObjectStore>, config: Arc<TantivyConfig>, scratch_root: PathBuf) -> Self {
        crate::tantivy::reap_orphaned_scratch_dirs(&scratch_root);
        Self { object_store, config, newest_indexed_micros: AtomicI64::new(i64::MIN), reader: Mutex::new(None), scratch_root, claimed: DashSet::new() }
    }

    /// Attach the reader whose cache publishes should seed. Optional: without
    /// it the first query simply downloads the blob back.
    pub fn with_reader(&self, reader: &Arc<TantivySearchService>) {
        *self.reader.lock() = Some(Arc::downgrade(reader));
    }

    fn reader(&self) -> Option<Arc<TantivySearchService>> {
        self.reader.lock().as_ref().and_then(std::sync::Weak::upgrade)
    }

    /// Drop the attached reader's cached manifest, if there is one.
    fn invalidate_reader(&self, table: &str, project_id: &str) {
        if let Some(reader) = self.reader() {
            reader.invalidate_manifest(table, project_id);
        }
    }

    /// Newest indexed timestamp seen so far (microseconds). `None` until this
    /// process has published an index.
    pub fn newest_indexed_micros(&self) -> Option<i64> {
        Some(self.newest_indexed_micros.load(Ordering::Relaxed)).filter(|&v| v != i64::MIN)
    }

    /// Index supplied batches without claiming physical Parquet row order.
    /// Server flushes use `server::tantivy_index_callback` to index committed files.
    pub fn batch_callback(self: Arc<Self>) -> TantivyIndexCallback {
        Arc::new(move |project_id, table_name, batches, added_files| {
            let svc = self.clone();
            Box::pin(async move {
                if batches.is_empty() || !svc.config.is_table_indexed(&table_name) {
                    return Ok(());
                }
                svc.build_and_publish(&project_id, &table_name, batches, added_files).await
            })
        })
    }

    /// Build+pack `batches`, upload the blob, and upsert the manifest entry. On
    /// build failure records a failed entry (index=None, error set) and returns
    /// the error.
    async fn build_and_publish(
        &self, project_id: &str, table_name: &str, batches: Vec<arrow::record_batch::RecordBatch>, added_files: Vec<String>,
    ) -> Result<()> {
        // Partition-mirrored 1:1 path when the commit added exactly one file.
        // Multi-file commits keep the one-blob-covers-all shape: rows can't be
        // attributed to files without re-deriving the partition split, and a
        // multi-covered entry is still correct for coverage.
        let (key, blob_path) = match added_files.as_slice() {
            [uri] => parquet_rel_of_uri(uri).map(|rel| (rel.to_string(), super::index_path_for_parquet(table_name, rel))),
            _ => None,
        }
        .unwrap_or_else(|| {
            let uuid = Uuid::new_v4().to_string();
            (format!("bucket-{uuid}"), super::blob_path(table_name, project_id, &uuid))
        });
        // Flush path: batches are indexed BEFORE the Delta writer's sort, so doc
        // order ≠ parquet row order and ordinals must not drive row selection;
        // merging is deferred to keep it off the ingest path.
        let (ordinals, merge) = (Ordinality::Unknown, MergeMode::Deferred);
        let svc_table = crate::schema::get_schema(table_name).with_context(|| format!("schema not found for {table_name}"))?;
        let pack = self.pack();
        let scratch = self.scratch_root.clone();
        let pack_result = tokio::task::spawn_blocking(move || {
            let (blob, stats) = super::build_and_pack(svc_table, &batches, pack, merge, &scratch)?;
            super::verify_blob(&blob).context("verify packed blob")?;
            Ok::<_, anyhow::Error>((blob, stats))
        })
        .await
        .context("join build")?;
        self.publish_built_index(table_name, project_id, &key, blob_path, added_files, ordinals, pack_result, Publish::Now).await.map(|_| ())
    }

    /// Build & publish an index for a single already-committed parquet file,
    /// reading it back from `delta_store` (rooted at the table), keyed by the
    /// table-RELATIVE `parquet_rel` at the deterministic partition-mirrored
    /// path. `parquet_uri` is the same file as it appears in
    /// `get_file_uris()` — recorded in `covered_files` so the coverage gate
    /// and `gc_after_compaction` (both URI-keyed) recognize the entry. Idempotent.
    pub async fn build_index_for_file(
        &self, table_name: &str, project_id: &str, parquet_rel: &str, parquet_uri: &str, delta_store: Arc<dyn ObjectStore>,
    ) -> Result<()> {
        self.build_index_for_file_inner(table_name, project_id, parquet_rel, parquet_uri, delta_store, Publish::Now).await.map(|_| ())
    }

    /// As `build_index_for_file`, but returns the manifest entry INSTEAD of
    /// writing it, so a caller building many files for one project can commit
    /// them in a single manifest write (see `upsert_manifest_many`).
    ///
    /// Only the manifest record is deferred; the blob is uploaded as usual. A
    /// crash before the batch commit leaves an orphan blob and an uncovered
    /// file that the next (idempotent) pass rebuilds, so keep batches bounded.
    pub async fn build_index_for_file_deferred(
        &self, table_name: &str, project_id: &str, parquet_rel: &str, parquet_uri: &str, delta_store: Arc<dyn ObjectStore>, converting: bool,
    ) -> Result<(String, ManifestEntry)> {
        let publish = if converting { Publish::Conversion } else { Publish::Batched };
        self.build_index_for_file_inner(table_name, project_id, parquet_rel, parquet_uri, delta_store, publish).await
    }

    async fn build_index_for_file_inner(
        &self, table_name: &str, project_id: &str, parquet_rel: &str, parquet_uri: &str, delta_store: Arc<dyn ObjectStore>, publish: Publish,
    ) -> Result<(String, ManifestEntry)> {
        let path = super::index_path_for_parquet(table_name, parquet_rel);
        let table = crate::schema::get_schema(table_name).with_context(|| format!("schema not found for {table_name}"))?;
        let result = super::build_parquet_and_pack(delta_store, parquet_rel, table, self.pack(), MergeMode::Now, &self.scratch_root).await;
        self.publish_built_index(table_name, project_id, parquet_rel, path, vec![parquet_uri.to_string()], Ordinality::Physical, result, publish).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn publish_built_index(
        &self, table_name: &str, project_id: &str, manifest_key: &str, blob_path: object_store::path::Path, covered_files: Vec<String>, ordinals: Ordinality,
        result: Result<(bytes::Bytes, crate::tantivy::IndexBuildStats)>, publish: Publish,
    ) -> Result<(String, ManifestEntry)> {
        let (blob, stats) = match result {
            Ok(v) => v,
            Err(e) => {
                if publish != Publish::Conversion {
                    let entry = ManifestEntry::failed(format!("build failed: {e}"), covered_files);
                    let _ = upsert_manifest(self.object_store.as_ref(), table_name, project_id, manifest_key, entry).await;
                }
                warn!("tantivy build failed for {project_id}/{table_name}: {e}");
                return Err(e);
            }
        };
        // `segments` is the cheap proxy for scale: the writer serializes one
        // each time its 64 MB arena fills.
        tracing::info!(project_id, table_name, rows = stats.rows, index_bytes = blob.len(), segments = stats.segments, event = "tantivy_index_built");
        // Upload before seeding: S3 is the source of truth, and seeding after a
        // failed upload leaves a locally-readable index nothing points at.
        let blob_path = super::generation_blob_path(&blob_path, uuid::Uuid::new_v4());
        super::upload(self.object_store.as_ref(), &blob_path, blob.clone()).await?;
        let bundle_head = super::hotcache::is_bundle(&blob).then(|| super::hotcache::head_len(&blob)).transpose()?;
        if publish != Publish::Conversion {
            self.seed_reader_cache(table_name, project_id, manifest_key, blob_path.as_ref(), blob).await;
        }
        let entry = ManifestEntry {
            element_fields: stats.element_fields,
            fields: stats.fields,
            index: Some(blob_path.to_string()),
            rows: stats.rows,
            built_at: Utc::now(),
            schema_version: SCHEMA_VERSION,
            min_timestamp_micros: stats.min_timestamp_micros,
            max_timestamp_micros: stats.max_timestamp_micros,
            error: None,
            covered_files,
            ordinals_valid: ordinals == Ordinality::Physical,
            remapped: ordinals == Ordinality::Remapped,
            key_ordinals: ordinals != Ordinality::Unknown,
            bundle_head,
            positional: true,
        };
        if publish == Publish::Now {
            upsert_manifest(self.object_store.as_ref(), table_name, project_id, manifest_key, entry.clone()).await?;
        }
        // Our own write must never wait out the manifest TTL. Applied for a
        // deferred entry too: the blob IS uploaded, so consulting it is already
        // correct; the batch commit only makes it durable.
        if let Some(reader) = self.reader() {
            reader.apply_published_entry(table_name, project_id, manifest_key, entry.clone());
        }
        if let Some(ts) = stats.max_timestamp_micros {
            self.newest_indexed_micros.fetch_max(ts, Ordering::Relaxed);
        }
        Ok((manifest_key.to_string(), entry))
    }

    /// Install a just-published blob into the reader's extracted-index cache so
    /// the first query needing it reads local disk instead of S3. Strictly
    /// best-effort — every failure path falls back to download-on-first-read,
    /// so this can never fail a flush.
    async fn seed_reader_cache(&self, table: &str, project_id: &str, manifest_key: &str, blob_path: &str, blob: bytes::Bytes) {
        if !self.config.seed_cache_on_publish() {
            return;
        }
        let Some(reader) = self.reader() else { return };
        let dir = super::local_cache_path(&reader.cache_root, table, project_id, &cache_generation_key(file_uuid(manifest_key), blob_path));
        let source = blob_path.to_string();
        let failure = match tokio::task::spawn_blocking(move || install_blob_into_cache(&dir, &blob[..], &source)).await {
            Ok(Ok(())) => return SearchStats::add(&reader.stats.cache_seeded, 1),
            Ok(Err(e)) => format!("tantivy cache seed failed for {project_id}/{table}: {e:#}"),
            Err(e) => format!("tantivy cache seed join failed for {project_id}/{table}: {e}"),
        };
        SearchStats::add(&reader.stats.cache_seed_failures, 1);
        debug!("{failure}");
    }

    pub(crate) async fn publish_count_proof(
        &self, table: &str, project: &str, date: chrono::NaiveDate, proof: super::visibility::PartitionCountProof,
    ) -> Result<()> {
        super::mutate(self.object_store.as_ref(), table, project, |manifest| {
            manifest.count_proofs.insert(date, proof);
            // A thirty-day chart can intersect thirty-one UTC partitions.
            while manifest.count_proofs.len() > 32 {
                manifest.count_proofs.pop_first();
            }
            ((), true)
        })
        .await?;
        self.invalidate_reader(table, project);
        Ok(())
    }

    /// Carry existing coverage FORWARD across a compaction (by extending
    /// `covered_files`) instead of re-indexing its output: a rewrite's output
    /// holds exactly its inputs' rows under the same ids.
    ///
    /// **The guard is the whole correctness argument:** every removed file must
    /// already be covered, or the output holds rows no index has seen and
    /// marking it covered is a FALSE NEGATIVE — intolerable, since the read path
    /// trusts coverage to skip files. Then this returns `false` and the caller
    /// rebuilds.
    ///
    /// Stale membership is safe the other way: it yields false POSITIVES the
    /// scan filters. `ordinals_valid` is surrendered because row ordinals are
    /// per-file positions and the output's are not the inputs'.
    ///
    /// Returns whether the carry-forward applied.
    pub async fn carry_forward_after_compaction(&self, table: &str, project_id: &str, removed: &[String], added: &[String]) -> Result<bool> {
        if removed.is_empty() || added.is_empty() {
            return Ok(false);
        }
        // Callers disagree on path form: the optimize path passes absolute URIs
        // (`get_file_uris`), the wave path Delta-relative `add.path`. Comparing
        // them raw never matches, so anchor both on the table-relative form.
        let rel_of = |u: &str| parquet_rel_of_uri(u).unwrap_or(u).to_string();
        let removed_rel: HashSet<String> = removed.iter().map(|u| rel_of(u)).collect();
        let applied = super::mutate(self.object_store.as_ref(), table, project_id, |m| {
            // EXACTLY the reader's usability predicate: an entry the reader
            // filters out cannot be evidence that an input is covered, or it
            // would vouch here and be invisible at query time (false negative).
            let covered: HashSet<String> = m.entries.values().filter(|e| usable_entry(e)).flat_map(|e| e.covered_files.iter().map(|u| rel_of(u))).collect();
            let carries = |e: &ManifestEntry| usable_entry(e) && e.covered_files.iter().any(|u| removed_rel.contains(&rel_of(u)));
            // Each carried entry is one more index every query over the output searches: today's
            // packed files accumulated ~550 (2.8 s of fan-out per query). Past the cap the caller
            // rebuilds one index, and the inputs' entries age out with their files.
            let carried = m.entries.values().filter(|e| carries(e)).count();
            let uncovered = removed_rel.iter().filter(|u| !covered.contains(*u)).count();
            if uncovered > 0 || carried > MAX_CARRIED_ENTRIES {
                let rows: u64 = m.entries.values().filter(|e| carries(e)).map(|e| e.rows).sum();
                info!(table, project_id, uncovered, carried, carried_rows = rows, event = "tantivy_carry_declined");
                return (false, false);
            }
            m.entries.values_mut().filter(|e| carries(e)).for_each(|e| {
                let fresh: Vec<String> = added.iter().filter(|u| !e.covered_files.contains(u)).cloned().collect();
                e.covered_files.extend(fresh);
                e.key_ordinals |= e.physical_ordinals();
                e.ordinals_valid = false;
                e.remapped = false;
            });
            (carried > 0, carried > 0)
        })
        .await?;
        if applied {
            metrics::counter!(crate::database::scan_metric_names::TANTIVY_CARRIED_FORWARD).increment(added.len() as u64);
            self.invalidate_reader(table, project_id);
        }
        Ok(applied)
    }

    /// Cover a rewrite's outputs from its inputs' indexes: carried when few enough, else merged.
    /// A merge failure only costs the caller's rebuild. `output_rows`, when known, bounds drift.
    /// [`Self::remap_merge`] goes first: it keeps physical ordinals, so its output seeds the next
    /// remap and backfill never rebuilds it. A `converged` output, one backfill rebuilds
    /// regardless, takes only that; when it cannot prove every row, the caller's rebuild is the
    /// single pass.
    #[allow(clippy::too_many_arguments)]
    pub async fn carry_forward(
        &self, table: &str, project_id: &str, removed: &[String], added: &[String], output_rows: Option<u64>, store: Arc<dyn ObjectStore>, converged: bool,
    ) -> Result<bool> {
        if self.carry_forward_after_compaction(table, project_id, removed, added).await? {
            return Ok(true);
        }
        let remapped = self
            .remap_merge(table, project_id, removed, added, store, false)
            .await
            .inspect_err(|error| warn!(table, project_id, %error, event = "tantivy_remap_merge_failed"))
            .is_ok_and(|published| !published.is_empty());
        if remapped || converged {
            return Ok(remapped);
        }
        Ok(self
            .merge_forward_after_compaction(table, project_id, removed, added, output_rows)
            .await
            .inspect_err(|error| warn!(table, project_id, %error, event = "tantivy_merge_forward_failed"))
            .unwrap_or(false))
    }

    /// When [`Self::carry_forward_after_compaction`] declines only because the output would
    /// carry more than [`MAX_CARRIED_ENTRIES`] indexes, merge those indexes into ONE for the
    /// output instead of re-indexing its parquet. Same soundness as carrying — the merged
    /// index is a superset of the output's rows — at the cost of a segment merge, without
    /// decoding or tokenizing. `Ok(false)` (an uncovered input, or entries that disagree on
    /// what they index) leaves the caller to rebuild.
    ///
    /// A merge keeps every doc its inputs held, including versions and duplicates the rewrite
    /// dropped, where a rebuild starts from the output's live rows. So it declines once the
    /// inputs hold more than [`MAX_MERGED_DRIFT`]× the output's rows (or that count is unknown),
    /// letting a rebuild reset it.
    pub async fn merge_forward_after_compaction(
        &self, table: &str, project_id: &str, removed: &[String], added: &[String], output_rows: Option<u64>,
    ) -> Result<bool> {
        let (Some(reader), Some(first_added)) = (self.reader(), added.first()) else { return Ok(false) };
        let rel_of = |u: &str| parquet_rel_of_uri(u).unwrap_or(u).to_string();
        let removed_rel: HashSet<String> = removed.iter().map(|u| rel_of(u)).collect();
        let manifest = super::load_manifest(self.object_store.as_ref(), table, project_id).await?;
        let carried: Vec<(String, ManifestEntry)> =
            manifest.entries.into_iter().filter(|(_, e)| usable_entry(e) && e.covered_files.iter().any(|u| removed_rel.contains(&rel_of(u)))).collect();
        let covered: HashSet<String> = carried.iter().flat_map(|(_, e)| e.covered_files.iter().map(|u| rel_of(u))).collect();
        let Some((_, first)) = carried.first() else { return Ok(false) };
        let alike = |e: &ManifestEntry| e.positional && e.fields == first.fields && e.element_fields == first.element_fields;
        let rows: u64 = carried.iter().map(|(_, e)| e.rows).sum();
        // Fail closed: an output the caller cannot price is rebuilt, as before merging existed.
        let drifted = output_rows.is_none_or(|live| rows > live.saturating_mul(MAX_MERGED_DRIFT));
        if carried.len() < 2 || drifted || removed_rel.is_empty() || !removed_rel.is_subset(&covered) || !carried.iter().all(|(_, e)| alike(e)) {
            return Ok(false);
        }
        let mut indexes = Vec::with_capacity(carried.len());
        for (key, e) in &carried {
            let blob = e.index.as_deref().context("usable entry has an index")?;
            indexes.push(reader.opened(reader.open_index(table, project_id, file_uuid(key), blob, e.bundle_head).await?)?.0);
        }
        let stats = super::IndexBuildStats {
            element_fields: first.element_fields.clone(),
            fields: first.fields.clone(),
            rows,
            batches: 0,
            min_timestamp_micros: carried.iter().map(|(_, e)| e.min_timestamp_micros).collect::<Option<Vec<_>>>().and_then(|v| v.into_iter().min()),
            max_timestamp_micros: carried.iter().map(|(_, e)| e.max_timestamp_micros).collect::<Option<Vec<_>>>().and_then(|v| v.into_iter().max()),
            segments: 1,
        };
        let (pack, scratch) = (self.pack(), self.scratch_root.clone());
        // A failed merge must not publish a failed entry over the output: the caller rebuilds.
        let merged = tokio::task::spawn_blocking(move || {
            let tmp = super::scratch_tempdir(&scratch)?;
            let dir = tantivy::directory::MmapDirectory::open(tmp.path()).map_err(|e| anyhow!("open mmap dir: {e}"))?;
            tantivy::indexer::merge_indices(&indexes, dir).map_err(|e| anyhow!("merge indexes: {e}"))?;
            let blob = pack.pack(tmp.path())?;
            super::verify_blob(&blob).context("verify merged blob")?;
            Ok::<_, anyhow::Error>((blob, stats))
        })
        .await
        .context("join tantivy merge")??;
        let rel = rel_of(first_added);
        self.publish_built_index(
            table,
            project_id,
            &rel,
            super::index_path_for_parquet(table, &rel),
            added.to_vec(),
            Ordinality::Unknown,
            Ok(merged),
            Publish::Now,
        )
        .await?;
        metrics::counter!(crate::database::scan_metric_names::TANTIVY_MERGED_FORWARD).increment(added.len() as u64);
        info!(table, project_id, merged = carried.len(), rows, output_rows, event = "tantivy_merged_forward");
        Ok(true)
    }

    /// Merge the indexes covering a rewrite's inputs into one per output, keeping only the docs
    /// whose row survived, and record each kept doc's physical row in its output
    /// ([`super::ROW_REMAP_FILE`]), so the entry keeps valid ordinals and backfill never
    /// re-tokenizes the file. `removed == added` consolidates one file's fragments the same way.
    ///
    /// Sources are the entries whose docs are rows of their key's file
    /// ([`ManifestEntry::remap_source`]); others are ignored. Docs claim output rows on the
    /// table's version key (dedup keys + tiebreak), one row each. Every merge-on-read version is
    /// stamped with a fresh tiebreak, so rows sharing a key are byte-identical replays and any
    /// pairing among them yields the same rows. Nothing is published — `tantivy_remap_declined`
    /// names why — unless every output row is claimed; the caller then rebuilds.
    pub async fn remap_merge(
        &self, table: &str, project_id: &str, removed: &[String], added: &[String], store: Arc<dyn ObjectStore>, defer: bool,
    ) -> Result<Vec<(String, ManifestEntry)>> {
        let declined = |reason: &str, error: Option<anyhow::Error>| {
            info!(table, project_id, reason, error = error.map(|e| format!("{e:#}")), event = "tantivy_remap_declined");
            Ok(vec![])
        };
        let Some(reader) = self.reader().filter(|_| !added.is_empty()) else { return Ok(vec![]) };
        let schema = crate::schema::get_schema(table).with_context(|| format!("schema not found for {table}"))?;
        let Some(tiebreak) = schema.dedup_tiebreak.clone().filter(|_| !schema.dedup_keys.is_empty()) else { return declined("unversioned", None) };
        let key_columns: Vec<String> = schema.dedup_keys.iter().cloned().chain([tiebreak]).collect();
        let rel_of = |u: &str| parquet_rel_of_uri(u).unwrap_or(u).to_string();
        let removed_rel: HashSet<String> = removed.iter().map(|u| rel_of(u)).collect();
        // A source lives in its key's date shard, which is the date its rewrite stays within.
        let mut sources: Vec<(String, ManifestEntry)> = vec![];
        for shard in removed_rel.iter().map(|rel| super::shard_of(rel)).collect::<std::collections::BTreeSet<_>>() {
            let entries = super::load_manifest_shard(self.object_store.as_ref(), table, project_id, &shard).await?.entries;
            sources.extend(entries.into_iter().filter(|(_, e)| e.remap_source(schema) && e.covered_files.iter().any(|u| removed_rel.contains(&rel_of(u)))));
        }
        if let Some((_, first)) = sources.first().cloned() {
            sources.retain(|(_, e)| e.fields == first.fields && e.element_fields == first.element_fields && e.positional == first.positional);
        }
        let covered: HashSet<String> = sources.iter().flat_map(|(_, e)| e.covered_files.iter().map(|u| rel_of(u))).collect();
        let rows: u64 = sources.iter().map(|(_, e)| e.rows).sum();
        if sources.is_empty() || !removed_rel.is_subset(&covered) {
            return declined("uncovered", None);
        }
        if rows > MAX_REMAP_ROWS {
            return declined("too_large", None);
        }
        let (mut types, mut out_keys) = (None, vec![]);
        for (output, uri) in added.iter().enumerate() {
            let (read, keys) = match version_keys(store.clone(), &rel_of(uri), &key_columns, types.as_deref()).await {
                Ok(read) => read,
                Err(error) => return declined("unreadable", Some(error)),
            };
            out_keys.extend(keys.into_iter().enumerate().map(|(row, key)| (key, output, row)));
            types = Some(read);
        }
        if out_keys.len() as u64 > rows {
            return declined("short", None);
        }
        let mut inputs = Vec::with_capacity(sources.len());
        for (key, e) in &sources {
            let keys = match version_keys(store.clone(), key, &key_columns, types.as_deref()).await {
                Ok((_, keys)) => keys,
                Err(error) => return declined("unreadable", Some(error)),
            };
            let blob = e.index.as_deref().context("usable entry has an index")?;
            inputs.push((reader.opened(reader.open_index(table, project_id, file_uuid(key), blob, e.bundle_head).await?)?.0, keys));
        }
        let (pack, scratch, outputs) = (self.pack(), self.scratch_root.clone(), added.len());
        let built = tokio::task::spawn_blocking(move || {
            out_keys.sort_unstable();
            let mut claimed = tantivy_common::BitSet::with_max_value(u32::try_from(out_keys.len())?);
            let (mut segments, mut alive, mut remap) = (vec![], vec![vec![]; outputs], vec![Vec::<u32>::new(); outputs]);
            for (index, keys) in &inputs {
                for segment in index.searchable_segments()? {
                    let segment_reader = tantivy::SegmentReader::open(&segment)?;
                    let ordinals = super::Ordinals::of(index, &segment_reader)?;
                    let mut kept = vec![tantivy_common::BitSet::with_max_value(segment_reader.max_doc()); outputs];
                    for doc in segment_reader.doc_ids_alive() {
                        let ordinal = ordinals.get(doc).context("source doc lacks a physical ordinal")?;
                        let key = *keys.get(usize::try_from(ordinal)?).context("source ordinal past its file's rows")?;
                        let first = out_keys.partition_point(|(k, ..)| *k < key);
                        let Some(i) = (first..out_keys.len()).take_while(|&i| out_keys[i].0 == key).find(|&i| !claimed.contains(i as u32)) else { continue };
                        claimed.insert(i as u32);
                        let (_, output, row) = out_keys[i];
                        kept[output].insert(doc);
                        remap[output].push(u32::try_from(row)?);
                    }
                    alive.iter_mut().zip(kept).for_each(|(alive, kept)| alive.push(kept));
                    segments.push(segment);
                }
            }
            anyhow::ensure!(claimed.len() == out_keys.len(), "an output row has no doc in its sources' indexes");
            let settings = inputs.first().map(|(index, _)| index.settings().clone()).unwrap_or_default();
            remap
                .into_iter()
                .zip(alive)
                .map(|(remap, kept)| {
                    let alive = kept
                        .iter()
                        .map(|kept| {
                            let mut bytes = vec![];
                            tantivy::fastfield::write_alive_bitset(kept, &mut bytes)?;
                            Ok(Some(tantivy::fastfield::AliveBitSet::open(tantivy::directory::OwnedBytes::new(bytes))))
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let tmp = super::scratch_tempdir(&scratch)?;
                    let dir = tantivy::directory::MmapDirectory::open(tmp.path()).map_err(|e| anyhow!("open mmap dir: {e}"))?;
                    let merged =
                        tantivy::indexer::merge_filtered_segments(&segments, settings.clone(), alive, dir).map_err(|e| anyhow!("merge indexes: {e}"))?;
                    let merged_docs = super::immutable_reader(&merged)?.searcher().num_docs();
                    anyhow::ensure!(merged_docs == remap.len() as u64, "merged {merged_docs} docs for {} remapped rows", remap.len());
                    // Through the index's directory, so the file carries the footer its reads verify.
                    let mut file = tantivy::Directory::open_write(merged.directory(), std::path::Path::new(super::ROW_REMAP_FILE))?;
                    std::io::Write::write_all(&mut file, &remap.iter().flat_map(|row| row.to_le_bytes()).collect::<Vec<u8>>())?;
                    tantivy::directory::TerminatingWrite::terminate(file)?;
                    let blob = pack.pack(tmp.path())?;
                    super::verify_blob(&blob).context("verify merged blob")?;
                    Ok((blob, remap.len() as u64))
                })
                .collect::<Result<Vec<_>>>()
        })
        .await
        .context("join tantivy remap merge")?;
        let built = match built {
            Ok(built) => built,
            Err(error) => return declined("unproven", Some(error)),
        };
        let bound = |f: fn(&ManifestEntry) -> Option<i64>| sources.iter().map(|(_, e)| f(e)).collect::<Option<Vec<_>>>();
        let (lo, hi) =
            (bound(|e| e.min_timestamp_micros).and_then(|v| v.into_iter().min()), bound(|e| e.max_timestamp_micros).and_then(|v| v.into_iter().max()));
        let mut published = Vec::with_capacity(added.len());
        for (uri, (blob, rows)) in added.iter().zip(built) {
            let stats = super::IndexBuildStats {
                element_fields: sources[0].1.element_fields.clone(),
                fields: sources[0].1.fields.clone(),
                rows,
                batches: 0,
                min_timestamp_micros: lo,
                max_timestamp_micros: hi,
                segments: 1,
            };
            let rel = rel_of(uri);
            let path = super::index_path_for_parquet(table, &rel);
            published.push(
                self.publish_built_index(
                    table,
                    project_id,
                    &rel,
                    path,
                    vec![uri.clone()],
                    Ordinality::Remapped,
                    Ok((blob, stats)),
                    if defer { Publish::Batched } else { Publish::Now },
                )
                .await?,
            );
        }
        metrics::counter!(crate::database::scan_metric_names::TANTIVY_MERGED_FORWARD).increment(added.len() as u64);
        info!(table, project_id, sources = sources.len(), outputs = added.len(), rows, event = "tantivy_remap_merged");
        Ok(published)
    }

    /// Targeted compaction GC: drop manifest entries none of whose
    /// `covered_files` are still present in `live_uris`, and prune the departed
    /// files from the entries that survive.
    ///
    /// Keeping a partially-dead entry is sound because the index is a candidate
    /// generator: hits belonging to the departed file are false positives the
    /// scan filters out. Row ORDINALS are not sound across the change — they are
    /// per-file positions, and pruning a two-file entry to one would make
    /// `covered_files.len() == 1` re-enable them against the wrong file — so a
    /// pruned entry gives them up.
    ///
    /// `live_uris` should be the current Delta table's `get_file_uris()` set
    /// after the compaction commit. Entries with empty `covered_files` cannot be
    /// proven to cover live data and are dropped; queries fall back to a full
    /// scan + UDF post-filter until the next flush rebuilds.
    pub async fn gc_after_compaction(&self, table: &str, project_id: &str, live_uris: &[String]) -> Result<GcReport> {
        let live: HashSet<&str> = live_uris.iter().map(String::as_str).collect();
        // Must stay inside `mutate`: outside the per-manifest lock this
        // read-modify-write races concurrent upserts and un-covers files.
        let (entries_removed, retired, kept_len, changed) = super::mutate(self.object_store.as_ref(), table, project_id, |m| {
            let now = Utc::now();
            let (stale, mut kept): (BTreeMap<_, _>, BTreeMap<_, _>) =
                std::mem::take(&mut m.entries).into_iter().partition(|(_, e)| !e.covered_files.iter().any(|u| live.contains(u.as_str())));
            let pruned = kept
                .values_mut()
                .filter(|e| e.covered_files.iter().any(|u| !live.contains(u.as_str())))
                .map(|e| {
                    e.covered_files.retain(|u| live.contains(u.as_str()));
                    e.key_ordinals |= e.physical_ordinals();
                    e.ordinals_valid = false;
                    e.remapped = false;
                })
                .count();
            m.entries = kept;
            // Blobs retire rather than delete: readers may still hold them, and the merge that
            // builds a rewrite's index reads its inputs' for minutes after they leave the table.
            let redundant = m.redundant_keys();
            let dropped = redundant.iter().filter_map(|key| m.entries.remove(key)).collect::<Vec<_>>();
            let (kept_len, stale_len) = (m.entries.len(), stale.len());
            let dirty = stale_len > 0 || pruned > 0 || !redundant.is_empty();
            for blob in stale.into_values().chain(dropped).filter_map(|e| e.index) {
                m.retired_blobs.entry(blob).or_insert(now);
            }
            // Exceeds the manifest TTL, statement lifetime and any merge. Cold reads racing
            // later collection fail back to the canonical scan; warm readers retain their own
            // mappings to the immutable generation.
            let cutoff = now - chrono::Duration::hours(6);
            let active: HashSet<&str> = m.entries.values().filter_map(|entry| entry.index.as_deref()).collect();
            let retired: Vec<String> =
                m.retired_blobs.iter().filter(|(blob, at)| **at < cutoff && !active.contains(String::as_str(blob))).map(|(blob, _)| blob.clone()).collect();
            ((stale_len, retired, kept_len, dirty), dirty)
        })
        .await?;
        // A blob already gone counts as deleted, so re-runs after an interrupted
        // GC don't report errors.
        let results: Vec<(String, bool)> = futures::stream::iter(retired)
            .map(|blob| async move {
                let deleted = match super::delete(self.object_store.as_ref(), &object_store::path::Path::from(blob.as_str())).await {
                    Ok(()) => true,
                    Err(e) if matches!(e.downcast_ref::<object_store::Error>(), Some(object_store::Error::NotFound { .. })) => true,
                    Err(e) => {
                        warn!("gc: failed to delete {blob}: {e}");
                        false
                    }
                };
                (blob, deleted)
            })
            .buffer_unordered(16)
            .collect()
            .await;
        let blobs_deleted = results.iter().filter(|(_, ok)| *ok).count();
        if blobs_deleted > 0 {
            super::mutate(self.object_store.as_ref(), table, project_id, |m| {
                let removed = results.iter().filter(|(_, ok)| *ok).filter(|(blob, _)| m.retired_blobs.remove(blob).is_some()).count();
                ((), removed > 0)
            })
            .await?;
        }
        // A pruned entry changes what the plan path may consult, so the cached
        // manifest must go whenever the stored one did.
        if changed {
            self.invalidate_reader(table, project_id);
        }
        Ok(GcReport { kept: kept_len, entries_removed, blobs_deleted, blob_delete_errors: results.len() - blobs_deleted })
    }
}

/// Table-relative parquet path from an absolute add-file URI, anchored at the
/// `project_id=` partition segment (all indexed tables partition by
/// [project_id, date]). `None` for URIs that don't follow the layout —
/// callers fall back to the legacy flat blob path.
pub fn parquet_rel_of_uri(uri: &str) -> Option<&str> {
    let rel = &uri[uri.find("project_id=")?..];
    rel.ends_with(".parquet").then_some(rel)
}

/// project_id encoded in an add-file URI's partition segment.
pub fn project_id_of_uri(uri: &str) -> Option<&str> {
    uri.split_once("project_id=")?.1.split('/').next().filter(|s| !s.is_empty())
}

#[derive(Debug, Default, Clone)]
pub struct GcReport {
    pub kept: usize,
    pub entries_removed: usize,
    pub blobs_deleted: usize,
    pub blob_delete_errors: usize,
}

#[cfg(test)]
mod remap_merge_tests {
    use super::*;

    const TABLE: &str = "otel_logs_and_spans";
    const PROJECT: &str = "p-remap";

    fn row(id: &str, ts: i64, updated: i64, hash: &str) -> serde_json::Value {
        serde_json::json!({
            "timestamp": ts, "id": id, "name": hash, "project_id": PROJECT, "date": "2026-11-01",
            "hashes": [hash], "summary": ["s"], "resource___service___name": "svc", "updated_at": updated,
        })
    }

    async fn put(store: &Arc<dyn ObjectStore>, rel: &str, rows: Vec<serde_json::Value>) -> String {
        let batch = crate::support::test_helpers::json_to_batch(rows).unwrap();
        let mut bytes = vec![];
        let mut writer = deltalake::datafusion::parquet::arrow::ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        store.put(&ObjPath::from(rel), bytes.into()).await.unwrap();
        rel.to_owned()
    }

    /// A merge of a rewrite's inputs keeps each surviving row's PHYSICAL position in the
    /// output, and drops the superseded merge-on-read version. `x` was updated: its two
    /// versions share `(timestamp, service, id)` and differ only in the tiebreak, so a key
    /// without it would hand the dropped version the winner's row.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_remap_merge_points_every_doc_at_its_output_row_and_drops_the_loser() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cache = tempfile::tempdir().unwrap();
        let cfg: Arc<TantivyConfig> = Arc::new(serde_json::from_str("{}").unwrap());
        let svc = Arc::new(TantivyIndexService::new(store.clone(), cfg.clone(), cache.path().join("scratch")));
        let search = Arc::new(TantivySearchService::new(store.clone(), cache.path().to_path_buf(), cfg));
        svc.with_reader(&search);
        let dir = format!("project_id={PROJECT}/date=2026-11-01");
        let a = put(&store, &format!("{dir}/a.parquet"), vec![row("a1", 10, 1, "h-a1"), row("x", 20, 1, "h-old")]).await;
        let b = put(&store, &format!("{dir}/b.parquet"), vec![row("x", 20, 2, "h-new"), row("b1", 30, 1, "h-b1")]).await;
        // The rewrite: deduplicated, re-sorted by timestamp descending.
        let out = put(&store, &format!("{dir}/out.parquet"), vec![row("b1", 30, 1, "h-b1"), row("x", 20, 2, "h-new"), row("a1", 10, 1, "h-a1")]).await;
        for input in [&a, &b] {
            svc.build_index_for_file(TABLE, PROJECT, input, input, store.clone()).await.unwrap();
        }
        assert_eq!(svc.remap_merge(TABLE, PROJECT, &[a.clone(), b.clone()], std::slice::from_ref(&out), store.clone(), false).await.unwrap().len(), 1);
        svc.gc_after_compaction(TABLE, PROJECT, std::slice::from_ref(&out)).await.unwrap();
        let manifest = super::super::load_manifest(store.as_ref(), TABLE, PROJECT).await.unwrap();
        let entry = manifest.entries.values().find(|e| e.covered_files == [out.clone()]).expect("the output has one entry");
        // `remapped`, never `ordinals_valid`: a binary predating the remap would read the
        // inputs' positions out of `_row_ordinal` and serve them as physical.
        assert!(entry.remapped && !entry.ordinals_valid && entry.rows == 3, "one doc per output row, physical through the remap: {entry:?}");
        let ordinal = async |hash: &str| search.search(TABLE, PROJECT, "name", hash).await.unwrap().unwrap().iter().map(|h| h.row_ordinal).collect::<Vec<_>>();
        assert_eq!(ordinal("h-b1").await, [Some(0)]);
        assert_eq!(ordinal("h-new").await, [Some(1)], "the winning version owns x's row");
        assert_eq!(ordinal("h-a1").await, [Some(2)]);
        assert!(ordinal("h-old").await.is_empty(), "the superseded version is not in the merged index");

        // The exact-count path: the histogram's visibility filter must see OUTPUT rows. `x`'s
        // input position (0 in `b`) would pass a filter excluding output row 1.
        let key = manifest.entries.iter().find(|(_, e)| e.covered_files == [out.clone()]).map(|(k, _)| k.clone()).unwrap();
        let (index, searcher) = search.histogram_reader(TABLE, PROJECT, &key, entry).await.unwrap();
        let window = super::super::histogram::HistogramWindow::new(0, 40, 10, 0, 8).unwrap();
        let counts = |name: &str, visible: fn(u64) -> bool| {
            let PredsQuery::Query(query) = build_node_query(&index, &PredNode::Leaf(TextMatchPred { column: "name".into(), query: name.into() })).unwrap()
            else {
                panic!("name is indexed")
            };
            window.search(&searcher, query, visible).unwrap()
        };
        assert_eq!(counts("h-new", |row| row == 1), std::collections::BTreeMap::from([(20, 1)]));
        assert!(counts("h-new", |row| row != 1).is_empty(), "x's doc is output row 1, nothing else");
        assert_eq!(counts("h-b1", |row| row == 0), std::collections::BTreeMap::from([(30, 1)]));
    }

    /// An output row no input doc can claim means the inputs' indexes did not see it: the
    /// merge declines rather than publish ordinals that skip a row.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_remap_merge_declines_when_an_output_row_has_no_doc() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cache = tempfile::tempdir().unwrap();
        let cfg: Arc<TantivyConfig> = Arc::new(serde_json::from_str("{}").unwrap());
        let svc = Arc::new(TantivyIndexService::new(store.clone(), cfg.clone(), cache.path().join("scratch")));
        let search = Arc::new(TantivySearchService::new(store.clone(), cache.path().to_path_buf(), cfg));
        svc.with_reader(&search);
        let dir = format!("project_id={PROJECT}/date=2026-11-01");
        let a = put(&store, &format!("{dir}/a.parquet"), vec![row("a1", 10, 1, "h-a1")]).await;
        let out = put(&store, &format!("{dir}/out.parquet"), vec![row("a1", 10, 1, "h-a1"), row("stray", 11, 1, "h-s")]).await;
        svc.build_index_for_file(TABLE, PROJECT, &a, &a, store.clone()).await.unwrap();
        assert!(svc.remap_merge(TABLE, PROJECT, std::slice::from_ref(&a), std::slice::from_ref(&out), store, false).await.unwrap().is_empty());
    }

    /// Indexes carried onto an earlier rewrite's output, then pruned off their own files, still
    /// seed a remap through the files their keys name: they consolidate that output in place
    /// (backfill's path), and a later rewrite splitting it takes one index per output, each
    /// holding exactly its rows although two entries now index every row.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_remap_merge_finds_carried_sources_through_their_key_and_splits_across_outputs() {
        let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
        let cache = tempfile::tempdir().unwrap();
        let cfg: Arc<TantivyConfig> = Arc::new(serde_json::from_str("{}").unwrap());
        let svc = Arc::new(TantivyIndexService::new(store.clone(), cfg.clone(), cache.path().join("scratch")));
        let search = Arc::new(TantivySearchService::new(store.clone(), cache.path().to_path_buf(), cfg));
        svc.with_reader(&search);
        let dir = format!("project_id={PROJECT}/date=2026-11-01");
        let a = put(&store, &format!("{dir}/a.parquet"), vec![row("a1", 10, 1, "h-a1"), row("x", 20, 1, "h-old")]).await;
        let b = put(&store, &format!("{dir}/b.parquet"), vec![row("x", 20, 2, "h-new"), row("b1", 30, 1, "h-b1")]).await;
        let mid = put(&store, &format!("{dir}/mid.parquet"), vec![row("b1", 30, 1, "h-b1"), row("x", 20, 2, "h-new"), row("a1", 10, 1, "h-a1")]).await;
        for input in [&a, &b] {
            svc.build_index_for_file(TABLE, PROJECT, input, input, store.clone()).await.unwrap();
        }
        // As published before `key_ordinals` existed: the carry must derive it.
        super::super::mutate(store.as_ref(), TABLE, PROJECT, |m| (m.entries.values_mut().for_each(|e| e.key_ordinals = false), true)).await.unwrap();
        let mid_only = std::slice::from_ref(&mid);
        assert!(svc.carry_forward_after_compaction(TABLE, PROJECT, &[a.clone(), b.clone()], mid_only).await.unwrap());
        svc.gc_after_compaction(TABLE, PROJECT, mid_only).await.unwrap();
        let consolidated = svc.remap_merge(TABLE, PROJECT, mid_only, mid_only, store.clone(), false).await.unwrap();
        assert!(matches!(&consolidated[..], [(key, e)] if *key == mid && e.remapped && e.rows == 3), "{consolidated:?}");

        let out1 = put(&store, &format!("{dir}/out1.parquet"), vec![row("b1", 30, 1, "h-b1")]).await;
        let out2 = put(&store, &format!("{dir}/out2.parquet"), vec![row("x", 20, 2, "h-new"), row("a1", 10, 1, "h-a1")]).await;
        let outs = [out1.clone(), out2.clone()];
        let split = svc.remap_merge(TABLE, PROJECT, mid_only, &outs, store.clone(), false).await.unwrap();
        let rows: Vec<_> = split.iter().map(|(key, e)| (key.clone(), e.rows, e.key_ordinals)).collect();
        assert_eq!(rows, [(out1, 1, true), (out2, 2, true)], "one doc per output row");
        svc.gc_after_compaction(TABLE, PROJECT, &outs).await.unwrap();
        let ordinal = async |hash: &str| search.search(TABLE, PROJECT, "name", hash).await.unwrap().unwrap().iter().map(|h| h.row_ordinal).collect::<Vec<_>>();
        assert_eq!(ordinal("h-b1").await, [Some(0)]);
        assert_eq!(ordinal("h-new").await, [Some(0)]);
        assert_eq!(ordinal("h-a1").await, [Some(1)]);
        assert!(ordinal("h-old").await.is_empty());
    }
}
