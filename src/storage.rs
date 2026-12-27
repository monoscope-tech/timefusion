use std::{
    ops::Range,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use dashmap::{DashMap, DashSet};
use foyer::{
    BlockEngineConfig, DeviceBuilder, FsDeviceBuilder, HybridCache, HybridCacheBuilder, HybridCachePolicy, HybridCacheProperties, Location, PsyncIoEngineConfig,
};
use futures::stream::BoxStream;
use itertools::Itertools;
use object_store::{
    Attributes, CopyOptions, GetOptions, GetRange, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore, ObjectStoreExt,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result as ObjectStoreResult, path::Path,
};
use serde::{Deserialize, Serialize};
use tokio::{sync::Mutex, task::JoinSet};
use tracing::{Instrument, debug, field::Empty, info, instrument, warn};

/// Align large Parquet data reads so sliding time predicates reuse the same cache entry.
pub(crate) const PARQUET_RANGE_ALIGNMENT_BYTES: u64 = 1024 * 1024;

/// Clip an aligned read's response offsets to the bytes actually returned.
///
/// `get_range_cached` widens a large read to `PARQUET_RANGE_ALIGNMENT_BYTES`
/// and clamps the FETCH to `file_size`, but the offsets it slices back out with
/// come from the caller's UNCLAMPED `range.end`. When the two disagree — a stale
/// `ObjectMeta`, a file rewritten smaller between plan and scan, a short read —
/// the slice runs past the response and `Bytes` panics:
///
/// ```text
/// panicked at bytes-1.11.1/src/bytes.rs:392:
///   range end out of bounds: 1957431 <= 1900074
/// ```
///
/// That killed a maintenance worker in prod on 2026-09-21. The aligned fetch is
/// an optimisation and must never be able to do that, so the answer is the
/// intersection of what was asked for with what exists — exactly what the
/// unaligned path returns via its own `range.end <= full.len()` guard. Warned,
/// not silent: a short read means someone's view of the file is wrong.
fn clamp_to_available(start: usize, end: usize, available: usize, location: &Path) -> Range<usize> {
    if end > available {
        warn!(location = %location, requested_end = end, available, "range read ran past the end of the object; returning the bytes that exist");
    }
    start.min(available)..end.min(available)
}

/// Cache entry with metadata and TTL
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CacheValue {
    /// `Bytes`, not `Vec<u8>`: served slices must refcount the buffer, never the
    /// `HybridCacheEntry` — pinning entries stalls foyer admission.
    data: Bytes,
    #[serde(with = "object_meta_serde")]
    meta: ObjectMeta,
    timestamp_millis: u64,
}

impl CacheValue {
    fn new(data: impl Into<Bytes>, meta: ObjectMeta) -> Self {
        Self { data: data.into(), meta, timestamp_millis: now_unix_ms() }
    }

    fn age_millis(&self) -> u64 {
        now_unix_ms().saturating_sub(self.timestamp_millis)
    }

    fn is_expired(&self, ttl: Duration) -> bool {
        self.age_millis() > ttl.as_millis() as u64
    }
}

fn allocated_bytes(path: &std::path::Path) -> u64 {
    std::fs::read_dir(path)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| !entry.path().file_name().is_some_and(|name| name == "metadata"))
        .map(|entry| match entry.metadata() {
            Ok(meta) if meta.is_dir() => allocated_bytes(&entry.path()),
            #[cfg(unix)]
            Ok(meta) => {
                use std::os::unix::fs::MetadataExt;
                meta.blocks().saturating_mul(512)
            }
            #[cfg(not(unix))]
            Ok(meta) => meta.len(),
            Err(_) => 0,
        })
        .sum()
}

mod object_meta_serde {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    use super::*;

    #[derive(Serialize, Deserialize)]
    struct SerializedMeta {
        location: String,
        last_modified: i64,
        size: u64,
        e_tag: Option<String>,
        version: Option<String>,
    }

    pub fn serialize<S>(meta: &ObjectMeta, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        SerializedMeta {
            location: meta.location.to_string(),
            last_modified: meta.last_modified.timestamp_millis(),
            size: meta.size,
            e_tag: meta.e_tag.clone(),
            version: meta.version.clone(),
        }
        .serialize(serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<ObjectMeta, D::Error>
    where
        D: Deserializer<'de>,
    {
        let s = SerializedMeta::deserialize(deserializer)?;
        Ok(ObjectMeta {
            location: Path::from(s.location),
            last_modified: DateTime::<Utc>::from_timestamp_millis(s.last_modified).unwrap_or_else(Utc::now),
            size: s.size,
            e_tag: s.e_tag,
            version: s.version,
        })
    }
}

/// Configuration for the foyer-based object store cache
#[derive(Debug, Clone, educe::Educe)]
#[educe(Default)]
pub struct FoyerCacheConfig {
    #[educe(Default = 134_217_728)] // 128MB
    pub memory_size_bytes: usize,
    #[educe(Default = 107_374_182_400)] // 100GB
    pub disk_size_bytes: usize,
    #[educe(Default(expression = Duration::from_secs(86_400)))] // 24h
    pub ttl: Duration,
    #[educe(Default(expression = PathBuf::from("/tmp/timefusion_cache")))]
    pub cache_dir: PathBuf,
    #[educe(Default = 8)]
    pub shards: usize,
    #[educe(Default = 16_777_216)] // 16MB - good for Parquet files
    pub file_size_bytes: usize,
    #[educe(Default = true)]
    pub enable_stats: bool,
    /// Size hint for reading parquet metadata from the end of files
    #[educe(Default = 1_048_576)] // 1MB - typical size for parquet metadata
    pub parquet_metadata_size_hint: usize,
    /// Memory size for metadata cache in bytes
    #[educe(Default = 67_108_864)] // 64MB
    pub metadata_memory_size_bytes: usize,
    /// Disk size for metadata cache in bytes
    #[educe(Default = 536_870_912)] // 512MB
    pub metadata_disk_size_bytes: usize,
    /// Number of shards for metadata cache — fewer than the data cache needs.
    #[educe(Default = 4)]
    pub metadata_shards: usize,
    /// Extra cap on bytes buffered to warm the cache inline from a multipart
    /// write. Always bounded by `block_size_bytes`; 0 = block size only.
    pub warm_inline_max_bytes: usize,
    /// Per-upload cap on bytes teed into heap by `CachingMultipartUpload`. 0 = block size only.
    #[educe(Default = 33_554_432)] // 32MB — flush-sized files only
    pub write_capture_max_bytes: usize,
    /// Process-wide budget for in-flight write-capture buffers. 0 = unbudgeted.
    #[educe(Default = 268_435_456)] // 256MB process-wide (8 x the per-upload cap)
    pub write_capture_budget_bytes: usize,
    /// Foyer's eviction unit and the hard cap on the largest entry that can
    /// persist to disk. Must be >= the compaction target size.
    #[educe(Default = 268_435_456)] // 256MB — fits 128MB compaction outputs
    pub block_size_bytes: usize,
    /// Entries larger than this are inserted disk-only (`Location::OnDisk`) so
    /// they don't evict the hot L1 working set. 0 = always use L1.
    #[educe(Default = 16_777_216)] // 16MB
    pub l1_max_entry_bytes: usize,
    /// Don't admit writes whose `date=` partition is older than this many days.
    /// 0 = no age limit.
    #[educe(Default = 8)]
    pub cache_recent_days: usize,
}

impl FoyerCacheConfig {
    pub fn from_app_config(cfg: &crate::config::AppConfig) -> Self {
        // Foyer's max entry is `block_size - blob_index_size`, so anything larger than the
        // block never persists to disk; floor the block at 2x the optimize target.
        let optimize_target = cfg.parquet.timefusion_optimize_target_size.max(0) as usize;
        let block_size_bytes = cfg.cache.block_size_bytes().max(optimize_target.saturating_mul(2)).max(2 << 30);
        let disk_size_bytes = cfg.cache.disk_size_bytes();
        if block_size_bytes > disk_size_bytes {
            warn!(
                "Foyer disk block size ({}MB) exceeds disk capacity ({}MB) — large files won't persist to disk. Raise timefusion_foyer_disk_gb or lower the optimize target.",
                block_size_bytes / 1024 / 1024,
                disk_size_bytes / 1024 / 1024
            );
        }
        Self {
            memory_size_bytes: cfg.cache.memory_size_bytes(),
            disk_size_bytes,
            ttl: cfg.cache.ttl(),
            cache_dir: cfg.core.cache_dir(),
            shards: cfg.cache.timefusion_foyer_shards,
            file_size_bytes: cfg.cache.file_size_bytes(),
            enable_stats: cfg.cache.stats_enabled(),
            parquet_metadata_size_hint: cfg.cache.timefusion_parquet_metadata_size_hint,
            metadata_memory_size_bytes: cfg.cache.metadata_memory_size_bytes(),
            metadata_disk_size_bytes: cfg.cache.metadata_disk_size_bytes(),
            metadata_shards: cfg.cache.timefusion_foyer_metadata_shards,
            warm_inline_max_bytes: cfg.cache.warm_inline_max_bytes(),
            write_capture_max_bytes: cfg.cache.write_capture_max_bytes(),
            write_capture_budget_bytes: cfg.cache.write_capture_budget_bytes(),
            block_size_bytes,
            l1_max_entry_bytes: cfg.cache.l1_max_entry_bytes(),
            cache_recent_days: cfg.cache.timefusion_cache_recent_days,
        }
    }

    /// Test config; `name` distinguishes the per-test cache directory.
    pub fn test_config(name: &str) -> Self {
        Self {
            memory_size_bytes: 10 * 1024 * 1024, // 10MB
            disk_size_bytes: 50 * 1024 * 1024,   // 50MB
            ttl: Duration::from_secs(300),
            // Per-process dir: foyer's disk tier outlives the run.
            cache_dir: PathBuf::from(format!("/tmp/test_foyer_{}_{}", name, std::process::id())),
            shards: 2,
            file_size_bytes: 1024 * 1024, // 1MB
            enable_stats: true,
            parquet_metadata_size_hint: 1_048_576,        // 1MB
            metadata_memory_size_bytes: 10 * 1024 * 1024, // 10MB for tests
            metadata_disk_size_bytes: 50 * 1024 * 1024,   // 50MB for tests
            metadata_shards: 2,
            warm_inline_max_bytes: 0,          // bound by block size
            write_capture_max_bytes: 0,        // bound by block size in tests
            write_capture_budget_bytes: 0,     // unbudgeted in tests
            block_size_bytes: 4 * 1024 * 1024, // 4MB — must be <= test disk size
            l1_max_entry_bytes: 1024 * 1024,   // 1MB
            cache_recent_days: 0,              // no age limit in tests (avoid date flakiness)
        }
    }

    /// Create a test config with specific overrides
    pub fn test_config_with(name: &str, f: impl FnOnce(&mut Self)) -> Self {
        tap::Tap::tap_mut(Self::test_config(name), f)
    }
}

/// Declares the cache counters ONCE, as both the live atomics the hot path
/// bumps and the plain snapshot value callers read.
macro_rules! cache_stats {
    ($($field:ident),+ $(,)?) => {
        /// Statistics for cache operations. A snapshot: each counter is read
        /// independently, so a snapshot taken under concurrent traffic can mix
        /// adjacent updates. Nothing here is used to make a decision.
        #[derive(Debug, Default, Clone)]
        pub struct CacheStats { $(pub $field: u64,)+ }

        /// The live counters. Relaxed throughout — every field is independently
        /// additive and publishes no dependent state, so no ordering is needed.
        /// Atomics rather than a lock because these are bumped on EVERY cache hit:
        /// a shared `RwLock` made the cheapest cached-IO path take an exclusive
        /// async lock, serializing otherwise-independent hits.
        #[derive(Debug, Default)]
        pub struct AtomicCacheStats { $(pub $field: AtomicU64,)+ }

        impl AtomicCacheStats {
            fn snapshot(&self) -> CacheStats {
                CacheStats { $($field: self.$field.load(Ordering::Relaxed),)+ }
            }
            /// Zero every counter. A concurrent increment may land either side of
            /// the reset; tests reset while quiet.
            fn reset(&self) {
                $(self.$field.store(0, Ordering::Relaxed);)+
            }
        }
    };
}

cache_stats!(hits, misses, range_hits, range_misses, bytes_served, inner_bytes_read, range_bytes_read, ttl_expirations, inner_gets, inner_puts);

/// Combined statistics for both caches
#[derive(Debug, Default, Clone)]
pub struct CombinedCacheStats {
    pub main: CacheStats,
    pub metadata: CacheStats,
}

#[derive(Debug, Default, Clone)]
pub struct FoyerRuntimeStats {
    pub stats: CombinedCacheStats,
    /// Admission accounting: who populated the main cache.
    pub admit_write_capture_bytes: u64,
    pub admit_read_miss_bytes: u64,
    pub admit_refresh_bytes: u64,
    pub write_capture_admitted: u64,
    pub insert_bypassed: u64,
    /// Disk-cache warmer: passes run, bytes fetched into the disk tier, bytes found already cached.
    pub warm_passes: u64,
    pub warm_fetched_bytes: u64,
    pub warm_cached_bytes: u64,
    pub memory_size_bytes: usize,
    pub disk_size_bytes: usize,
    pub ttl_seconds: u64,
    pub l1_max_entry_bytes: usize,
    pub block_size_bytes: usize,
    pub cache_recent_days: usize,
    pub cache_dir: PathBuf,
    pub metadata_memory_size_bytes: usize,
    pub metadata_disk_size_bytes: usize,
    /// Main-cache L1 payload bytes currently resident in memory.
    pub l1_used_bytes: usize,
    /// Physical bytes allocated by the main cache device, excluding metadata.
    pub l2_used_bytes: u64,
    /// Entries currently tracked by the main cache's L1 index.
    pub entry_count: usize,
    /// Main-cache L1 capacity evictions since process start.
    pub evictions: u64,
    /// Main-cache disk-tier device I/O since process start (foyer's own counters).
    pub l2_write_bytes: usize,
    pub l2_read_bytes: usize,
    pub l2_write_ios: usize,
    pub l2_read_ios: usize,
}

impl CacheStats {
    fn log(&self) {
        let lookups = self.hits + self.misses;
        let hit_rate = if lookups > 0 { (self.hits as f64 / lookups as f64) * 100.0 } else { 0.0 };
        info!(hit_rate, stats = ?self, "Foyer cache stats");
    }
}

type FoyerCache = Arc<HybridCache<String, CacheValue>>;
type CacheEntry = foyer::HybridCacheEntry<String, CacheValue>;
type StatsRef = Arc<AtomicCacheStats>;

/// Bump a counter. Every recorder below goes through this so the ordering is
/// stated once.
fn add(counter: &AtomicU64, n: u64) {
    counter.fetch_add(n, Ordering::Relaxed);
}

fn load(counter: &AtomicU64) -> u64 {
    counter.load(Ordering::Relaxed)
}

fn record_hit(stats: &StatsRef, bytes_served: u64) {
    add(&stats.hits, 1);
    add(&stats.bytes_served, bytes_served);
}

fn record_miss_with_fetch(stats: &StatsRef) {
    add(&stats.misses, 1);
    add(&stats.inner_gets, 1);
}

fn record_range_hit(stats: &StatsRef, bytes_served: u64) {
    record_hit(stats, bytes_served);
    add(&stats.range_hits, 1);
}

fn record_range_miss(stats: &StatsRef, bytes_read: u64) {
    add(&stats.range_misses, 1);
    add(&stats.range_bytes_read, bytes_read);
}

fn combined_stats(main: &StatsRef, metadata: &StatsRef) -> CombinedCacheStats {
    CombinedCacheStats { main: main.snapshot(), metadata: metadata.snapshot() }
}

const MIN_DISK_BLOCK_BYTES: usize = 4 * 1024 * 1024;

/// Foyer carves the device into block-sized regions, so a block >= the device
/// leaves zero usable regions and every disk insert stalls; cap at a quarter.
fn capped_block_size(desired: usize, disk_size: usize) -> usize {
    desired.min(disk_size / 4).max(MIN_DISK_BLOCK_BYTES).min(disk_size)
}

/// Process-wide runtime for foyer's internal fetch/IO tasks.
///
/// Must NOT be the caller's runtime: foyer holds its inflight-manager mutex
/// across `Spawner::spawn`, and a runtime shutting down cancels the spawned task
/// inline, re-locking that non-reentrant mutex on the same thread — deadlock.
fn foyer_spawner() -> foyer::Spawner {
    static SPAWNER: std::sync::OnceLock<foyer::Spawner> = std::sync::OnceLock::new();
    SPAWNER
        .get_or_init(|| {
            let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_name("foyer").enable_all().build().expect("build foyer runtime");
            foyer::Spawner::from(rt)
        })
        .clone()
}

/// foyer disk-tier write sizing for a `disk`-byte device of `block`-byte blocks: (flushers,
/// per-flusher buffer, submit queue). A flusher DROPS, without error, any entry that does not
/// fit its buffer, so the buffer is also the largest value the disk tier holds. Up to 4 x 64 MiB
/// and a 1 GiB queue (a cold scan admits ~150 MB/s), scaled down so a small device keeps a
/// spare clean block per flusher and is not outsized by its own buffers.
fn flush_sizing(disk: usize, block: usize) -> (usize, usize, usize) {
    let flushers = (disk / block.max(1)).saturating_sub(1).clamp(1, 4);
    (flushers, (64usize << 20).min(block).min(disk / 4).max(1 << 20), (1usize << 30).min(disk))
}

/// Build one hybrid (memory + disk) cache tier.
async fn build_hybrid_cache(
    dir: &std::path::Path, memory_bytes: usize, shards: usize, disk_bytes: usize, block_size: usize,
    listener: Option<Arc<dyn foyer::EventListener<Key = String, Value = CacheValue>>>,
) -> anyhow::Result<FoyerCache> {
    let (flushers, buffer, queue) = flush_sizing(disk_bytes, block_size);
    let builder = HybridCacheBuilder::new().with_policy(HybridCachePolicy::WriteOnInsertion);
    let builder = listener.into_iter().fold(builder, |b, l| b.with_event_listener(l));
    Ok(Arc::new(
        builder
            .memory(memory_bytes)
            .with_shards(shards)
            .with_weighter(|_key: &String, value: &CacheValue| value.data.len())
            .storage()
            .with_spawner(foyer_spawner())
            .with_io_engine_config(PsyncIoEngineConfig::new())
            .with_engine_config(
                BlockEngineConfig::new(FsDeviceBuilder::new(dir).with_capacity(disk_bytes).build()?)
                    .with_block_size(block_size)
                    .with_flushers(flushers)
                    .with_buffer_pool_size(flushers * buffer)
                    .with_submit_queue_size_threshold(queue),
            )
            .build()
            .await?,
    ))
}

/// Shared Foyer cache that can be used across multiple object stores
#[derive(Debug)]
pub struct SharedFoyerCache {
    cache: FoyerCache,
    metadata_cache: FoyerCache,
    stats: StatsRef,
    metadata_stats: StatsRef,
    config: FoyerCacheConfig,
    evictions: Arc<AtomicU64>,
    admission: Arc<AdmissionStats>,
}

/// Which path put an entry in the main cache.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitSource {
    /// Teed from a completed multipart upload (`CachingMultipartUpload`).
    WriteCapture,
    /// Populated because a read missed and had to fetch from the inner store.
    ReadMiss,
    /// Sliding-TTL re-insert of an entry that was already resident.
    Refresh,
}

/// Admission accounting for the main cache, process-wide.
#[derive(Debug, Default)]
pub struct AdmissionStats {
    pub write_capture_bytes: AtomicU64,
    pub read_miss_bytes: AtomicU64,
    pub refresh_bytes: AtomicU64,
    pub write_capture_admitted: AtomicU64,
    /// Populations a scan-bypass scope declined (see [`FoyerObjectStoreCache::admit`]).
    pub insert_bypassed: AtomicU64,
    pub warm_passes: AtomicU64,
    pub warm_fetched_bytes: AtomicU64,
    pub warm_cached_bytes: AtomicU64,
}

impl AdmissionStats {
    fn record(&self, source: AdmitSource, bytes: u64) {
        match source {
            AdmitSource::WriteCapture => {
                add(&self.write_capture_bytes, bytes);
                add(&self.write_capture_admitted, 1);
            }
            AdmitSource::ReadMiss => add(&self.read_miss_bytes, bytes),
            AdmitSource::Refresh => add(&self.refresh_bytes, bytes),
        }
    }
}

struct EvictionCounter(Arc<AtomicU64>);

impl foyer::EventListener for EvictionCounter {
    type Key = String;
    type Value = CacheValue;

    fn on_leave(&self, event: foyer::Event, _: &Self::Key, _: &Self::Value) {
        if event == foyer::Event::Evict {
            add(&self.0, 1);
        }
    }
}

impl SharedFoyerCache {
    /// A range of an immutable object (e.g. a tantivy bundle) from the cache; `None` on a miss.
    pub async fn get_immutable(&self, key: &str) -> Option<Bytes> {
        let entry = self.cache.get(&key.to_owned()).await.ok()??;
        let value = entry.value();
        (!value.is_expired(self.config.ttl)).then(|| value.data.clone())
    }

    /// Cache an immutable object's range disk-only: it survives restarts without displacing
    /// the in-memory working set.
    pub fn put_immutable(&self, key: String, data: Bytes) {
        let meta = ObjectMeta { location: Path::from(key.as_str()), last_modified: Utc::now(), size: data.len() as u64, e_tag: None, version: None };
        insert_on_disk(&self.cache, key, CacheValue::new(data, meta));
    }

    /// Create the process-wide data + metadata caches.
    pub async fn new(config: FoyerCacheConfig) -> anyhow::Result<Self> {
        info!(
            "Initializing shared Foyer hybrid cache (memory: {}MB, disk: {}GB, block: {}MB, ttl: {}s, parquet_metadata_hint: {}KB)",
            config.memory_size_bytes / 1024 / 1024,
            config.disk_size_bytes / 1024 / 1024 / 1024,
            config.block_size_bytes / 1024 / 1024,
            config.ttl.as_secs(),
            config.parquet_metadata_size_hint / 1024
        );

        info!(
            "Initializing metadata cache (memory: {}MB, disk: {}GB, ttl: {}s)",
            config.metadata_memory_size_bytes / 1024 / 1024,
            config.metadata_disk_size_bytes / 1024 / 1024 / 1024,
            config.ttl.as_secs()
        );
        if config.ttl < Duration::from_secs(300) {
            warn!(
                "Foyer TTL is only {}s — cached footers expire between queries; set TIMEFUSION_FOYER_TTL_SECONDS higher unless debugging",
                config.ttl.as_secs()
            );
        }

        std::fs::create_dir_all(&config.cache_dir)?;
        let metadata_cache_dir = config.cache_dir.join("metadata");
        std::fs::create_dir_all(&metadata_cache_dir)?;

        let data_block_size = capped_block_size(config.block_size_bytes, config.disk_size_bytes);
        let evictions = Arc::new(AtomicU64::new(0));
        let admission = Arc::new(AdmissionStats::default());

        let cache = build_hybrid_cache(
            &config.cache_dir,
            config.memory_size_bytes,
            config.shards,
            config.disk_size_bytes,
            data_block_size,
            Some(Arc::new(EvictionCounter(evictions.clone()))),
        )
        .await?;
        let metadata_cache = build_hybrid_cache(
            &metadata_cache_dir,
            config.metadata_memory_size_bytes,
            config.metadata_shards,
            config.metadata_disk_size_bytes,
            capped_block_size(config.file_size_bytes, config.metadata_disk_size_bytes),
            None,
        )
        .await?;

        Ok(Self {
            cache,
            metadata_cache,
            stats: Arc::new(AtomicCacheStats::default()),
            metadata_stats: Arc::new(AtomicCacheStats::default()),
            config,
            evictions,
            admission,
        })
    }

    pub fn get_stats(&self) -> CombinedCacheStats {
        combined_stats(&self.stats, &self.metadata_stats)
    }

    pub fn runtime_stats(&self) -> FoyerRuntimeStats {
        let disk = self.cache.statistics();
        FoyerRuntimeStats {
            stats: self.get_stats(),
            memory_size_bytes: self.config.memory_size_bytes,
            disk_size_bytes: self.config.disk_size_bytes,
            ttl_seconds: self.config.ttl.as_secs(),
            l1_max_entry_bytes: self.config.l1_max_entry_bytes,
            block_size_bytes: self.config.block_size_bytes,
            cache_recent_days: self.config.cache_recent_days,
            cache_dir: self.config.cache_dir.clone(),
            metadata_memory_size_bytes: self.config.metadata_memory_size_bytes,
            metadata_disk_size_bytes: self.config.metadata_disk_size_bytes,
            l1_used_bytes: self.cache.memory().usage(),
            // Recursive `read_dir` over the whole L2 directory: must not run on a runtime worker.
            l2_used_bytes: crate::support::without_blocking_the_worker(|| allocated_bytes(&self.config.cache_dir)),
            entry_count: self.cache.memory().entries(),
            evictions: load(&self.evictions),
            l2_write_bytes: disk.disk_write_bytes(),
            l2_read_bytes: disk.disk_read_bytes(),
            l2_write_ios: disk.disk_write_ios(),
            l2_read_ios: disk.disk_read_ios(),
            admit_write_capture_bytes: load(&self.admission.write_capture_bytes),
            admit_read_miss_bytes: load(&self.admission.read_miss_bytes),
            admit_refresh_bytes: load(&self.admission.refresh_bytes),
            write_capture_admitted: load(&self.admission.write_capture_admitted),
            insert_bypassed: load(&self.admission.insert_bypassed),
            warm_passes: load(&self.admission.warm_passes),
            warm_fetched_bytes: load(&self.admission.warm_fetched_bytes),
            warm_cached_bytes: load(&self.admission.warm_cached_bytes),
        }
    }

    pub fn log_stats(&self) {
        info!("Main cache stats:");
        self.stats.snapshot().log();
        info!("Metadata cache stats:");
        self.metadata_stats.snapshot().log();
    }

    /// How long Foyer's close may take before it is abandoned.
    const CLOSE_BUDGET: Duration = Duration::from_secs(5);

    /// Close the caches, bounded by `deadline`. Foyer's `close()` can run for
    /// minutes and block process exit (and therefore `wal.lock` release);
    /// abandoning it loses only cache warmth, never durable data.
    pub async fn shutdown_by(&self, deadline: tokio::time::Instant) -> anyhow::Result<()> {
        info!("Shutting down Foyer cache...");
        self.log_stats();

        // Only a small slice of the stop grace: consuming all of it would starve the
        // WAL cursor snapshot and make every later restart dirty.
        let close_deadline = deadline.min(tokio::time::Instant::now() + Self::CLOSE_BUDGET);
        info!("Closing Foyer caches...");
        match tokio::time::timeout_at(close_deadline, async {
            self.cache.close().await?;
            self.metadata_cache.close().await
        })
        .await
        {
            Ok(res) => res?,
            Err(_) => warn!(
                "Foyer close exceeded its {:?} budget — abandoning disk-cache flush so the rest of shutdown keeps its share of the grace (cache warmth lost, no data loss)",
                Self::CLOSE_BUDGET
            ),
        }
        Ok(())
    }

    /// Invalidate checkpoint cache for a given table URI
    pub fn invalidate_checkpoint_cache(&self, table_uri: &str) {
        let key = last_checkpoint_key(table_uri);
        info!("Invalidating _last_checkpoint cache for table: {}", key);
        self.cache.remove(&key);
    }

    /// Best-effort eviction of a main (full-file) entry; `key` is the
    /// object-store-relative path, as built by `make_cache_key`.
    pub fn evict_data_entry(&self, key: &str) {
        self.cache.remove(key);
    }

    /// Non-populating existence probe, keyed like `evict_data_entry`. No IO, no
    /// promotion. May false-positive on a hash collision (foyer's contract).
    pub fn contains_data(&self, key: &str) -> bool {
        self.cache.contains(key)
    }

    /// The runs of `range` (clamped to `size`) whose data blocks are not cached under `key`, the
    /// object's bucket-relative path. Index probes only: no IO, no promotion.
    pub fn uncached_block_runs(&self, key: &str, range: Range<u64>, size: u64) -> Vec<Range<u64>> {
        let location = Path::from(key);
        coalesce_runs(aligned_blocks(&range, size).filter(|blk| !self.cache.contains(&FoyerObjectStoreCache::make_range_cache_key(&location, blk))))
    }

    /// Wait until queued disk-tier writes are flushed; until then `contains` cannot see them.
    pub async fn flush_disk(&self) {
        self.cache.storage().wait().await;
    }

    /// Account one disk-cache warmer pass.
    pub fn record_warm_pass(&self, fetched: u64, cached: u64) {
        add(&self.admission.warm_passes, 1);
        add(&self.admission.warm_fetched_bytes, fetched);
        add(&self.admission.warm_cached_bytes, cached);
    }
}

/// Strip the `scheme://` prefix and trailing slashes from a table URI, yielding
/// the bare table path used to build `_delta_log` cache keys.
fn table_path_from_uri(table_uri: &str) -> &str {
    table_uri.split_once("://").map_or(table_uri, |(_, path)| path).trim_end_matches('/')
}

/// Cache key (and object path) of a table's mutable `_last_checkpoint` file.
fn last_checkpoint_key(table_uri: &str) -> String {
    format!("{}/_delta_log/_last_checkpoint", table_path_from_uri(table_uri))
}

/// Whether a GET carries no precondition — the only shape the cache can serve,
/// since a cached body says nothing about the current etag/mtime.
fn is_unconditional(o: &GetOptions) -> bool {
    o.if_match.is_none() && o.if_none_match.is_none() && o.if_modified_since.is_none() && o.if_unmodified_since.is_none()
}

/// Whether a cached object is a Parquet data file (vs. Delta log / checkpoint
/// metadata), which governs TTL and metadata-cache behavior.
fn is_parquet_file(location: &Path) -> bool {
    location.as_ref().ends_with(".parquet")
}

/// Best-effort: warm the Parquet header and footer of `location` into the cache.
/// The header probe is metadata too: a cold `0..8` magic read must not be
/// classified as data and trigger a full-object fallback.
pub async fn warm_parquet_metadata(store: &dyn ObjectStore, location: &Path, metadata_size_hint: u64) -> bool {
    let header = store.get_opts(location, GetOptions { range: Some(GetRange::Bounded(0..8)), ..Default::default() }).await.is_ok();
    warm_footer(store, location, metadata_size_hint).await && header
}

/// Warm the Parquet footer of `location` by issuing a ranged GET of the last
/// `metadata_size_hint` bytes through `store`. Errors are swallowed; returns
/// `true` if the footer range was fetched.
pub async fn warm_footer(store: &dyn ObjectStore, location: &Path, metadata_size_hint: u64) -> bool {
    // Suffix GET: the response carries the resolved absolute range, so the footer
    // is cached under the same key a later bounded footer read requests.
    let opts = GetOptions { range: Some(GetRange::Suffix(metadata_size_hint.max(1))), ..Default::default() };
    match store.get_opts(location, opts).await {
        Ok(result) => result.bytes().await.is_ok(),
        Err(_) => warm_footer_via_head(store, location, metadata_size_hint).await,
    }
}

/// HEAD + bounded-GET fallback for [`warm_footer`] when the store doesn't support suffix ranges.
async fn warm_footer_via_head(store: &dyn ObjectStore, location: &Path, metadata_size_hint: u64) -> bool {
    let Ok(ObjectMeta { size, .. }) = store.head(location).await else { return false };
    if size == 0 {
        return false;
    }
    let start = size.saturating_sub(metadata_size_hint.max(1));
    store.get_opts(location, GetOptions { range: Some(GetRange::Bounded(start..size)), ..Default::default() }).await.is_ok()
}

/// Best-effort: warm the full contents of `location` into the main (full-file)
/// cache via a plain GET through `store`. Errors are swallowed.
pub async fn warm_full(store: &dyn ObjectStore, location: &Path) -> bool {
    // Must drain the body: a generic store's payload is a lazy stream.
    let Ok(result) = store.get_opts(location, GetOptions::default()).await else { return false };
    result.bytes().await.is_ok()
}

tokio::task_local! {
    /// Set for the duration of a scan that must not pollute the cache.
    static SCAN_BYPASS: bool;
}

/// Run `fut` with cache POPULATION suppressed (lookups still hit normally).
/// Task-local: covers everything awaited inside `fut` but NOT work the inner
/// store hands to a separate task.
pub fn scan_bypass_scope<F: std::future::Future>(bypass: bool, fut: F) -> impl std::future::Future<Output = F::Output> {
    SCAN_BYPASS.scope(bypass, fut)
}

/// Cap on [`FoyerObjectStoreCache::repeat_sighting`]'s key set — sized to hold a
/// whole dashboard's working set without resetting mid-refresh.
const BYPASS_SEEN_MAX: usize = 100_000;

pub fn bypass_active() -> bool {
    SCAN_BYPASS.try_with(|b| *b).unwrap_or(false)
}

/// [`warm_full`] that skips the GET when the cache already holds the object.
/// Returns `true` iff bytes were actually fetched.
///
/// `cache_key` must be the key inserts actually use — bucket-relative, NOT the
/// table-relative `location` the (prefixed) `store` GETs by.
pub async fn warm_full_if_absent(store: &dyn ObjectStore, shared: &SharedFoyerCache, location: &Path, cache_key: &str) -> bool {
    !shared.contains_data(cache_key) && warm_full(store, location).await
}

/// Parse the `date=YYYY-MM-DD` Hive partition segment from `s`. `None` for
/// strings without a parseable segment (Delta log, checkpoints, undated paths).
pub fn date_partition_of(s: &str) -> Option<chrono::NaiveDate> {
    s.find("date=").and_then(|i| s.get(i + 5..i + 15)).and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
}

/// Whether `s`'s `date=YYYY-MM-DD` segment is on or after `cutoff`. Strings with
/// no parseable date segment are always within; `None` cutoff = no age limit.
pub fn date_partition_within(s: &str, cutoff: Option<chrono::NaiveDate>) -> bool {
    let Some(cutoff) = cutoff else { return true };
    date_partition_of(s).is_none_or(|date| date >= cutoff)
}

/// Whether `location` is inside the recent-days admission window; 0 = no limit.
fn is_within_recent_window(location: &Path, recent_days: usize) -> bool {
    let cutoff = (recent_days > 0).then(|| Utc::now().date_naive() - chrono::Duration::days(recent_days as i64));
    date_partition_within(location.as_ref(), cutoff)
}

/// Insert into the main full-file cache, steering entries over
/// `l1_max_entry_bytes` to disk-only so they can't evict the hot L1 working set.
fn insert_main(cache: &FoyerCache, key: String, value: CacheValue, l1_max_entry_bytes: usize) {
    if l1_max_entry_bytes > 0 && value.data.len() > l1_max_entry_bytes {
        insert_on_disk(cache, key, value);
    } else {
        cache.insert(key, value);
    }
}

fn insert_on_disk(cache: &FoyerCache, key: String, value: CacheValue) {
    cache.insert_with_properties(key, value, HybridCacheProperties::default().with_location(Location::OnDisk));
}

/// The `PARQUET_RANGE_ALIGNMENT_BYTES` blocks covering `range`, clamped to `size`.
fn aligned_blocks(range: &Range<u64>, size: u64) -> impl Iterator<Item = Range<u64>> {
    let b = PARQUET_RANGE_ALIGNMENT_BYTES;
    (range.start / b..range.end.min(size).div_ceil(b)).map(move |k| k * b..((k + 1) * b).min(size))
}

/// Merge adjacent ranges into contiguous runs.
fn coalesce_runs(ranges: impl Iterator<Item = Range<u64>>) -> Vec<Range<u64>> {
    ranges.coalesce(|a, b| if a.end == b.start { Ok(a.start..b.end) } else { Err((a, b)) }).collect()
}

/// Synthesize an `ObjectMeta` for a just-written object so the write path can
/// warm the cache without a GET.
fn put_result_meta(location: Path, size: u64, result: &PutResult) -> ObjectMeta {
    ObjectMeta { location, last_modified: Utc::now(), size, e_tag: result.e_tag.clone(), version: result.version.clone() }
}

/// A cached byte range, stamped with the file's identity (etag/version/mtime)
/// but the *range's* length as its size.
fn range_value(location: &Path, data: Bytes, file: &ObjectMeta) -> CacheValue {
    let meta = ObjectMeta { location: location.clone(), size: data.len() as u64, ..file.clone() };
    CacheValue::new(data, meta)
}

/// Foyer-based hybrid (memory + disk) cache in front of an `ObjectStore`.
#[derive(Clone, derive_more::Display, derive_more::Debug)]
#[display("FoyerHybridCachedObjectStore({})", inner)]
#[debug("FoyerHybridCachedObjectStore {{ inner: {} }}", inner)]
pub struct FoyerObjectStoreCache {
    inner: Arc<dyn ObjectStore>,
    cache: FoyerCache,
    metadata_cache: FoyerCache,
    stats: StatsRef,
    metadata_stats: StatsRef,
    config: FoyerCacheConfig,
    refreshing: Arc<DashSet<String>>,
    main_fetch_locks: Arc<DashMap<String, Arc<Mutex<()>>>>,
    background_tasks: Arc<Mutex<JoinSet<()>>>,
    /// Keys a bypassed (wide) scan has asked to admit once already.
    bypass_seen: Arc<DashSet<String>>,
    admission: Arc<AdmissionStats>,
}

impl FoyerObjectStoreCache {
    pub fn new_with_shared_cache(inner: Arc<dyn ObjectStore>, shared_cache: &SharedFoyerCache) -> Self {
        Self {
            inner,
            cache: shared_cache.cache.clone(),
            metadata_cache: shared_cache.metadata_cache.clone(),
            stats: shared_cache.stats.clone(),
            metadata_stats: shared_cache.metadata_stats.clone(),
            config: shared_cache.config.clone(),
            refreshing: Arc::new(DashSet::new()),
            main_fetch_locks: Arc::new(DashMap::new()),
            bypass_seen: Arc::new(DashSet::new()),
            background_tasks: Arc::new(Mutex::new(JoinSet::new())),
            admission: shared_cache.admission.clone(),
        }
    }

    fn is_last_checkpoint(location: &Path) -> bool {
        location.as_ref().contains("_delta_log/_last_checkpoint")
    }

    /// Drop and immediately re-fetch the table's `_last_checkpoint` entry.
    pub async fn invalidate_checkpoint_cache(&self, table_uri: &str) {
        let key = last_checkpoint_key(table_uri);
        info!("Explicitly invalidating and refreshing _last_checkpoint cache for table: {}", key);
        self.cache.remove(&key);

        let location = Path::from(key.as_str());
        if Self::refetch(self.inner.as_ref(), &self.cache, &location, key).await {
            debug!("Proactively refreshed _last_checkpoint cache after invalidation");
        }
    }

    /// Re-fetch `location` into `cache` under `key`. Best-effort: a failed or
    /// empty read caches nothing and returns false.
    async fn refetch(inner: &dyn ObjectStore, cache: &FoyerCache, location: &Path, key: String) -> bool {
        let Ok(GetResult { payload, meta, .. }) = inner.get(location).await else { return false };
        let data = Self::read_payload(payload).await.unwrap_or_default();
        if data.is_empty() {
            return false;
        }
        cache.insert(key, CacheValue::new(data, meta));
        true
    }

    pub async fn new(inner: Arc<dyn ObjectStore>, config: FoyerCacheConfig) -> anyhow::Result<Self> {
        let shared_cache = SharedFoyerCache::new(config).await?;
        Ok(Self::new_with_shared_cache(inner, &shared_cache))
    }

    /// Admission accounting for this store's (shared) main cache.
    pub fn admission(&self) -> &AdmissionStats {
        &self.admission
    }

    fn record_meta_hit(&self, span: &tracing::Span, bytes_served: u64) {
        record_hit(&self.metadata_stats, bytes_served);
        span.record("cache_hit", true);
        span.record("is_metadata", true);
    }

    /// Spawn a best-effort background task. On lock contention the task detaches,
    /// so `background_tasks` is not an exhaustive registry.
    fn spawn_tracked(&self, fut: impl std::future::Future<Output = ()> + Send + 'static) {
        let handle = tokio::spawn(fut);
        if let Ok(mut tasks) = self.background_tasks.try_lock() {
            tasks.spawn(async move {
                let _ = handle.await;
            });
        }
    }

    fn make_cache_key(location: &Path) -> String {
        location.to_string()
    }

    fn make_range_cache_key(location: &Path, range: &Range<u64>) -> String {
        format!("{}#range:{}-{}", location, range.start, range.end)
    }

    /// Key for a path's `ObjectMeta` in the metadata cache, kept distinct from
    /// range keys (`#range:`). Valid because Delta data files are immutable.
    fn make_meta_cache_key(location: &Path) -> String {
        format!("{}#meta", location)
    }

    async fn invalidate_metadata_cache(&self, location: &Path) {
        // Range keys can't be enumerated, so drop the tail ranges a reader is most
        // likely to have cached; the rest ages out with the TTL.
        let Ok(file_meta) = self.inner.head(location).await else { return };
        let file_size = file_meta.size;
        [8, 1024, 4096, 8192, self.config.parquet_metadata_size_hint as u64]
            .into_iter()
            .filter(|&offset| offset < file_size)
            .for_each(|offset| self.metadata_cache.remove(&Self::make_range_cache_key(location, &(file_size - offset..file_size))));

        debug!("Invalidated metadata cache entries for: {}", location);
    }

    /// One-shot `GetResult` over materialized bytes; `start` is their absolute
    /// offset in the object (0 for a full read).
    fn make_get_result_at(data: Bytes, meta: ObjectMeta, attributes: Attributes, start: u64) -> GetResult {
        let data_len = data.len() as u64;
        GetResult {
            payload: GetResultPayload::Stream(Box::pin(futures::stream::once(async move { Ok(data) }))),
            meta,
            attributes,
            range: start..start + data_len,
            extensions: Default::default(),
        }
    }

    fn make_get_result(data: Bytes, meta: ObjectMeta) -> GetResult {
        Self::make_get_result_at(data, meta, Attributes::new(), 0)
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        info!("Shutting down foyer hybrid cache");

        let mut tasks = self.background_tasks.lock().await;
        debug!("Cancelling {} background refresh tasks", tasks.len());
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}
        self.refreshing.clear();
        // The caches themselves are owned by SharedFoyerCache and closed there.
        Ok(())
    }

    pub fn get_stats(&self) -> CombinedCacheStats {
        combined_stats(&self.stats, &self.metadata_stats)
    }

    pub fn reset_stats(&self) {
        self.stats.reset();
        self.metadata_stats.reset();
    }

    async fn read_payload(payload: GetResultPayload) -> ObjectStoreResult<Vec<u8>> {
        use futures::TryStreamExt;
        match payload {
            GetResultPayload::Stream(s) => Ok(s.try_collect::<Vec<Bytes>>().await?.concat()),
            GetResultPayload::File(mut file, _) => {
                use std::io::Read;
                let mut buf = Vec::new();
                file.read_to_end(&mut buf).map_err(|e| object_store::Error::Generic { store: "cache", source: Box::new(e) })?;
                Ok(buf)
            }
        }
    }

    fn serve_hit(&self, span: &tracing::Span, value: &CacheValue) -> GetResult {
        record_hit(&self.stats, value.data.len() as u64);
        span.record("cache_hit", true);
        Self::make_get_result(value.data.clone(), value.meta.clone())
    }

    #[instrument(
        name = "foyer_cache.get",
        skip_all,
        fields(
            location = %location,
            cache_hit = Empty,
            cache_fetch_leader = Empty,
            cache_waited_for_inflight = Empty,
            cache_entry_bytes = Empty,
            cache_admission = Empty,
            is_checkpoint = Self::is_last_checkpoint(location),
        )
    )]
    async fn get_cached(&self, location: &Path) -> ObjectStoreResult<GetResult> {
        let span = tracing::Span::current();
        let cache_key = Self::make_cache_key(location);

        let ttl = self.config.ttl;

        if let Ok(Some(entry)) = self.cache.get(&cache_key).await {
            let value = entry.value();

            // _last_checkpoint is mutable: stale-while-revalidate, one refresh in flight per key.
            if Self::is_last_checkpoint(location) && !value.is_expired(ttl) {
                let result = self.serve_hit(&span, value);
                let age_millis = value.age_millis();
                if age_millis > 5000 && self.refreshing.insert(cache_key.clone()) {
                    let (inner, cache, refreshing, location, key) =
                        (self.inner.clone(), self.cache.clone(), self.refreshing.clone(), location.clone(), cache_key.clone());
                    self.spawn_tracked(async move {
                        debug!("Background refresh for _last_checkpoint: {}", location);
                        Self::refetch(inner.as_ref(), &cache, &location, key.clone()).await;
                        refreshing.remove(&key);
                    });
                }
                debug!("Foyer cache HIT (_last_checkpoint) for: {} (age: {}ms)", location, age_millis);
                return Ok(result);
            }

            if value.is_expired(ttl) {
                add(&self.stats.ttl_expirations, 1);
                self.cache.remove(&cache_key);
                debug!("Foyer cache EXPIRED for: {} (TTL: {}s, age: {}ms)", location, ttl.as_secs(), value.age_millis());
            } else {
                let result = self.serve_hit(&span, value);
                debug!(
                    "Foyer cache HIT for: {} (avoiding S3 access, parquet={}, TTL={}s, age={}ms, size={} bytes)",
                    location,
                    is_parquet_file(location),
                    ttl.as_secs(),
                    value.age_millis(),
                    value.data.len()
                );
                self.maybe_touch(&self.cache, &cache_key, entry.clone(), self.config.l1_max_entry_bytes);
                return Ok(result);
            }
        }

        let fetch_lock = self.main_fetch_locks.entry(cache_key.clone()).or_insert_with(|| Arc::new(Mutex::new(()))).clone();
        let waited_for_inflight = fetch_lock.try_lock().is_err();
        let fetch_guard = fetch_lock.lock().await;
        span.record("cache_waited_for_inflight", waited_for_inflight);

        // A concurrent leader may have populated the object while we waited.
        if waited_for_inflight && let Ok(Some(entry)) = self.cache.get(&cache_key).await {
            let value = entry.value();
            if !value.is_expired(ttl) {
                let result = self.serve_hit(&span, value);
                span.record("cache_entry_bytes", value.data.len() as i64);
                return Ok(result);
            }
        }

        span.record("cache_hit", false);
        span.record("cache_fetch_leader", true);
        record_miss_with_fetch(&self.stats);
        let is_parquet = is_parquet_file(location);
        debug!("Foyer cache MISS for: {} (fetching from S3, parquet={}, TTL={}s)", location, is_parquet, ttl.as_secs());

        let fetch_result = async {
            let start_time = std::time::Instant::now();
            let inner_span = tracing::trace_span!(parent: &span, "s3.get", location = %location);
            let result = self.inner.get(location).instrument(inner_span).await?;
            let duration = start_time.elapsed();

            debug!("S3 GET request: {} (size: {} bytes, duration: {}ms, parquet: {})", location, result.meta.size, duration.as_millis(), is_parquet);

            let data = Self::read_payload(result.payload).await?;

            add(&self.stats.inner_bytes_read, data.len() as u64);
            span.record("cache_entry_bytes", data.len() as i64);
            span.record("cache_admission", if data.len() > self.config.l1_max_entry_bytes { "disk" } else { "memory" });
            let data = Bytes::from(data);
            self.insert_main_value(location, CacheValue::new(data.clone(), result.meta.clone()), AdmitSource::ReadMiss);
            Ok(Self::make_get_result(data, result.meta))
        }
        .await;

        drop(fetch_guard);
        self.main_fetch_locks.remove_if(&cache_key, |_, lock| Arc::ptr_eq(lock, &fetch_lock));
        fetch_result
    }

    /// Slice `range` out of a live entry in `cache` under `key`, whose first byte
    /// sits at absolute offset `base`. Returns the slice and the entry's age;
    /// `None` when the entry is absent, expired, or too short.
    ///
    /// The returned slice must share only the `Bytes` buffer, never the cache
    /// entry — pinning the entry stalls foyer admission under scan load.
    async fn live_slice(&self, cache: &FoyerCache, key: &str, base: u64, range: &Range<u64>, l1_max_entry_bytes: usize) -> Option<(Bytes, u64)> {
        // Bounds first: an out-of-entry range must not cost a cache get, which
        // promotes the entry in L1 and may read the disk tier.
        let (start, end) = (range.start.checked_sub(base)? as usize, range.end.checked_sub(base)? as usize);
        let entry = cache.get(key).await.ok().flatten()?;
        let value = entry.value();
        if value.is_expired(self.config.ttl) || end > value.data.len() {
            return None;
        }
        let hit = (value.data.slice(start..end), value.age_millis());
        self.maybe_touch(cache, key, entry, l1_max_entry_bytes);
        Some(hit)
    }

    #[instrument(
        name = "foyer_cache.get_range",
        skip_all,
        fields(
            location = %location,
            range.start = range.start,
            range.end = range.end,
            range.size = range.end - range.start,
            is_parquet = is_parquet_file(location),
            cache_hit = Empty,
            is_metadata = Empty,
        )
    )]
    async fn get_range_cached(&self, location: &Path, range: Range<u64>) -> ObjectStoreResult<Bytes> {
        let span = tracing::Span::current();
        let is_parquet = is_parquet_file(location);
        let range_cache_key = Self::make_range_cache_key(location, &range);

        let full_cache_key = Self::make_cache_key(location);
        if let Some((sliced, age_millis)) = self.live_slice(&self.cache, &full_cache_key, 0, &range, self.config.l1_max_entry_bytes).await {
            record_range_hit(&self.stats, range.end - range.start);
            span.record("cache_hit", true);
            debug!(
                "Foyer cache HIT (full file) for range: {} (range: {}..{}, size: {} bytes, parquet={}, age={}ms)",
                location,
                range.start,
                range.end,
                range.end - range.start,
                is_parquet,
                age_millis
            );
            return Ok(sliced);
        }

        // Second line after full-file coverage: the exact coalesced data ranges
        // DataFusion repeatedly requests, in the main tier.
        if is_parquet && let Ok(Some(entry)) = self.cache.get(&range_cache_key).await {
            let value = entry.value();
            if !value.is_expired(self.config.ttl) {
                record_range_hit(&self.stats, value.data.len() as u64);
                span.record("cache_hit", true);
                let data = value.data.clone();
                self.maybe_touch(&self.cache, &range_cache_key, entry, self.config.l1_max_entry_bytes);
                return Ok(data);
            }
            add(&self.stats.ttl_expirations, 1);
            self.cache.remove(&range_cache_key);
        }

        // The file's meta, when known, stamps the range admitted after the fallback fetch.
        let range_meta = if is_parquet {
            // Probe before any HEAD, so a steady-state footer read pays zero S3
            // round-trips. l1_max=0: metadata entries are tiny, always keep in L1.
            if let Some((sliced, age_millis)) = self.live_slice(&self.metadata_cache, &range_cache_key, range.start, &range, 0).await {
                self.record_meta_hit(&span, sliced.len() as u64);
                debug!("Metadata cache HIT for: {} (range: {}..{}, size: {} bytes, age={}ms)", location, range.start, range.end, sliced.len(), age_millis);
                return Ok(sliced);
            }

            // Need the file size to classify the request and stamp the cached range's meta.
            let file_meta = self.head_cached(location).await.inspect_err(|e| debug!("Failed to get metadata for {}: {}", location, e))?;

            let file_size = file_meta.size;
            let metadata_size_hint = self.config.parquet_metadata_size_hint as u64;

            // Containment probe against the two ranges `warm_footer` can have populated:
            // the suffix tail (size-hint..size) and, for files smaller than the hint, the
            // whole file (0..size). A reader's footer reads never equal those keys exactly,
            // so the exact-key probe above misses even on a pre-warmed file.
            let warm_start = file_size.saturating_sub(metadata_size_hint);
            // warm_start == 0: both candidates coincide; otherwise the suffix key first.
            let candidates: &[u64] = if warm_start == 0 { &[0] } else { &[warm_start, 0] };
            for &candidate in candidates.iter().filter(|&&c| c <= range.start && range.end <= file_size) {
                let key = Self::make_range_cache_key(location, &(candidate..file_size));
                if let Some((sliced, _)) = self.live_slice(&self.metadata_cache, &key, candidate, &range, 0).await {
                    self.record_meta_hit(&span, range.end - range.start);
                    debug!("Metadata cache HIT (containment {}..{}) for: {} (range: {}..{})", candidate, file_size, location, range.start, range.end);
                    return Ok(sliced);
                }
            }

            // A metadata request reads near the end of the file. A file no bigger than the
            // hint is FULL-FILE class, not metadata: every range in it satisfies footer
            // proximity, so calling it metadata costs one GET per coalesced range.
            let is_metadata_request = range.end <= 8 || (file_size > metadata_size_hint && range.start >= file_size.saturating_sub(metadata_size_hint));
            span.record("is_metadata", is_metadata_request);

            if is_metadata_request {
                span.record("cache_hit", false);
                record_miss_with_fetch(&self.metadata_stats);
                debug!("Metadata cache MISS for Parquet: {} (range: {}..{}, file_size: {})", location, range.start, range.end, file_size);

                let start_time = std::time::Instant::now();
                let inner_span = tracing::trace_span!(parent: &span, "s3.get_range",
                    location = %location,
                    range.start = range.start,
                    range.end = range.end,
                    is_metadata = true
                );
                let data = self.inner.get_range(location, range.clone()).instrument(inner_span).await?;
                let duration = start_time.elapsed();

                debug!(
                    "S3 GET_RANGE request (metadata): {} (range: {}..{}, size: {} bytes, duration: {}ms)",
                    location,
                    range.start,
                    range.end,
                    data.len(),
                    duration.as_millis()
                );

                add(&self.metadata_stats.inner_bytes_read, data.len() as u64);
                self.admit_range(location, range_cache_key, data.clone(), &file_meta);

                return Ok(data);
            }

            // Small files (<= the L1 entry cap) are cached whole inline. Never start a
            // full-object download from a query miss on a large file — that read
            // amplification competes with the foreground range requests; large files are
            // warmed only by upload capture and the post-commit/restart warmer.
            // A bypassed scan declines the admission, so it fetches only the range.
            if file_meta.size <= self.config.l1_max_entry_bytes as u64 && !bypass_active() && is_within_recent_window(location, self.config.cache_recent_days) {
                debug!("Foyer cache MISS for Parquet data: {} (range: {}..{}, fetching full file)", location, range.start, range.end);
                if let Ok(result) = self.get_cached(location).await {
                    let full = Self::read_payload(result.payload).await?;
                    if range.end <= full.len() as u64 {
                        return Ok(Bytes::from(full).slice(range.start as usize..range.end as usize));
                    }
                }
            } else if file_size > PARQUET_RANGE_ALIGNMENT_BYTES {
                let (data, hit) = self.get_blocks(location, &range, &file_meta, false).await?;
                span.record("cache_hit", hit);
                return Ok(data);
            }
            Some(file_meta)
        } else {
            None
        };

        span.record("cache_hit", false);
        record_miss_with_fetch(&self.stats);
        debug!("get_range request for: {} (range: {}..{}, parquet={})", location, range.start, range.end, is_parquet);

        let start_time = std::time::Instant::now();
        let inner_span = tracing::trace_span!(parent: &span, "s3.get_range",
            location = %location,
            range.start = range.start,
            range.end = range.end
        );
        let result = self.inner.get_range(location, range.clone()).instrument(inner_span).await?;
        let duration = start_time.elapsed();

        debug!(
            "S3 GET_RANGE request: {} (range: {}..{}, size: {} bytes, duration: {}ms, parquet: {})",
            location,
            range.start,
            range.end,
            range.end - range.start,
            duration.as_millis(),
            is_parquet
        );

        record_range_miss(&self.stats, result.len() as u64);
        add(&self.stats.inner_bytes_read, result.len() as u64);
        if let Some(meta) = range_meta.as_ref() {
            self.admit_data_range(location, range_cache_key, result.clone(), meta);
        }
        Ok(result)
    }

    /// Serve `range` of a large parquet file from fixed blocks of `PARQUET_RANGE_ALIGNMENT_BYTES`,
    /// each cached under its own key, so reads DataFusion shifts or coalesces differently
    /// share blocks. A miss fetches only its missing blocks, one GET per contiguous run.
    /// `warm` admits the fetched blocks disk-only. Returns the bytes and whether no fetch ran.
    async fn get_blocks(&self, location: &Path, range: &Range<u64>, file: &ObjectMeta, warm: bool) -> ObjectStoreResult<(Bytes, bool)> {
        let blocks = aligned_blocks(range, file.size).collect_vec();
        let key = |blk: &Range<u64>| Self::make_range_cache_key(location, blk);
        let keys = blocks.iter().map(key).collect_vec();
        let mut data: Vec<Option<Bytes>> =
            futures::future::join_all(blocks.iter().zip(&keys).map(|(blk, k)| self.live_slice(&self.cache, k, blk.start, blk, self.config.l1_max_entry_bytes)))
                .await
                .into_iter()
                .map(|hit| hit.map(|(bytes, _)| bytes))
                .collect();
        let runs = coalesce_runs(blocks.iter().zip(&data).filter(|(_, hit)| hit.is_none()).map(|(blk, _)| blk.clone()));
        // Fully cold, nonadmitted reads cannot reuse widened blocks. Keep existing
        // block hits (including partial hits) on the normal reuse path.
        if !runs.is_empty() && data.iter().all(Option::is_none) && !is_within_recent_window(location, self.config.cache_recent_days) {
            record_miss_with_fetch(&self.stats);
            let bytes = self.inner.get_range(location, range.start..range.end.min(file.size)).await?;
            add(&self.stats.inner_bytes_read, bytes.len() as u64);
            record_range_miss(&self.stats, bytes.len() as u64);
            return Ok((bytes, false));
        }
        let fetched = futures::future::try_join_all(runs.iter().map(|run| self.inner.get_range(location, run.clone()))).await?;
        match runs.is_empty() {
            true => record_range_hit(&self.stats, range.end.min(file.size).saturating_sub(range.start)),
            false => add(&self.stats.misses, 1),
        }
        for (run, bytes) in runs.iter().zip(fetched) {
            add(&self.stats.inner_gets, 1);
            add(&self.stats.inner_bytes_read, bytes.len() as u64);
            record_range_miss(&self.stats, bytes.len() as u64);
            for (i, blk) in blocks.iter().enumerate().filter(|(_, blk)| run.start <= blk.start && blk.end <= run.end) {
                let (start, end) = ((blk.start - run.start) as usize, (blk.end - run.start) as usize);
                let block = bytes.slice(start.min(bytes.len())..end.min(bytes.len()));
                // A short read (stale meta) is served but never cached as a whole block.
                if block.len() as u64 == blk.end - blk.start {
                    match warm {
                        true if is_within_recent_window(location, self.config.cache_recent_days) => {
                            insert_on_disk(&self.cache, keys[i].clone(), range_value(location, block.clone(), file))
                        }
                        true => {}
                        false => self.admit_data_range(location, keys[i].clone(), block.clone(), file),
                    }
                }
                data[i] = Some(block);
            }
        }
        let last = blocks.len().saturating_sub(1);
        let mut parts = blocks.iter().zip(data).enumerate().map(|(i, (blk, bytes))| {
            let bytes = bytes.unwrap_or_default();
            // Only the last block may fall short of the request: warn there, not on interior blocks.
            let end = if i == last { range.end } else { range.end.min(blk.end) };
            bytes.slice(clamp_to_available((range.start.max(blk.start) - blk.start) as usize, (end - blk.start) as usize, bytes.len(), location))
        });
        let out = match blocks.len() {
            0 => Bytes::new(),
            1 => parts.next().unwrap_or_default(),
            _ => Bytes::from(parts.collect_vec().concat()),
        };
        Ok((out, runs.is_empty()))
    }

    /// Fetch the uncached blocks of `range` in a large parquet file and admit them disk-only,
    /// so a later query is served locally without displacing the L1 working set.
    pub async fn warm_blocks(&self, location: &Path, range: Range<u64>) -> ObjectStoreResult<()> {
        let file = self.head_cached(location).await?;
        self.get_blocks(location, &range, &file, true).await.map(drop)
    }

    /// Resolve a path's `ObjectMeta` from cache only (no S3): full-file cache,
    /// then — for immutable parquet files only — the dedicated meta cache.
    async fn cached_meta(&self, location: &Path) -> Option<ObjectMeta> {
        let live = |e: Option<CacheEntry>| e.filter(|e| !e.value().is_expired(self.config.ttl)).map(|e| e.value().meta.clone());
        if let Some(meta) = live(self.cache.get(&Self::make_cache_key(location)).await.ok().flatten()) {
            return Some(meta);
        }
        is_parquet_file(location).then_some(())?;
        live(self.metadata_cache.get(&Self::make_meta_cache_key(location)).await.ok().flatten())
    }

    #[instrument(
        name = "foyer_cache.head",
        skip_all,
        fields(
            location = %location,
            cache_hit = Empty,
        )
    )]
    async fn head_cached(&self, location: &Path) -> ObjectStoreResult<ObjectMeta> {
        let span = tracing::Span::current();
        if let Some(meta) = self.cached_meta(location).await {
            span.record("cache_hit", true);
            return Ok(meta);
        }

        span.record("cache_hit", false);
        let inner_span = tracing::trace_span!(parent: &span, "s3.head", location = %location);
        let meta = self.inner.head(location).instrument(inner_span).await?;
        // Only parquet meta is cacheable; Delta log paths can be rewritten in place.
        if is_parquet_file(location) {
            self.admit_meta(location, meta.clone());
        }
        Ok(meta)
    }

    async fn put_cached(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> ObjectStoreResult<PutResult> {
        add(&self.stats.inner_puts, 1);
        let payload_size = payload.content_length();
        let is_parquet = is_parquet_file(location);

        // Cheap (Arc-backed) clone: warms the cache without re-downloading.
        let payload_for_cache = payload.clone();

        debug!("S3 PUT request starting: {} (size: {} bytes, parquet: {})", location, payload_size, is_parquet);
        let start_time = std::time::Instant::now();
        let result = self.inner.put_opts(location, payload, opts).await?;
        debug!(
            "S3 PUT request completed: {} (size: {} bytes, duration: {}ms, parquet: {})",
            location,
            payload_size,
            start_time.elapsed().as_millis(),
            is_parquet
        );

        // Warm a full-file entry from the written bytes; no post-write GET.
        if payload_size > 0 {
            let data = payload_for_cache.as_ref().concat();
            let meta = put_result_meta(location.clone(), payload_size as u64, &result);
            self.insert_main_value(location, CacheValue::new(data, meta), AdmitSource::WriteCapture);
            debug!("Warmed cache from write payload: {} (size: {} bytes)", location, payload_size);
        }

        // Stale per-range metadata entries from the previous version must be dropped.
        if is_parquet {
            self.invalidate_metadata_cache(location).await;
        }
        Ok(result)
    }

    /// Invalidate cache for delete/copy destination
    async fn invalidate_for_delete(&self, location: &Path) {
        self.cache.remove(&Self::make_cache_key(location));
        if is_parquet_file(location) {
            self.invalidate_metadata_cache(location).await;
        }
    }

    /// Admit an entry to the main cache under `key`. Partitions outside the
    /// recent-days window are skipped (served from S3).
    fn admit_main_value(&self, location: &Path, key: String, value: CacheValue, source: AdmitSource) {
        if !is_within_recent_window(location, self.config.cache_recent_days) {
            return;
        }
        let bytes = value.data.len() as u64;
        self.admit(&self.cache, key, value, self.config.l1_max_entry_bytes);
        self.admission.record(source, bytes);
    }

    /// Full-file admission, under the key the read path derives from `location`.
    fn insert_main_value(&self, location: &Path, value: CacheValue, source: AdmitSource) {
        self.admit_main_value(location, Self::make_cache_key(location), value, source);
    }

    /// Single funnel for every cache population, so `scan_bypass_scope` can
    /// steer all of them in one place. `l1_max_entry_bytes = 0` keeps the
    /// default L1+disk placement.
    fn admit(&self, cache: &FoyerCache, key: String, value: CacheValue, l1_max_entry_bytes: usize) {
        // A bypassed scan's first sighting goes disk-only: it cannot evict the hot L1 set,
        // yet re-running the query is served locally rather than paying the cold fetch twice.
        if bypass_active() && !self.repeat_sighting(&key) {
            crate::observability::record_cache_insert_bypassed();
            add(&self.admission.insert_bypassed, 1);
            insert_on_disk(cache, key, value);
        } else {
            insert_main(cache, key, value, l1_max_entry_bytes);
        }
    }

    /// Has a bypassed scan already tried to admit `key` once? First sighting
    /// lands disk-only, second admits normally.
    /// Bounded by clearing wholesale at [`BYPASS_SEEN_MAX`] — a hint only.
    fn repeat_sighting(&self, key: &str) -> bool {
        if self.bypass_seen.len() >= BYPASS_SEEN_MAX {
            self.bypass_seen.clear();
        }
        !self.bypass_seen.insert(key.to_string())
    }

    /// Cache a fetched metadata byte range under `key`.
    fn admit_range(&self, location: &Path, key: String, data: Bytes, file: &ObjectMeta) {
        self.admit(&self.metadata_cache, key, range_value(location, data, file), 0);
    }

    /// Admit an exact parquet data range to the main cache (fallback for files
    /// whose full-file post-commit warm has not landed).
    fn admit_data_range(&self, location: &Path, key: String, data: Bytes, file: &ObjectMeta) {
        self.admit_main_value(location, key, range_value(location, data, file), AdmitSource::ReadMiss);
    }

    /// Cache a path's `ObjectMeta` (body-less entry) so later reads skip the HEAD.
    fn admit_meta(&self, location: &Path, meta: ObjectMeta) {
        self.admit(&self.metadata_cache, Self::make_meta_cache_key(location), CacheValue::new(Vec::new(), meta), 0);
    }

    /// Sliding-TTL refresh: keep an entry at most `ttl` past its *last query*
    /// rather than its insertion. One in-flight refresh per key, off the query path.
    fn maybe_touch(&self, cache: &FoyerCache, key: &str, entry: CacheEntry, l1_max_entry_bytes: usize) {
        // Clamp before the u64 cast so a huge configured TTL can't truncate small.
        let ttl_millis = self.config.ttl.as_millis().min(u64::MAX as u128) as u64;
        if entry.value().age_millis().saturating_mul(2) <= ttl_millis || !self.refreshing.insert(key.to_string()) {
            return;
        }
        let (cache, refreshing, key) = (cache.clone(), self.refreshing.clone(), key.to_string());
        let admission = self.admission.clone();
        self.spawn_tracked(async move {
            let v = entry.value();
            let bytes = v.data.len() as u64;
            insert_main(&cache, key.clone(), CacheValue::new(v.data.clone(), v.meta.clone()), l1_max_entry_bytes);
            admission.record(AdmitSource::Refresh, bytes);
            refreshing.remove(&key);
        });
    }
}

/// Tees written bytes into a bounded buffer so the completed file is cached
/// without a re-download. Past `max_warm_bytes` capture is abandoned; failing to
/// capture never affects the write.
#[derive(derive_more::Debug)]
#[debug("CachingMultipartUpload {{ location: {} }}", location)]
struct CachingMultipartUpload {
    inner: Box<dyn MultipartUpload>,
    location: Path,
    cache: FoyerCache,
    /// `None` once the cap was exceeded (capture abandoned for this upload).
    buffer: Option<Vec<u8>>,
    max_warm_bytes: usize,
    l1_max_entry_bytes: usize,
    admission: Arc<AdmissionStats>,
    /// This upload's slice of the process-wide capture budget; dropping it
    /// returns the bytes.
    reservation: Option<CaptureReservation>,
}

/// Bytes reserved by in-flight write captures. Each upload reserves its full
/// per-upload cap up front — the final size is unknown until `complete()`.
static WRITE_CAPTURE_INFLIGHT: AtomicUsize = AtomicUsize::new(0);

/// RAII claim on `WRITE_CAPTURE_INFLIGHT`.
struct CaptureReservation(usize);

impl CaptureReservation {
    /// Reserve `bytes` if that keeps the process under `budget` (0 = unbudgeted).
    /// Never blocks; over budget means this upload simply doesn't capture.
    fn acquire(bytes: usize, budget: usize) -> Option<Self> {
        if budget == 0 {
            return Some(Self(0));
        }
        WRITE_CAPTURE_INFLIGHT
            .fetch_update(Ordering::AcqRel, Ordering::Relaxed, |cur| (cur.saturating_add(bytes) <= budget).then(|| cur + bytes))
            .ok()
            .map(|_| Self(bytes))
    }
}

impl Drop for CaptureReservation {
    fn drop(&mut self) {
        if self.0 > 0 {
            WRITE_CAPTURE_INFLIGHT.fetch_sub(self.0, Ordering::AcqRel);
        }
    }
}

#[async_trait]
impl MultipartUpload for CachingMultipartUpload {
    fn put_part(&mut self, data: PutPayload) -> object_store::UploadPart {
        if let Some(buf) = self.buffer.as_mut() {
            if buf.len().saturating_add(data.content_length()) > self.max_warm_bytes {
                // Over cap: abandon capture for this upload, return its budget slice.
                self.buffer = None;
                self.reservation = None;
                crate::observability::record_write_capture_skipped();
            } else {
                data.iter().for_each(|chunk| buf.extend_from_slice(chunk));
            }
        }
        self.inner.put_part(data)
    }

    async fn complete(&mut self) -> ObjectStoreResult<PutResult> {
        let result = self.inner.complete().await?;
        let _reservation = self.reservation.take(); // released once this scope ends
        if let Some(buf) = self.buffer.take()
            && !buf.is_empty()
        {
            let size = buf.len() as u64;
            let meta = put_result_meta(self.location.clone(), size, &result);
            // Must use the read path's key derivation or the entry is never found.
            let key = FoyerObjectStoreCache::make_cache_key(&self.location);
            insert_main(&self.cache, key, CacheValue::new(buf, meta), self.l1_max_entry_bytes);
            self.admission.record(AdmitSource::WriteCapture, size);
            debug!("Warmed cache from multipart write: {} (size: {} bytes)", self.location, size);
        }
        Ok(result)
    }

    async fn abort(&mut self) -> ObjectStoreResult<()> {
        self.buffer = None;
        self.reservation = None;
        self.inner.abort().await
    }
}

// Wraps a list stream to log total items + duration when it finishes, surfacing
// slow `_delta_log` scans during a Delta commit.
struct TimedListStream {
    inner: BoxStream<'static, ObjectStoreResult<ObjectMeta>>,
    started: std::time::Instant,
    count: usize,
    prefix: String,
    done: bool,
}
impl TimedListStream {
    fn new(inner: BoxStream<'static, ObjectStoreResult<ObjectMeta>>, prefix: String) -> Self {
        Self { inner, started: std::time::Instant::now(), count: 0, prefix, done: false }
    }
}
impl futures::Stream for TimedListStream {
    type Item = ObjectStoreResult<ObjectMeta>;
    fn poll_next(self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let p = this.inner.as_mut().poll_next(cx);
        match &p {
            std::task::Poll::Ready(Some(_)) => this.count += 1,
            std::task::Poll::Ready(None) if !this.done => {
                this.done = true;
                let ms = this.started.elapsed().as_millis();
                if ms > 1500 {
                    info!("slow_list prefix={} items={} ms={}", this.prefix, this.count, ms);
                }
            }
            _ => {}
        }
        p
    }
}

#[async_trait]
impl ObjectStore for FoyerObjectStoreCache {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> ObjectStoreResult<PutResult> {
        self.put_cached(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        let inner = self.inner.put_multipart_opts(location, opts).await?;
        // Skip capture for cold-partition rewrites; old data is served from S3.
        if !is_within_recent_window(location, self.config.cache_recent_days) {
            return Ok(inner);
        }
        // Cap the tee buffer at the largest entry the disk tier can persist,
        // tightened by the inline-warm and per-upload caps. The budget must
        // be in the min, or every reservation fails and capture silently stops.
        let cap = [
            self.config.warm_inline_max_bytes,
            self.config.write_capture_max_bytes,
            self.config.write_capture_budget_bytes,
            flush_sizing(self.config.disk_size_bytes, self.config.block_size_bytes).1,
        ]
        .into_iter()
        .filter(|&c| c > 0)
        .fold(self.config.block_size_bytes, usize::min);
        // Denied = this upload streams through un-teed; it never waits or fails.
        let reservation = CaptureReservation::acquire(cap, self.config.write_capture_budget_bytes);
        if reservation.is_none() {
            crate::observability::record_write_capture_skipped();
        }
        Ok(Box::new(CachingMultipartUpload {
            inner,
            location: location.clone(),
            cache: self.cache.clone(),
            buffer: reservation.is_some().then(Vec::new),
            max_warm_bytes: cap,
            l1_max_entry_bytes: self.config.l1_max_entry_bytes,
            admission: self.admission.clone(),
            reservation,
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        // Bounded and suffix ranges share the range-cache path: a suffix is resolved
        // to an ABSOLUTE range so both land on the same cache keys.
        if is_unconditional(&options) {
            let resolved = match &options.range {
                Some(GetRange::Bounded(r)) => Some((r.clone(), None)),
                Some(GetRange::Suffix(n)) => self.cached_meta(location).await.map(|m| (m.size.saturating_sub((*n).max(1))..m.size, Some(m))),
                _ => None,
            };
            if let Some((range, cached)) = resolved {
                let bytes = self.get_range_cached(location, range.clone()).await?;
                // Only the bounded arm can need a HEAD: the suffix arm resolves only
                // when the meta was already cached.
                let meta = match cached {
                    Some(meta) => meta,
                    None => self.head_cached(location).await.unwrap_or_else(|_| ObjectMeta {
                        location: location.clone(),
                        last_modified: Utc::now(),
                        size: range.end,
                        e_tag: None,
                        version: None,
                    }),
                };
                return Ok(Self::make_get_result_at(bytes, meta, Attributes::new(), range.start));
            }
            // Suffix with unknown size: the response carries the absolute range and
            // size, so no separate HEAD is needed.
            if let Some(GetRange::Suffix(n)) = options.range {
                let result = self.inner.get_opts(location, GetOptions { range: Some(GetRange::Suffix(n.max(1))), ..Default::default() }).await?;
                let (meta, abs_range, attributes) = (result.meta.clone(), result.range.clone(), result.attributes.clone());
                let bytes = result.bytes().await?;
                record_miss_with_fetch(&self.metadata_stats);
                // Populate under the absolute key bounded reads use, plus the meta
                // cache, so the next footer read hits.
                if is_parquet_file(location) {
                    self.admit_range(location, Self::make_range_cache_key(location, &abs_range), bytes.clone(), &meta);
                    self.admit_meta(location, meta.clone());
                }
                return Ok(Self::make_get_result_at(bytes, meta, attributes, abs_range.start));
            }
        }
        // Bypass cache for complex (conditional / non-bounded) requests
        if options.range.is_some() || options.head || !is_unconditional(&options) {
            return self.inner.get_opts(location, options).await;
        }
        self.get_cached(location).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, ObjectStoreResult<Path>>) -> BoxStream<'static, ObjectStoreResult<Path>> {
        use futures::StreamExt;
        let cache = self.cache.clone();
        // Only the full-file entry is dropped here: per-range metadata keys can't
        // be enumerated without a HEAD, so they age out with the TTL.
        self.inner
            .delete_stream(locations)
            .inspect(move |res| {
                if let Ok(path) = res {
                    cache.remove(&path.to_string());
                }
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        Box::pin(TimedListStream::new(self.inner.list(prefix), prefix.map(|p| p.to_string()).unwrap_or_default()))
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        Box::pin(TimedListStream::new(
            self.inner.list_with_offset(prefix, offset),
            format!("{}@>{}", prefix.map(|p| p.to_string()).unwrap_or_default(), offset),
        ))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await?;
        self.invalidate_for_delete(to).await;
        Ok(())
    }
}

/// Whether a path belongs to the COMMIT-LOG request class: the small control-plane
/// objects of Delta's transaction protocol. Checkpoint **parquet** under
/// `_delta_log/` is deliberately NOT log class — it is a multi-MB bulk transfer.
pub fn is_commit_log_path(location: &Path) -> bool {
    let p = location.as_ref();
    p.contains("_delta_log/") && !p.ends_with(".parquet")
}

/// Routes object-store requests to one of two S3 clients by REQUEST CLASS: the
/// commit log to a short-timeout client, everything else to the long-timeout data
/// client, bounding a hung request that pins a per-table commit lock.
///
/// Bound it HERE, not with an outer `tokio::time::timeout`: an outer timeout
/// abandons the future mid-flight and manufactures an unconfirmed landing.
/// Must sit BELOW the foyer cache and the instrumentation wrapper so cache
/// semantics, metrics and cache keys are unchanged.
#[derive(Debug, derive_more::Display)]
#[display("RequestClassRouter(log={}, data={})", log, data)]
pub struct RequestClassRouter {
    log: Arc<dyn ObjectStore>,
    data: Arc<dyn ObjectStore>,
}

impl RequestClassRouter {
    pub fn new(log: Arc<dyn ObjectStore>, data: Arc<dyn ObjectStore>) -> Self {
        Self { log, data }
    }

    fn route(&self, location: &Path) -> &Arc<dyn ObjectStore> {
        if is_commit_log_path(location) { &self.log } else { &self.data }
    }

    /// Prefix-based routing for LIST: only an explicit `_delta_log` prefix is log
    /// class, since a whole-table LIST must keep the generous data bound.
    fn route_prefix(&self, prefix: Option<&Path>) -> &Arc<dyn ObjectStore> {
        match prefix {
            Some(p) if p.as_ref().contains("_delta_log") => &self.log,
            _ => &self.data,
        }
    }
}

#[derive(Clone, Copy)]
enum StoreOp {
    Get,
    GetRange,
    Head,
    Put,
    Multipart,
    Delete,
    List,
    Copy,
}

pub struct StoreOpStats {
    pub inflight: AtomicU64,
    pub latency: crate::observability::LatencyHistogram,
}

const fn op_stats(name: &'static str) -> (&'static str, StoreOpStats) {
    (name, StoreOpStats { inflight: AtomicU64::new(0), latency: crate::observability::LatencyHistogram::new() })
}

/// Requests that reach the real store, indexed by `StoreOp`.
pub static STORE_OPS: [(&str, StoreOpStats); 8] = [
    op_stats("get"),
    op_stats("get_range"),
    op_stats("head"),
    op_stats("put"),
    op_stats("put_multipart"),
    op_stats("delete"),
    op_stats("list"),
    op_stats("copy"),
];

/// Holds a real-store request in flight until dropped, then records its latency,
/// so a cancelled request cannot leak the in-flight count.
struct StoreRequest(&'static StoreOpStats, std::time::Instant);

impl StoreRequest {
    fn start(op: StoreOp) -> Self {
        let stats = &STORE_OPS[op as usize].1;
        stats.inflight.fetch_add(1, Ordering::Relaxed);
        Self(stats, std::time::Instant::now())
    }

    fn stream<T: Send + 'static>(op: StoreOp, stream: BoxStream<'static, T>) -> BoxStream<'static, T> {
        Self::start(op).guard_stream(stream)
    }

    fn guard_stream<T: Send + 'static>(self, stream: BoxStream<'static, T>) -> BoxStream<'static, T> {
        use futures::StreamExt;
        stream.inspect(move |_| _ = &self).boxed()
    }
}

impl Drop for StoreRequest {
    fn drop(&mut self) {
        self.0.inflight.fetch_sub(1, Ordering::Relaxed);
        self.0.latency.record(self.1.elapsed());
    }
}

#[async_trait]
impl ObjectStore for RequestClassRouter {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> ObjectStoreResult<PutResult> {
        let _request = StoreRequest::start(StoreOp::Put);
        self.route(location).put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        // Multipart is bulk by definition — never log class, whatever the path.
        let _request = StoreRequest::start(StoreOp::Multipart);
        self.data.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        let head = options.head;
        let op = if head {
            StoreOp::Head
        } else if options.range.is_some() {
            StoreOp::GetRange
        } else {
            StoreOp::Get
        };
        let request = StoreRequest::start(op);
        let result = self.route(location).get_opts(location, options).await?;
        // HTTP response bodies are read after get_opts returns its headers.
        // HEAD and local file handles have no remote body to keep in flight.
        let payload = match result.payload {
            object_store::GetResultPayload::Stream(stream) if !head => object_store::GetResultPayload::Stream(request.guard_stream(stream)),
            payload => payload,
        };
        Ok(GetResult { payload, ..result })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> ObjectStoreResult<Vec<Bytes>> {
        let _request = StoreRequest::start(StoreOp::GetRange);
        self.route(location).get_ranges(location, ranges).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, ObjectStoreResult<Path>>) -> BoxStream<'static, ObjectStoreResult<Path>> {
        // A mixed-class stream can't be split without buffering it; log cleanup
        // is off the commit lock and already bounded by CHECKPOINT_OP_TIMEOUT.
        StoreRequest::stream(StoreOp::Delete, self.data.delete_stream(locations))
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        StoreRequest::stream(StoreOp::List, self.route_prefix(prefix).list(prefix))
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        StoreRequest::stream(StoreOp::List, self.route_prefix(prefix).list_with_offset(prefix, offset))
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        let _request = StoreRequest::start(StoreOp::List);
        self.route_prefix(prefix).list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> ObjectStoreResult<()> {
        // Route on the DESTINATION: `rename_if_not_exists` into `_delta_log` is
        // the commit-entry write on non-conditional-put stores.
        let _request = StoreRequest::start(StoreOp::Copy);
        self.route(to).copy_opts(from, to, options).await
    }
}

/// Stamps `x-amz-storage-class` on object-creating requests only (PUT and
/// CreateMultipartUpload). A client default header would also ride on
/// GET/HEAD/LIST/DELETE, which S3-compatible providers may reject.
#[derive(Debug, derive_more::Display)]
#[display("StorageClassStore({class}, {inner})")]
pub struct StorageClassStore {
    pub inner: Arc<dyn ObjectStore>,
    pub class: String,
}

impl StorageClassStore {
    fn stamp(&self, attributes: &mut Attributes) {
        attributes.insert(object_store::Attribute::StorageClass, self.class.clone().into());
    }
}

#[async_trait]
impl ObjectStore for StorageClassStore {
    async fn put_opts(&self, location: &Path, payload: PutPayload, mut opts: PutOptions) -> ObjectStoreResult<PutResult> {
        self.stamp(&mut opts.attributes);
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(&self, location: &Path, mut opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
        self.stamp(&mut opts.attributes);
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
        self.inner.get_opts(location, options).await
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> ObjectStoreResult<Vec<Bytes>> {
        self.inner.get_ranges(location, ranges).await
    }

    fn delete_stream(&self, locations: BoxStream<'static, ObjectStoreResult<Path>>) -> BoxStream<'static, ObjectStoreResult<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> ObjectStoreResult<()> {
        self.inner.copy_opts(from, to, options).await
    }
}

#[cfg(test)]
mod tests {
    use object_store::{ObjectStoreExt, memory::InMemory};

    use super::*;

    #[tokio::test]
    async fn storage_class_store_stamps_puts_and_multipart() -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let store = StorageClassStore { inner: mem.clone(), class: "STANDARD_IA".into() };
        let (single, multi) = (Path::from("a.parquet"), Path::from("b.parquet"));
        store.put(&single, Bytes::from_static(b"x").into()).await?;
        let mut upload = store.put_multipart(&multi).await?;
        upload.put_part(Bytes::from_static(b"y").into()).await?;
        upload.complete().await?;
        for path in [&single, &multi] {
            assert_eq!(mem.get(path).await?.attributes.get(&object_store::Attribute::StorageClass).map(|v| v.as_ref()), Some("STANDARD_IA"));
        }
        Ok(())
    }

    /// The in-flight guard is released and the latency recorded whether a
    /// real-store request completes or is cancelled mid-flight.
    #[tokio::test]
    async fn store_request_guard_survives_cancellation() {
        let mem = Arc::new(InMemory::new());
        let path = Path::from("a.parquet");
        mem.put(&path, Bytes::from_static(b"x").into()).await.unwrap();
        let (slow, _, _) = counting_store(&mem, Duration::from_secs(3600));
        let router = Arc::new(RequestClassRouter::new(slow.clone(), slow));
        let [(_, get), _, (_, head), ..] = &STORE_OPS;
        router.head(&path).await.unwrap();
        assert_eq!((head.inflight.load(Ordering::Relaxed), head.latency.total()), (0, 1));
        let task = tokio::spawn(async move { router.get(&path).await.map(|_| ()) });
        while get.inflight.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!((get.inflight.load(Ordering::Relaxed), get.latency.total()), (0, 1));
    }

    #[test_case::test_case(false, false; "full body completes")]
    #[test_case::test_case(true, false; "range body completes")]
    #[test_case::test_case(true, true; "range body is cancelled")]
    #[tokio::test]
    async fn store_request_guard_covers_the_response_body(range: bool, cancel: bool) {
        let mem = Arc::new(InMemory::new());
        let path = Path::from("body.parquet");
        mem.put(&path, Bytes::from_static(b"abc").into()).await.unwrap();
        let (polled, release) = (Arc::new(tokio::sync::Notify::new()), Arc::new(tokio::sync::Notify::new()));
        let (mut slow, _, _) = counting_store(&mem, Duration::ZERO);
        Arc::get_mut(&mut slow).unwrap().delay = ReadDelay::Body { polled: polled.clone(), release: release.clone() };
        let router = RequestClassRouter::new(slow.clone(), slow);
        let head = router.get_opts(&path, GetOptions::new().with_head(true)).await.unwrap();
        let head_stats = &STORE_OPS[StoreOp::Head as usize].1;
        assert_eq!((head_stats.inflight.load(Ordering::Relaxed), head_stats.latency.total()), (0, 1));
        drop(head);
        let stats = &STORE_OPS[if range { StoreOp::GetRange } else { StoreOp::Get } as usize].1;
        let task = tokio::spawn(async move { if range { router.get_range(&path, 1..2).await } else { router.get(&path).await?.bytes().await } });
        // The consumer has reached the body, so response headers have already returned.
        polled.notified().await;
        assert_eq!((stats.inflight.load(Ordering::Relaxed), stats.latency.total()), (1, 0));
        if cancel {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        } else {
            release.notify_one();
            assert_eq!(task.await.unwrap().unwrap(), Bytes::from_static(if range { b"b" } else { b"abc" }));
        }
        assert_eq!((stats.inflight.load(Ordering::Relaxed), stats.latency.total()), (0, 1));
    }

    /// Removes a test's cache dir when the test ends, including on panic.
    struct CacheDirGuard(PathBuf);

    impl Drop for CacheDirGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    /// A cache over `inner`, plus the guard that removes its dir. `name` keys the
    /// cache dir, so every test (and every `#[test_case]` row) needs its own.
    async fn cache_with(
        name: &str, inner: Arc<dyn ObjectStore>, tweak: impl FnOnce(&mut FoyerCacheConfig),
    ) -> anyhow::Result<(FoyerObjectStoreCache, CacheDirGuard)> {
        let config = FoyerCacheConfig::test_config_with(name, tweak);
        let guard = CacheDirGuard(config.cache_dir.clone());
        Ok((FoyerObjectStoreCache::new(inner, config).await?, guard))
    }

    /// Same, but keeps the `SharedFoyerCache` handle for direct L1/L2 access.
    async fn shared_with(
        name: &str, inner: Arc<dyn ObjectStore>, tweak: impl FnOnce(&mut FoyerCacheConfig),
    ) -> anyhow::Result<(SharedFoyerCache, FoyerObjectStoreCache, CacheDirGuard)> {
        let config = FoyerCacheConfig::test_config_with(name, tweak);
        let guard = CacheDirGuard(config.cache_dir.clone());
        let shared = SharedFoyerCache::new(config).await?;
        let store = FoyerObjectStoreCache::new_with_shared_cache(inner, &shared);
        Ok((shared, store, guard))
    }

    /// A round-trip-counting inner store, with its (heads, gets) counters.
    fn counting_store(inner: &Arc<InMemory>, delay: Duration) -> (Arc<CountingStore>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let (heads, gets) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        (Arc::new(CountingStore { inner: inner.clone(), heads: heads.clone(), gets: gets.clone(), delay: ReadDelay::Headers(delay) }), heads, gets)
    }

    fn meta_for(path: &Path, size: u64) -> ObjectMeta {
        ObjectMeta { location: path.clone(), last_modified: Utc::now(), size, e_tag: None, version: None }
    }

    /// Stream `parts` through the cache's multipart path and complete the upload.
    async fn mpu_put(cache: &FoyerObjectStoreCache, path: &Path, parts: &[Bytes]) -> anyhow::Result<()> {
        let mut upload = cache.put_multipart(path).await?;
        for part in parts {
            upload.put_part(part.clone().into()).await?;
        }
        upload.complete().await?;
        Ok(())
    }

    /// Pins what counts as commit-log class; misrouting either way breaks a timeout.
    #[tokio::test]
    async fn commit_log_traffic_routes_to_the_short_timeout_client() -> anyhow::Result<()> {
        let log = Arc::new(InMemory::new());
        let data = Arc::new(InMemory::new());
        let router = RequestClassRouter::new(log.clone(), data.clone());

        let commit = Path::from("tbl/_delta_log/00000000000000000001.json");
        let checkpoint = Path::from("tbl/_delta_log/00000000000000000001.checkpoint.parquet");
        let part = Path::from("tbl/date=2026-07-30/part-0.parquet");
        for p in [&commit, &checkpoint, &part] {
            router.put(p, PutPayload::from_static(b"x")).await?;
        }
        assert!(log.head(&commit).await.is_ok(), "the commit entry must use the short-timeout client");
        assert!(data.head(&commit).await.is_err());
        assert!(data.head(&checkpoint).await.is_ok(), "checkpoint parquet stays on the data client");
        assert!(data.head(&part).await.is_ok(), "data parquet stays on the data client");
        assert!(log.head(&part).await.is_err());
        assert_eq!(router.get(&commit).await?.bytes().await?, Bytes::from_static(b"x"));

        // LIST routes by prefix: only an explicit _delta_log prefix is log class.
        assert!(matches!(router.route_prefix(Some(&Path::from("tbl/_delta_log"))), s if Arc::ptr_eq(s, &(log.clone() as Arc<dyn ObjectStore>))));
        assert!(matches!(router.route_prefix(Some(&Path::from("tbl"))), s if Arc::ptr_eq(s, &(data.clone() as Arc<dyn ObjectStore>))));
        assert!(matches!(router.route_prefix(None), s if Arc::ptr_eq(s, &(data.clone() as Arc<dyn ObjectStore>))));
        Ok(())
    }

    // Locks in the containment-probe slice math in get_range_cached: neither probe
    // branch may cost an inner fetch after a footer warm.
    #[test_case::test_case("containment_probe", 4096, 3100..3500 ; "suffix key: a strict sub-range of the warmed footer")]
    #[test_case::test_case("containment_probe_small", 512, 16..96 ; "candidate 0: small file warmed whole, read nowhere near the footer")]
    #[tokio::test]
    async fn containment_probe_serves_a_warmed_file_without_an_inner_fetch(name: &str, size: u32, r: Range<u64>) -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        // The probe derives its candidate key from the size hint; the warm below
        // must pass the same value.
        let hint = 1024u64;
        let (cache, _dir) = cache_with(name, inner.clone(), |c| c.parquet_metadata_size_hint = hint as usize).await?;
        let path = Path::from("tbl/date=2026-01-01/part.parquet");
        let data = Bytes::from((0..size).map(|i| (i % 251) as u8).collect::<Vec<u8>>());
        // Put via the inner store so nothing is cached from a write payload.
        inner.put(&path, PutPayload::from(data.clone())).await?;

        // Warm through &cache so the suffix-GET path that populates the range key
        // is covered too.
        assert!(warm_footer(&cache, &path, hint).await, "footer warm must succeed");

        let before = cache.get_stats();
        let got = cache.get_range(&path, r.clone()).await?;
        assert_eq!(got, data.slice(r.start as usize..r.end as usize), "slice math ({name})");

        let after = cache.get_stats();
        assert_eq!(after.metadata.hits, before.metadata.hits + 1, "served by the containment probe ({name})");
        assert_eq!(after.metadata.inner_gets, before.metadata.inner_gets, "no inner fetch after warm");

        cache.shutdown().await?;
        Ok(())
    }

    /// The offsets an aligned read slices back out with must never exceed the
    /// response. Reproduces the prod panic's exact numbers.
    ///
    /// Tested directly rather than through `get_range_cached`: reaching that
    /// branch needs a >1 MiB object, a cache miss, AND metadata that disagrees
    /// with the real file — and an `InMemory` store rejects an out-of-range read
    /// before the slice is ever reached, so an end-to-end test passes whether or
    /// not the bug is present. It did, which is how this test earned its shape.
    #[test]
    fn an_aligned_read_never_slices_past_what_came_back() {
        let path = Path::from("tbl/part.parquet");
        // The prod failure: asked for 1_957_431, got 1_900_074.
        assert_eq!(clamp_to_available(0, 1_957_431, 1_900_074, &path), 0..1_900_074, "must clip to what exists");
        // Exact fit and short-of-fit are both untouched.
        assert_eq!(clamp_to_available(128, 4096, 4096, &path), 128..4096, "an exact response is unchanged");
        assert_eq!(clamp_to_available(128, 1000, 4096, &path), 128..1000, "a response with room to spare is unchanged");
        // Wholly past the end collapses to empty rather than inverting the range,
        // which would panic in `Bytes` just as surely as overrunning it.
        let empty = clamp_to_available(5000, 6000, 4096, &path);
        assert!(empty.is_empty() && empty.start <= empty.end, "a range entirely past the end must be empty, never inverted");
    }

    // An already-elapsed deadline must abandon the foyer flush, not stall exit.
    #[tokio::test]
    async fn shutdown_by_respects_elapsed_deadline() -> anyhow::Result<()> {
        let cache = SharedFoyerCache::new(FoyerCacheConfig::test_config("shutdown_deadline")).await?;
        let start = tokio::time::Instant::now();
        cache.shutdown_by(start).await?; // deadline already reached
        assert!(start.elapsed() < Duration::from_secs(5), "shutdown_by must not block past its deadline");
        Ok(())
    }

    /// Writing through the cache warms it from the payload, so every later read is
    /// a hit — whatever the file count, size, or L1 budget.
    #[test_case::test_case("basic_ops", 10 * 1024 * 1024, &[9] ; "one small file")]
    #[test_case::test_case("s3_bypass", 10 * 1024 * 1024, &[1024, 2048, 4096] ; "several files")]
    #[test_case::test_case("disk", 1024, &[10 * 1024] ; "file larger than the memory budget")]
    #[tokio::test]
    async fn writes_warm_the_cache_so_reads_never_reach_the_inner_store(name: &str, memory_bytes: usize, sizes: &[usize]) -> anyhow::Result<()> {
        let (cache, _dir) = cache_with(name, Arc::new(InMemory::new()), |c| c.memory_size_bytes = memory_bytes).await?;
        cache.reset_stats();

        let files: Vec<(Path, Bytes)> =
            sizes.iter().enumerate().map(|(i, &n)| (Path::from(format!("table/part-{i}.parquet")), Bytes::from(vec![b'a'; n]))).collect();
        for (path, data) in &files {
            cache.put(path, PutPayload::from(data.clone())).await?;
        }
        assert_eq!(cache.get_stats().main.inner_puts, files.len() as u64);

        // Two read passes: both served from the write payload, so no re-fetch.
        for _ in 0..2 {
            for (path, data) in &files {
                assert_eq!(&cache.get(path).await?.bytes().await?[..], &data[..]);
            }
        }

        let stats = cache.get_stats();
        assert_eq!(stats.main.inner_gets, 0, "nothing is ever fetched back from the inner store");
        assert_eq!(stats.main.misses, 0);
        assert_eq!(stats.main.hits, 2 * files.len() as u64);
        assert_eq!(stats.main.bytes_served, 2 * sizes.iter().sum::<usize>() as u64);
        assert_eq!(cache.get_stats().main.bytes_served, stats.main.bytes_served);

        cache.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_deleted_object_is_no_longer_served_from_cache() -> anyhow::Result<()> {
        let (cache, _dir) = cache_with("delete", Arc::new(InMemory::new()), |_| {}).await?;
        let path = Path::from("test/file.parquet");
        cache.put(&path, PutPayload::from(Bytes::from_static(b"test data"))).await?;
        cache.delete(&path).await?;
        // Deletion is processed off the call, and a read that beats it re-admits the entry: no polling.
        tokio::time::sleep(Duration::from_secs(1)).await;

        assert!(cache.get(&path).await.is_err(), "a deleted object must not be served from cache");
        cache.shutdown().await?;
        Ok(())
    }

    /// A cache-hit range read serves a zero-copy slice of the cached object.
    #[tokio::test]
    async fn cache_hit_serves_the_requested_range() -> anyhow::Result<()> {
        let (cache, store, _dir) = shared_with("hit_range", Arc::new(InMemory::new()), |_| {}).await?;
        let path = Path::from("test/zc.parquet");
        let body: Vec<u8> = (0u8..=255).collect();
        cache.cache.insert(FoyerObjectStoreCache::make_cache_key(&path), CacheValue::new(body.clone(), meta_for(&path, body.len() as u64)));

        assert_eq!(&store.get_range_cached(&path, 10..40).await?[..], &body[10..40], "served range must be the cached bytes");
        assert_eq!(&store.get_range_cached(&path, 0..1).await?[..], &body[0..1], "leading edge");
        assert_eq!(&store.get_range_cached(&path, 255..256).await?[..], &body[255..256], "trailing edge");
        Ok(())
    }

    /// A slice held by a reader must refcount the BUFFER only, never pin the cache
    /// ENTRY — otherwise removal and further cache traffic deadlock.
    #[tokio::test]
    async fn held_slice_does_not_pin_the_cache_entry() -> anyhow::Result<()> {
        let (cache, store, _dir) = shared_with("no_pin", Arc::new(InMemory::new()), |_| {}).await?;
        let path = Path::from("test/pin.parquet");
        let body: Vec<u8> = (0u8..=255).collect();
        let key = FoyerObjectStoreCache::make_cache_key(&path);
        cache.cache.insert(key.clone(), CacheValue::new(body.clone(), meta_for(&path, body.len() as u64)));

        let held: Vec<Bytes> = futures::future::try_join_all((0..8).map(|i| store.get_range_cached(&path, i * 8..i * 8 + 8))).await?;

        // Removal and a full traffic cycle must not block on the held slices.
        tokio::time::timeout(Duration::from_secs(1), async {
            cache.cache.remove(&key);
            for i in 0..64u8 {
                let p = Path::from(format!("test/churn_{i}.parquet"));
                cache.cache.insert(FoyerObjectStoreCache::make_cache_key(&p), CacheValue::new(body.clone(), meta_for(&p, 256)));
                cache.cache.get(&FoyerObjectStoreCache::make_cache_key(&p)).await.ok();
            }
        })
        .await
        .expect("cache traffic must proceed while slices are held — a hang here is the 2bb5e85 outage");

        for (i, s) in held.iter().enumerate() {
            assert_eq!(&s[..], &body[i * 8..i * 8 + 8], "held slice stays readable after eviction");
        }
        Ok(())
    }

    #[tokio::test]
    async fn runtime_stats_exposes_effective_config_and_occupancy() -> anyhow::Result<()> {
        let config = FoyerCacheConfig::test_config_with("runtime_stats", |c| {
            c.memory_size_bytes = 1024 * 1024;
            c.l1_max_entry_bytes = 64 * 1024;
        });
        let cache = SharedFoyerCache::new(config.clone()).await?;
        let path = Path::from("test/file.parquet");
        cache.cache.insert(path.to_string(), CacheValue::new(b"cached".to_vec(), meta_for(&path, 6)));

        let stats = cache.runtime_stats();
        assert_eq!(stats.memory_size_bytes, config.memory_size_bytes);
        assert_eq!(stats.disk_size_bytes, config.disk_size_bytes);
        assert_eq!(stats.ttl_seconds, config.ttl.as_secs());
        assert_eq!(stats.l1_max_entry_bytes, config.l1_max_entry_bytes);
        assert_eq!(stats.cache_dir, config.cache_dir);
        assert!(stats.l1_used_bytes >= 6, "cached bytes must count toward L1 usage");
        assert_eq!(stats.entry_count, 1);

        cache.shutdown_by(tokio::time::Instant::now() + Duration::from_secs(5)).await?;
        Ok(())
    }

    /// An untouched entry expires and is re-fetched; one queried past ttl/2 is
    /// re-stamped by the sliding refresh and survives past the base TTL.
    #[test_case::test_case("ttl", 100, None, 200, 0, 1, 1 ; "an expired entry is re-fetched, not served")]
    #[test_case::test_case("sliding_ttl", 1000, Some(600), 400, 1, 0, 0 ; "a query past ttl/2 slides the TTL forward")]
    #[tokio::test]
    async fn ttl_expires_unless_a_query_slides_it(
        name: &str, ttl_ms: u64, touch_after_ms: Option<u64>, wait_ms: u64, hits: u64, misses: u64, expirations: u64,
    ) -> anyhow::Result<()> {
        let (cache, _dir) = cache_with(name, Arc::new(InMemory::new()), |c| c.ttl = Duration::from_millis(ttl_ms)).await?;

        let path = Path::from("table/part-ttl.parquet");
        cache.put(&path, PutPayload::from(Bytes::from(vec![b'h'; 4096]))).await?;

        // Read either immediately (no refresh) or past ttl/2, which re-stamps the entry.
        if let Some(t) = touch_after_ms {
            tokio::time::sleep(Duration::from_millis(t)).await;
        }
        let _ = cache.get(&path).await?;
        tokio::time::sleep(Duration::from_millis(200)).await; // let a sliding re-insert land

        cache.reset_stats(); // normalize: only the final read is under test
        tokio::time::sleep(Duration::from_millis(wait_ms)).await;
        let _ = cache.get(&path).await?;

        let stats = cache.get_stats();
        assert_eq!((stats.main.hits, stats.main.misses, stats.main.ttl_expirations), (hits, misses, expirations), "({name})");

        cache.shutdown().await?;
        Ok(())
    }

    /// Footer ranges cache per (file, range) in the metadata tier; a read away from
    /// the footer promotes the whole file to main; a `put` re-warms it, so later
    /// reads are served from main rather than a stale metadata range.
    #[tokio::test]
    async fn parquet_metadata_ranges_are_cached_then_superseded_by_the_full_file() -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        let (cache, _dir) = cache_with("parquet_metadata", inner.clone(), |c| {
            c.parquet_metadata_size_hint = 1024; // 1KB for testing
            c.ttl = Duration::from_secs(300);
        })
        .await?;

        let file_size = 10 * 1024;
        let path = Path::from("test/file.parquet");
        // Straight to the inner store, so nothing is cached from a write payload.
        inner.put(&path, PutPayload::from(Bytes::from(vec![b'x'; file_size]))).await?;
        cache.reset_stats();

        // 1. The footer (last 1KB) caches only the range, via one inner get_range.
        let footer = (file_size - 1024) as u64..file_size as u64;
        let metadata = cache.get_range(&path, footer.clone()).await?;
        assert_eq!(metadata.len(), 1024);
        let s = cache.get_stats().metadata;
        assert_eq!((s.inner_gets, s.misses, s.hits), (1, 1, 0), "footer read is a metadata miss plus one fetch");

        // 2. The same range again is a metadata hit — no additional inner get.
        assert_eq!(cache.get_range(&path, footer.clone()).await?, metadata);
        let s = cache.get_stats().metadata;
        assert_eq!((s.inner_gets, s.misses, s.hits), (1, 1, 1), "repeat footer read is served from the metadata cache");

        // 3. Data from the beginning fetches and caches the FULL file.
        assert_eq!(cache.get_range(&path, 0..1024).await?.len(), 1024);
        let s = cache.get_stats();
        assert_eq!((s.main.inner_gets, s.main.misses), (1, 1), "a data read promotes the file to the main tier");
        assert_eq!(s.metadata.hits, 1, "still the one metadata hit");

        // 4. Any range now hits the full-file entry.
        assert_eq!(cache.get_range(&path, 2048..3072).await?.len(), 1024);
        let s = cache.get_stats().main;
        assert_eq!((s.inner_gets, s.hits), (1, 1), "no additional inner get once the file is cached whole");

        // 5. Rewriting through the cache invalidates the metadata entries and warms
        //    main from the put payload, so even the footer range hits main.
        cache.reset_stats();
        cache.put(&path, PutPayload::from(Bytes::from(vec![b'b'; file_size]))).await?;
        let _ = cache.get_range(&path, footer).await?;
        assert_eq!(cache.get_stats().main.hits, 1, "Should hit main cache after put");

        cache.shutdown().await?;
        Ok(())
    }

    /// The multipart tee is bounded independently by the inline-warm cap and the
    /// per-upload capture cap; over-cap uploads abandon capture but still upload
    /// correct bytes. The last row covers the clamp: `write_capture_max_bytes = 0`
    /// means "bounded only by the block size", not "disabled".
    #[test_case::test_case("mpu_capture", 1024 * 1024, 0, 0, 256 * 1024, 768 * 1024 ; "bounded by the inline warm cap")]
    #[test_case::test_case("wcap_cap", 0, 512 * 1024, 0, 128 * 1024, 384 * 1024 ; "bounded by the per-upload write-capture cap")]
    #[test_case::test_case("wcap_clamp", 0, 0, 512 * 1024, 128 * 1024, 384 * 1024 ; "block-size cap clamped down to the budget")]
    #[tokio::test]
    async fn an_over_cap_multipart_write_abandons_capture_but_not_the_upload(
        name: &str, inline_cap: usize, capture_cap: usize, budget: usize, small_len: usize, chunk_len: usize,
    ) -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        let (cache, _dir) = cache_with(name, inner.clone(), |c| {
            c.warm_inline_max_bytes = inline_cap;
            c.write_capture_max_bytes = capture_cap;
            c.write_capture_budget_bytes = budget; // 0 isolates the per-upload caps
        })
        .await?;
        cache.reset_stats();

        // Under the cap → captured, so the read is served entirely from cache.
        let small_path = Path::from("table/date=2026-06-05/small.parquet");
        mpu_put(&cache, &small_path, &[Bytes::from(vec![b'a'; small_len])]).await?;
        assert_eq!(cache.get(&small_path).await?.bytes().await?.len(), small_len);
        let stats = cache.get_stats();
        assert_eq!(stats.main.hits, 1, "under-cap multipart write should warm the cache ({name})");
        assert_eq!(stats.main.misses, 0, "no S3 read needed after multipart capture");

        // Over the cap → capture abandoned, upload still correct, first read misses.
        cache.reset_stats();
        let big_path = Path::from("table/date=2026-06-05/big.parquet");
        let chunk = Bytes::from(vec![b'b'; chunk_len]);
        mpu_put(&cache, &big_path, &[chunk.clone(), chunk]).await?;

        assert_eq!(inner.get(&big_path).await?.bytes().await?.len(), 2 * chunk_len, "upload must be unaffected by capture abandonment");
        let _ = cache.get(&big_path).await?;
        assert_eq!(cache.get_stats().main.misses, 1, "over-cap multipart write must not be captured ({name})");

        cache.shutdown().await?;
        Ok(())
    }

    /// Both write-side warm paths must be accounted as WRITE CAPTURE, not read miss.
    #[tokio::test]
    async fn both_write_paths_are_accounted_as_write_capture_not_read_miss() -> anyhow::Result<()> {
        let (cache, _dir) = cache_with("wc_accounting", Arc::new(InMemory::new()), |_| {}).await?;

        let body = Bytes::from(vec![b'p'; 2 * 1024 * 1024]);
        cache.put(&Path::from("t/date=2026-09-12/put.parquet"), PutPayload::from(body.clone())).await?;

        mpu_put(&cache, &Path::from("t/date=2026-09-12/mpu.parquet"), std::slice::from_ref(&body)).await?;

        let admission = cache.admission();
        assert_eq!(admission.write_capture_admitted.load(Ordering::Relaxed), 2, "both write paths must register as write capture");
        assert_eq!(
            admission.read_miss_bytes.load(Ordering::Relaxed),
            0,
            "a write must never be accounted as a read miss — that mislabelling hid the real traffic"
        );
        assert_eq!(admission.write_capture_bytes.load(Ordering::Relaxed), 2 * body.len() as u64);
        cache.shutdown().await?;
        Ok(())
    }

    /// Bytes must land under the source that produced them.
    #[test]
    fn admission_bytes_are_attributed_to_the_source_that_produced_them() {
        let stats = AdmissionStats::default();
        stats.record(AdmitSource::WriteCapture, 10);
        stats.record(AdmitSource::WriteCapture, 20);
        stats.record(AdmitSource::ReadMiss, 30);
        stats.record(AdmitSource::Refresh, 40);

        assert_eq!(stats.write_capture_bytes.load(Ordering::Relaxed), 30);
        assert_eq!(stats.write_capture_admitted.load(Ordering::Relaxed), 2);
        assert_eq!(stats.read_miss_bytes.load(Ordering::Relaxed), 30);
        assert_eq!(stats.refresh_bytes.load(Ordering::Relaxed), 40);
    }

    /// Once the process-wide budget is exhausted, further uploads skip capture —
    /// but never block and never fail.
    #[tokio::test]
    async fn test_write_capture_budget_skips_without_failing_uploads() -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        // Budget fits exactly one concurrent capture (1x the per-upload cap).
        let (cache, _dir) = cache_with("wcap_budget", inner.clone(), |c| {
            c.write_capture_max_bytes = 512 * 1024;
            c.write_capture_budget_bytes = 512 * 1024;
        })
        .await?;
        cache.reset_stats();

        let first_path = Path::from("table/date=2026-06-05/first.parquet");
        let second_path = Path::from("table/date=2026-06-05/second.parquet");
        let data = Bytes::from(vec![b'c'; 64 * 1024]);

        // Hold the first upload open so its reservation is still outstanding.
        let mut first = cache.put_multipart(&first_path).await?;
        first.put_part(data.clone().into()).await?;
        let mut second = cache.put_multipart(&second_path).await?; // over budget → no capture
        second.put_part(data.clone().into()).await?;
        second.complete().await?;
        first.complete().await?;

        assert_eq!(inner.get(&first_path).await?.bytes().await?.len(), data.len());
        assert_eq!(inner.get(&second_path).await?.bytes().await?.len(), data.len());

        let _ = cache.get(&first_path).await?;
        let _ = cache.get(&second_path).await?;
        let stats = cache.get_stats();
        assert_eq!(stats.main.hits, 1, "the in-budget upload should be captured");
        assert_eq!(stats.main.misses, 1, "the over-budget upload should skip capture");

        // The budget is a transient bound, not a latch: capture works again.
        cache.reset_stats();
        let third_path = Path::from("table/date=2026-06-05/third.parquet");
        mpu_put(&cache, &third_path, std::slice::from_ref(&data)).await?;
        let _ = cache.get(&third_path).await?;
        assert_eq!(cache.get_stats().main.hits, 1, "budget must be released when an upload completes");

        cache.shutdown().await?;
        Ok(())
    }

    /// foyer's max entry IS the block size — anything larger silently never
    /// persists — so a 2GiB floor wins, and above it the block size tracks 2x the
    /// optimize target.
    #[test_case::test_case(None, None => 2 << 30 ; "defaults: the 2GiB hard floor")]
    #[test_case::test_case(Some(2 * 1024 * 1024 * 1024), None => 4 << 30 ; "block size tracks 2x a target above the floor")]
    #[test_case::test_case(Some(16 * 1024 * 1024), Some(256) => 2 << 30 ; "a small target and a small block size still floor at 2GiB")]
    fn block_size_tracks_optimize_target(optimize_target: Option<i64>, block_size_mb: Option<usize>) -> usize {
        use crate::config::AppConfig;
        let mut cfg = AppConfig::default();
        if let Some(t) = optimize_target {
            cfg.parquet.timefusion_optimize_target_size = t;
        }
        if let Some(mb) = block_size_mb {
            cfg.cache.timefusion_foyer_block_size_mb = mb;
        }
        FoyerCacheConfig::from_app_config(&cfg).block_size_bytes
    }

    #[test]
    fn test_is_within_recent_window() {
        let today = Utc::now().date_naive();
        let recent = Path::from(format!("t/date={}/part.parquet", today));
        let old = Path::from(format!("t/date={}/part.parquet", today - chrono::Duration::days(30)));

        assert!(is_within_recent_window(&recent, 8));
        assert!(!is_within_recent_window(&old, 8));
        // 0 = no age limit → everything admitted.
        assert!(is_within_recent_window(&old, 0));
        // No date= segment (Delta log, checkpoints) → always admitted.
        assert!(is_within_recent_window(&Path::from("t/_delta_log/00001.json"), 8));
    }

    #[test_case::test_case("recent_window_hot", 0, 1, 0 ; "a recent-partition write is cached")]
    #[test_case::test_case("recent_window_old", 30, 0, 1 ; "an old-partition write is skipped, so the read goes to S3")]
    #[tokio::test]
    async fn recent_window_admits_only_recent_partition_writes(name: &str, days_old: i64, hits: u64, misses: u64) -> anyhow::Result<()> {
        let (cache, _dir) = cache_with(name, Arc::new(InMemory::new()), |c| c.cache_recent_days = 8).await?;
        cache.reset_stats();

        let path = Path::from(format!("t/date={}/part.parquet", Utc::now().date_naive() - chrono::Duration::days(days_old)));
        cache.put(&path, PutPayload::from(Bytes::from(vec![b'a'; 4096]))).await?;
        let _ = cache.get(&path).await?;

        let stats = cache.get_stats();
        assert_eq!((stats.main.hits, stats.main.misses), (hits, misses), "({name})");

        cache.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_warm_full_primes_main_cache() -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        let (cache, _dir) = cache_with("warm_full", inner.clone(), |_| {}).await?;

        let file_size = 8 * 1024;
        let path = Path::from("table/date=2026-06-05/part-1.parquet");
        inner.put(&path, PutPayload::from(Bytes::from(vec![b'y'; file_size]))).await?;
        cache.reset_stats();

        // The warm itself is one miss; reset to isolate post-warm reads.
        assert!(warm_full(&cache, &path).await);
        let stats = cache.get_stats();
        assert_eq!(stats.main.misses, 1, "warm should fetch the full file once");
        cache.reset_stats();

        let _ = cache.get_range(&path, 0..1024).await?;
        let stats = cache.get_stats();
        assert_eq!(stats.main.hits, 1, "data read should hit main cache after full warm");
        assert_eq!(stats.main.misses, 0);

        cache.shutdown().await?;
        Ok(())
    }

    /// Header and footer warming must both use the metadata cache, so a Parquet
    /// reader's magic probe cannot fall through to a full data read.
    #[tokio::test]
    async fn warm_parquet_metadata_primes_header_and_footer() -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        let path = Path::from("table/date=2026-06-05/meta.parquet");
        let size = 4096usize;
        inner.put(&path, PutPayload::from(Bytes::from(vec![b'x'; size]))).await?;
        let (cache, _dir) = cache_with("header_footer", inner, |c| c.parquet_metadata_size_hint = 1024).await?;

        assert!(warm_parquet_metadata(&cache, &path, 1024).await);
        cache.reset_stats();
        assert_eq!(cache.get_range(&path, 0..8).await?.len(), 8);
        assert_eq!(cache.get_range(&path, 3500..3600).await?.len(), 100);
        let stats = cache.get_stats();
        assert_eq!(stats.metadata.hits, 2);
        assert_eq!(stats.metadata.inner_gets, 0);
        cache.shutdown().await?;
        Ok(())
    }

    /// Guards key consistency across the three paths that derive a cache key
    /// independently (write warm, `make_cache_key`, `evict_data_entry`); divergence
    /// means an entry is never read back, or never evicted. Assertions are on the
    /// in-memory layer because foyer's `remove` is async on disk.
    #[test_case::test_case("evict_entry", false ; "a single put warms from the write payload")]
    #[test_case::test_case("mpu_key_consistency", true ; "a multipart complete() warms under the same key")]
    #[tokio::test]
    async fn a_warmed_entry_is_read_back_and_evicted_under_one_key(name: &str, multipart: bool) -> anyhow::Result<()> {
        let (shared, cache, _dir) = shared_with(name, Arc::new(InMemory::new()), |_| {}).await?;
        cache.reset_stats();

        let path = Path::from("table/date=2026-06-05/part.parquet");
        let data = Bytes::from(vec![b'z'; 64 * 1024]);
        if multipart {
            mpu_put(&cache, &path, std::slice::from_ref(&data)).await?;
        } else {
            cache.put(&path, PutPayload::from(data.clone())).await?;
        }

        // A key mismatch surfaces here as a miss plus an S3 fetch.
        let _ = cache.get(&path).await?;
        let stats = cache.get_stats();
        assert_eq!(stats.main.hits, 1, "warmed entry must be found by a plain GET, warm/read key match ({name})");
        assert_eq!(stats.main.misses, 0, "no S3 read needed after write capture");
        assert!(shared.cache.memory().contains(&path.to_string()), "warmed entry should be in the in-memory cache");

        shared.evict_data_entry(path.as_ref());
        assert!(!shared.cache.memory().contains(&path.to_string()), "evict must drop the same key warming/reads use");

        cache.shutdown().await?;
        Ok(())
    }

    #[derive(Debug)]
    enum ReadDelay {
        Headers(Duration),
        Body { polled: Arc<tokio::sync::Notify>, release: Arc<tokio::sync::Notify> },
    }

    /// Counts S3-equivalent round-trips; `head()` routes through `get_opts`.
    #[derive(Debug, derive_more::Display)]
    #[display("CountingStore")]
    struct CountingStore {
        inner: Arc<InMemory>,
        heads: Arc<AtomicUsize>,
        gets: Arc<AtomicUsize>,
        delay: ReadDelay,
    }

    #[async_trait]
    impl ObjectStore for CountingStore {
        async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> ObjectStoreResult<PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }

        async fn put_multipart_opts(&self, location: &Path, opts: PutMultipartOptions) -> ObjectStoreResult<Box<dyn MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }

        async fn get_opts(&self, location: &Path, options: GetOptions) -> ObjectStoreResult<GetResult> {
            if options.head {
                self.heads.fetch_add(1, Ordering::Relaxed);
            } else {
                self.gets.fetch_add(1, Ordering::Relaxed);
            }
            let head = options.head;
            if !head
                && let ReadDelay::Headers(delay) = &self.delay
                && !delay.is_zero()
            {
                tokio::time::sleep(*delay).await;
            }
            let mut result = self.inner.get_opts(location, options).await?;
            if !head
                && let ReadDelay::Body { polled, release } = &self.delay
                && let object_store::GetResultPayload::Stream(stream) = result.payload
            {
                use futures::StreamExt;
                let (polled, release) = (polled.clone(), release.clone());
                let stream = stream.then(move |chunk| {
                    let (polled, release) = (polled.clone(), release.clone());
                    async move {
                        polled.notify_one();
                        release.notified().await;
                        chunk
                    }
                });
                result.payload = object_store::GetResultPayload::Stream(stream.boxed());
            }
            Ok(result)
        }

        fn delete_stream(&self, locations: BoxStream<'static, ObjectStoreResult<Path>>) -> BoxStream<'static, ObjectStoreResult<Path>> {
            self.inner.delete_stream(locations)
        }

        fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, ObjectStoreResult<ObjectMeta>> {
            self.inner.list(prefix)
        }

        async fn list_with_delimiter(&self, prefix: Option<&Path>) -> ObjectStoreResult<ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }

        async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> ObjectStoreResult<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    #[tokio::test]
    async fn failed_get_removes_fetch_lock() -> anyhow::Result<()> {
        let (cache, _dir) = cache_with("failed_get_cleanup", Arc::new(InMemory::new()), |_| {}).await?;
        assert!(cache.get(&Path::from("table/date=2026-01-01/missing.parquet")).await.is_err());
        assert!(cache.main_fetch_locks.is_empty(), "failed fetch must not retain its lock");
        cache.shutdown().await?;
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_cold_gets_share_one_inner_fetch() -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        let path = Path::from(format!("table/date={}/part.parquet", Utc::now().date_naive()));
        inner.put(&path, PutPayload::from(Bytes::from(vec![b'x'; 1024]))).await?;
        let (counting, _heads, gets) = counting_store(&inner, Duration::from_millis(50));
        let (cache, _dir) = cache_with("singleflight", counting, |_| {}).await?;

        let (first, second) = tokio::join!(cache.get(&path), cache.get(&path));
        first?;
        second?;
        assert_eq!(gets.load(Ordering::Relaxed), 1, "concurrent cold reads must share one inner GET");
        let stats = cache.get_stats();
        assert_eq!(stats.main.misses, 1);
        assert_eq!(stats.main.hits, 1);
        cache.shutdown().await?;
        Ok(())
    }

    /// A footer warm is a single suffix GET (no HEAD); a later footer read of a
    /// warmed file costs zero round-trips.
    #[tokio::test]
    async fn test_warm_footer_eliminates_read_path_heads() -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let file_size = 10 * 1024usize;
        let path = Path::from("table/date=2026-06-05/part-heads.parquet");
        mem.put(&path, PutPayload::from(Bytes::from(vec![b'x'; file_size]))).await?;

        let (counting, heads, gets) = counting_store(&mem, Duration::ZERO);
        let (cache, _dir) = cache_with("warm_footer_heads", counting, |c| c.parquet_metadata_size_hint = 1024).await?;
        cache.reset_stats();

        assert!(warm_footer(&cache, &path, 1024).await);
        assert_eq!(heads.load(Ordering::Relaxed), 0, "suffix warm must not issue a HEAD");
        assert_eq!(gets.load(Ordering::Relaxed), 1, "suffix warm is a single GET");
        let s = cache.get_stats().metadata;
        assert_eq!((s.misses, s.hits), (1, 0), "warm should fetch the footer once");

        let footer = (file_size - 1024) as u64..file_size as u64;
        let bytes = cache.get_range(&path, footer).await?;
        assert_eq!(bytes.len(), 1024);
        assert_eq!(heads.load(Ordering::Relaxed), 0, "warmed footer read must not HEAD");
        assert_eq!(gets.load(Ordering::Relaxed), 1, "warmed footer read must not GET (still just the warm)");
        assert_eq!(cache.get_stats().metadata.hits, 1, "footer read should hit the metadata cache after warm");

        cache.shutdown().await?;
        Ok(())
    }

    // A wide historical scan must READ through the cache without POPULATING L1.
    #[tokio::test]
    async fn bypass_scope_keeps_misses_out_of_l1_but_not_hits() -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        let (cache, _dir) = cache_with("scan_bypass", inner.clone(), |_| {}).await?;
        let hot = Path::from("tbl/date=2026-01-02/hot.parquet");
        let cold = Path::from("tbl/date=2020-01-01/cold.parquet");
        cache.put(&hot, PutPayload::from_static(b"hot-bytes")).await?; // cached from the write payload
        inner.put(&cold, PutPayload::from_static(b"cold-bytes")).await?; // only in the inner store
        cache.reset_stats();

        let (hot_bytes, cold_bytes) =
            scan_bypass_scope(true, async { (cache.get(&hot).await.unwrap().bytes().await.unwrap(), cache.get(&cold).await.unwrap().bytes().await.unwrap()) })
                .await;
        assert_eq!(hot_bytes, Bytes::from_static(b"hot-bytes"));
        assert_eq!(cold_bytes, Bytes::from_static(b"cold-bytes"));
        let stats = cache.get_stats();
        assert_eq!(stats.main.hits, 1, "lookups still hit inside a bypass scope");
        assert_eq!(stats.main.inner_gets, 1, "the miss still fetches");
        assert!(!cache.cache.memory().contains(cold.as_ref()), "a bypassed miss must not populate L1");
        assert!(cache.cache.contains(hot.as_ref()), "the pre-existing hot entry survives the scan");

        // Same read outside the scope populates normally.
        cache.get(&cold).await?.bytes().await?;
        assert!(cache.cache.contains(cold.as_ref()));
        assert!(!bypass_active(), "the scope must not leak past its future");

        cache.shutdown().await?;
        Ok(())
    }

    /// A bypassed scan's first sighting lands disk-only: the hot L1 set is untouched,
    /// yet re-running the same query is served locally instead of paying the cold fetch twice.
    #[tokio::test]
    async fn a_repeated_bypassed_scan_is_served_locally_on_the_second_run() -> anyhow::Result<()> {
        let inner = Arc::new(InMemory::new());
        let (cache, _dir) = cache_with("bypass_repeat", inner.clone(), |_| {}).await?;
        let cold = Path::from("tbl/date=2020-01-01/cold.parquet");
        inner.put(&cold, PutPayload::from_static(b"cold-bytes")).await?;

        scan_bypass_scope(true, async { cache.get(&cold).await.unwrap().bytes().await.unwrap() }).await;
        assert!(!cache.cache.memory().contains(cold.as_ref()), "a one-off scan must not occupy L1");
        let second = scan_bypass_scope(true, async { cache.get(&cold).await.unwrap().bytes().await.unwrap() }).await;
        assert_eq!(second, Bytes::from_static(b"cold-bytes"));
        assert_eq!(cache.get_stats().main.inner_gets, 1, "the second run must not refetch");

        assert!(!bypass_active(), "the scope must not leak past its future");
        cache.shutdown().await?;
        Ok(())
    }

    /// A parquet file no bigger than the metadata size hint is FULL-FILE class.
    #[tokio::test]
    async fn tiny_parquet_file_is_cached_whole_not_per_range() -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let (counting, _heads, gets) = counting_store(&mem, Duration::ZERO);
        let (_shared, cache, _dir) = shared_with("tiny_full", counting, |_| {}).await?;

        let path = Path::from("tbl/date=2026-01-02/tiny.parquet");
        let body: Vec<u8> = (0..200u8).collect(); // far below the metadata size hint
        mem.put(&path, PutPayload::from(Bytes::from(body.clone()))).await?;

        assert_eq!(&cache.get_range_cached(&path, 0..64).await?[..], &body[0..64]);
        let after_first = gets.load(Ordering::Relaxed);
        assert_eq!(&cache.get_range_cached(&path, 64..128).await?[..], &body[64..128]);
        assert_eq!(&cache.get_range_cached(&path, 10..190).await?[..], &body[10..190]);
        assert_eq!(gets.load(Ordering::Relaxed), after_first, "later ranges must be main-tier hits, not per-range GETs");
        Ok(())
    }

    /// A bypassed scan declines its first admission, so fetching an L1-sized file
    /// whole per range miss costs a full GET and pins the whole body behind the
    /// returned slice, outside every memory pool, once per concurrent range.
    #[tokio::test]
    async fn bypassed_range_miss_on_an_l1_sized_file_fetches_only_the_range() -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let (_shared, cache, _dir) = shared_with("bypass_small", mem.clone(), |c| c.l1_max_entry_bytes = 8 << 20).await?;
        let path = Path::from("tbl/date=2026-01-02/small.parquet");
        let body: Vec<u8> = (0..4 << 20).map(|i| (i % 251) as u8).collect();
        mem.put(&path, PutPayload::from(Bytes::from(body.clone()))).await?;

        let got = scan_bypass_scope(true, cache.get_range_cached(&path, 100..200)).await?;
        assert_eq!(&got[..], &body[100..200]);
        assert_eq!(cache.get_stats().main.inner_bytes_read, PARQUET_RANGE_ALIGNMENT_BYTES, "a bypassed miss must fetch its aligned range, not the 4 MiB file");
        Ok(())
    }

    /// Cold misses cannot amortize extra fetched bytes because admission rejects their partition.
    #[test_case::test_case(4096, 8 << 20, false, 200, 200 ; "cold small file")]
    #[test_case::test_case(3 * PARQUET_RANGE_ALIGNMENT_BYTES as usize, 64, false, 200, 200 ; "cold aligned file")]
    #[test_case::test_case(3 * PARQUET_RANGE_ALIGNMENT_BYTES as usize, 64, true, 200, 0 ; "existing cold block stays usable")]
    #[test_case::test_case(3 * PARQUET_RANGE_ALIGNMENT_BYTES as usize, 64, true, 1_500_000, 2 * PARQUET_RANGE_ALIGNMENT_BYTES ; "partial cold block hit stays useful")]
    #[tokio::test]
    async fn nonadmitted_range_misses_fetch_only_requested_bytes(body_len: usize, l1_cap: usize, cached: bool, end: u64, fetched: u64) -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let (shared, cache, _dir) = shared_with("nonadmitted_range", mem.clone(), |c| {
            c.cache_recent_days = 8;
            c.l1_max_entry_bytes = l1_cap;
        })
        .await?;
        let path = Path::from(format!("tbl/date={}/part.parquet", Utc::now().date_naive() - chrono::Duration::days(30)));
        let body: Vec<u8> = (0..body_len).map(|i| (i % 251) as u8).collect();
        mem.put(&path, PutPayload::from(Bytes::from(body.clone()))).await?;
        if cached {
            let block = 0..PARQUET_RANGE_ALIGNMENT_BYTES;
            shared.cache.insert(
                FoyerObjectStoreCache::make_range_cache_key(&path, &block),
                range_value(&path, Bytes::copy_from_slice(&body[..block.end as usize]), &meta_for(&path, body_len as u64)),
            );
        }
        for _ in 0..2 {
            assert_eq!(&cache.get_range_cached(&path, 100..end).await?[..], &body[100..end as usize]);
        }
        assert_eq!(cache.get_stats().main.inner_bytes_read, fetched, "cold reads must preserve hits and avoid uncacheable overfetch");
        assert!(!shared.contains_data(path.as_ref()), "a range read must not populate the full file");
        Ok(())
    }

    /// A data-range miss on a large parquet file is range-only — full-file warming
    /// never happens on the query path — and a later range inside an
    /// already-fetched window is a hit that never touches the inner store.
    #[test_case::test_case("large_warm", 4096, &[100..200, 200..300], 100..200, 2, 200 ; "unaligned file: exact ranges, a repeated range hits")]
    #[test_case::test_case("aligned_ranges", 3 * PARQUET_RANGE_ALIGNMENT_BYTES as usize, std::slice::from_ref(&(100..1_500_000)), 200..1_400_000, 1, 2 * PARQUET_RANGE_ALIGNMENT_BYTES ; "aligned window: a shifted predicate range in the same window hits")]
    #[tokio::test]
    async fn large_file_ranges_are_cached_per_range_not_as_a_full_file(
        name: &str, body_len: usize, cold_ranges: &[Range<u64>], warm_range: Range<u64>, misses: u64, bytes_read: u64,
    ) -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let (shared, cache, _dir) = shared_with(name, mem.clone(), |c| c.l1_max_entry_bytes = 64).await?;

        let path = Path::from(format!("tbl/date=2026-01-02/{name}.parquet"));
        let body: Vec<u8> = (0..body_len).map(|i| (i % 251) as u8).collect();
        mem.put(&path, PutPayload::from(Bytes::from(body.clone()))).await?;

        for r in cold_ranges {
            assert_eq!(&cache.get_range_cached(&path, r.clone()).await?[..], &body[r.start as usize..r.end as usize]);
        }
        assert!(!shared.contains_data(path.as_ref()), "query ranges must not trigger a full-file cache population");
        let cold = cache.get_stats().main;
        assert_eq!(cold.range_misses, misses);
        assert_eq!(cold.range_bytes_read, bytes_read, "inner bytes must track the fetched ranges, not the whole object ({name})");
        assert_eq!(cold.inner_bytes_read, bytes_read);

        assert_eq!(&cache.get_range_cached(&path, warm_range.clone()).await?[..], &body[warm_range.start as usize..warm_range.end as usize]);
        let warm = cache.get_stats().main;
        assert_eq!(warm.range_hits, 1, "a range inside an already-fetched window must hit the main range cache ({name})");
        assert_eq!(warm.inner_bytes_read, cold.inner_bytes_read, "a range hit must not touch the inner store");
        Ok(())
    }

    /// Prod-sized devices keep 4 x 64 MiB flushers; a device smaller than its own buffers
    /// (CI e2e: 50 MB under 2 GiB blocks) falls back to one small flusher. The fixed sizing
    /// broke flush write-capture on Linux CI.
    #[test_case::test_case(313 << 30, 2 << 30 => (4, 64 << 20, 1 << 30); "prod")]
    #[test_case::test_case(50 << 20, 2 << 30 => (1, 12_800 << 10, 50 << 20); "ci e2e device smaller than a block")]
    #[test_case::test_case(512 << 20, 64 << 20 => (4, 64 << 20, 512 << 20); "eight small blocks")]
    #[test_case::test_case(192 << 20, 64 << 20 => (2, 48 << 20, 192 << 20); "three blocks keep a spare")]
    fn flush_sizing_scales_to_the_device(disk: usize, block: usize) -> (usize, usize, usize) {
        flush_sizing(disk, block)
    }

    /// A disk tier recovered with no clean block must still take writes. Prod reopened 158
    /// blocks with data and 0 clean, then wrote nothing for its whole life (`l2_write_bytes`
    /// 0 after 12.8 GB admitted): nothing reclaims until a block is written, and no block can
    /// be written without a clean one.
    #[tokio::test]
    async fn a_disk_tier_reopened_without_a_clean_block_still_takes_writes() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let open = || build_hybrid_cache(dir.path(), 1 << 20, 1, 512 << 20, 64 << 20, None);
        let put = |cache: &FoyerCache, key: String| {
            let value = CacheValue::new(vec![7u8; 2 << 20], meta_for(&Path::from(key.as_str()), 2 << 20));
            cache.insert_with_properties(key, value, HybridCacheProperties::default().with_location(Location::OnDisk));
        };
        let cache = open().await?;
        (0..40).for_each(|i| put(&cache, format!("fill{i}")));
        cache.close().await?;
        drop(cache);
        // Every block a copy of a data block: the state a stop mid-write leaves behind.
        let blocks = std::fs::read_dir(dir.path())?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.to_string_lossy().contains("foyer-storage"))
            .sorted()
            .collect_vec();
        let data = blocks.iter().find(|p| std::fs::read(p).is_ok_and(|b| b.iter().take(4096).any(|&x| x != 0))).expect("a written block").clone();
        blocks.iter().filter(|p| **p != data).try_for_each(|p| std::fs::copy(&data, p).map(drop))?;

        let cache = open().await?;
        (0..8).for_each(|i| put(&cache, format!("after{i}")));
        tokio::time::timeout(Duration::from_secs(10), cache.storage().wait()).await.map_err(|_| anyhow::anyhow!("flushers never got a clean block"))?;
        assert!(cache.statistics().disk_write_bytes() > 0, "the reopened disk tier wrote nothing");
        Ok(())
    }

    /// The disk tier must keep what the read path steers to it. foyer drops an entry, without
    /// error, when its flush buffer is full or the entry is larger than that buffer (16 MiB by
    /// default), so a cold scan's burst and every entry above `l1_max_entry_bytes` were lost.
    #[tokio::test]
    async fn disk_tier_keeps_bursts_and_large_entries() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let cache = build_hybrid_cache(dir.path(), 1 << 20, 1, 1 << 30, 64 << 20, None).await?;
        let sizes = std::iter::repeat_n(2usize << 20, 48).chain([24 << 20]).collect_vec();
        for (i, &len) in sizes.iter().enumerate() {
            let value = CacheValue::new(vec![i as u8; len], meta_for(&Path::from(format!("k{i}")), len as u64));
            cache.insert_with_properties(format!("k{i}"), value, HybridCacheProperties::default().with_location(Location::OnDisk));
        }
        cache.storage().wait().await;
        let mut lost = vec![];
        for (i, &len) in sizes.iter().enumerate() {
            if cache.get(&format!("k{i}")).await?.is_none() {
                lost.push((i, len));
            }
        }
        assert!(lost.is_empty(), "entries never reached disk: {lost:?}");
        Ok(())
    }

    /// Data ranges are cached as fixed blocks, so a request is served from whatever blocks
    /// earlier requests fetched, however those requests were shifted or coalesced, and a miss
    /// fetches only its missing blocks: one GET per contiguous missing run.
    #[test_case::test_case(&[(100, 1_500_000)], 1_100_000..1_900_000, 0, 0 ; "shifted inside a fetched span: no fetch")]
    #[test_case::test_case(&[(100, 1_500_000)], 1_200_000..2_500_000, 1 << 20, 1 ; "overlapping: only the new block")]
    #[test_case::test_case(&[(10, 20), (2_200_000, 2_300_000)], 0..3_000_000, 1 << 20, 1 ; "hole between cached blocks: one block")]
    #[test_case::test_case(&[(10, 20)], 0..4_194_304, 3 << 20, 1 ; "tail after a cached head: one run")]
    #[tokio::test]
    async fn a_data_range_fetches_only_its_uncached_blocks(warm: &[(u64, u64)], range: Range<u64>, bytes: u64, gets: u64) -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let (_shared, cache, _dir) = shared_with("block_ranges", mem.clone(), |c| c.l1_max_entry_bytes = 64).await?;
        let path = Path::from("tbl/date=2026-01-02/blocks.parquet");
        let body: Vec<u8> = (0..4 * PARQUET_RANGE_ALIGNMENT_BYTES as usize).map(|i| (i % 251) as u8).collect();
        mem.put(&path, PutPayload::from(Bytes::from(body.clone()))).await?;
        for &(start, end) in warm {
            cache.get_range_cached(&path, start..end).await?;
        }
        let before = cache.get_stats().main;
        assert_eq!(&cache.get_range_cached(&path, range.clone()).await?[..], &body[range.start as usize..range.end as usize]);
        let after = cache.get_stats().main;
        assert_eq!((after.inner_bytes_read - before.inner_bytes_read, after.inner_gets - before.inner_gets), (bytes, gets));
        Ok(())
    }

    /// `warm_blocks` lands a range's blocks disk-only: a later query reads none of it from the
    /// store, and the L1 working set is untouched.
    #[tokio::test]
    async fn warmed_blocks_serve_a_later_query_without_a_fetch() -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let (_shared, cache, _dir) = shared_with("block_warm", mem.clone(), |c| c.l1_max_entry_bytes = 2 << 20).await?;
        let path = Path::from("tbl/date=2026-01-02/warm.parquet");
        let body: Vec<u8> = (0..3 * PARQUET_RANGE_ALIGNMENT_BYTES as usize).map(|i| (i % 251) as u8).collect();
        mem.put(&path, PutPayload::from(Bytes::from(body.clone()))).await?;
        cache.warm_blocks(&path, 0..body.len() as u64).await?;
        assert_eq!(cache.cache.memory().usage(), 0, "warming must not occupy L1");
        let before = cache.get_stats().main.inner_bytes_read;
        assert_eq!(&cache.get_range_cached(&path, 700_000..2_900_000).await?[..], &body[700_000..2_900_000]);
        assert_eq!(cache.get_stats().main.inner_bytes_read, before, "a warmed range must not touch the store");
        Ok(())
    }

    #[tokio::test]
    async fn contains_data_probes_without_populating() -> anyhow::Result<()> {
        let shared = SharedFoyerCache::new(FoyerCacheConfig::test_config("contains_probe")).await?;
        let path = Path::from("tbl/date=2026-01-02/part.parquet");
        assert!(!shared.contains_data(path.as_ref()), "probe is false before insert");
        shared.cache.insert(path.to_string(), CacheValue::new(b"abc".to_vec(), meta_for(&path, 3)));
        assert!(shared.contains_data(path.as_ref()));
        assert!(!shared.contains_data("tbl/date=2026-01-02/other.parquet"));
        shared.shutdown_by(tokio::time::Instant::now() + Duration::from_secs(5)).await?;
        Ok(())
    }

    // Only files missed by the write-capture path may cost a fetch.
    #[tokio::test]
    async fn warm_full_if_absent_fetches_only_the_uncaptured_files() -> anyhow::Result<()> {
        let mem = Arc::new(InMemory::new());
        let (counting, _heads, gets) = counting_store(&mem, Duration::ZERO);
        let (shared, cache, _dir) = shared_with("confirm_cached", counting, |_| {}).await?;

        let captured = Path::from("tbl/date=2026-01-02/captured.parquet");
        let skipped = Path::from("tbl/date=2026-01-02/skipped.parquet");
        cache.put(&captured, PutPayload::from_static(b"captured")).await?; // write-capture path
        mem.put(&skipped, PutPayload::from_static(b"skipped")).await?; // capture was skipped (over cap)

        assert!(!warm_full_if_absent(&cache, &shared, &captured, captured.as_ref()).await, "the captured file costs a probe, not a GET");
        assert!(warm_full_if_absent(&cache, &shared, &skipped, skipped.as_ref()).await, "only the uncaptured file is fetched");
        assert_eq!(gets.load(Ordering::Relaxed), 1);
        assert!(shared.contains_data(skipped.as_ref()), "the gap is cached before the caller drains");

        assert!(!warm_full_if_absent(&cache, &shared, &captured, captured.as_ref()).await);
        assert!(!warm_full_if_absent(&cache, &shared, &skipped, skipped.as_ref()).await);
        assert_eq!(gets.load(Ordering::Relaxed), 1);

        cache.shutdown().await?;
        Ok(())
    }
}

// ===== snapshot_cache =====
// Local persistence of Delta table snapshots so a restart replays only commits
// made since. Any failure falls back to a full S3 load.
//
// The previous JSON cache stays readable during upgrade and rollback.
// CBOR stores the Arrow IPC payload as bytes, avoiding a number per byte.

use std::{
    fs,
    io::{BufRead, BufReader, BufWriter},
};

use deltalake::table::state::DeltaTableState;

/// Bump on incompatible layout changes; old files then miss and fall back to a full load.
const FORMAT_VERSION: u32 = 2;

/// Snapshot files untouched this long belong to dropped or long-idle tables
/// (active ones rewrite theirs every flush).
pub const SNAPSHOT_MAX_AGE: Duration = Duration::from_secs(7 * 24 * 3600);

/// FROZEN HASH: this names a FILE on disk, so changing the hasher orphans every
/// existing snapshot sidecar.
fn path_for(dir: &std::path::Path, table_url: &str, format: &str) -> PathBuf {
    use std::hash::{DefaultHasher, Hash, Hasher};
    let mut h = DefaultHasher::new();
    table_url.hash(&mut h);
    dir.join(format!("{:016x}.{format}.zst", h.finish()))
}

/// Best-effort atomic persist (tmp + rename); failures are logged, never propagated.
pub fn store_snapshot(dir: &std::path::Path, table_url: &str, state: &DeltaTableState) {
    let path = path_for(dir, table_url, "cbor");
    let write = || -> anyhow::Result<()> {
        fs::create_dir_all(dir)?;
        let mut tmp = tempfile::NamedTempFile::new_in(dir)?;
        let mut enc = zstd::Encoder::new(tmp.as_file_mut(), 3)?;
        enc.include_checksum(true)?;
        let mut writer = BufWriter::new(enc);
        ciborium::into_writer(&(FORMAT_VERSION, table_url, state), &mut writer)?;
        writer.into_inner().map_err(std::io::IntoInnerError::into_error)?.finish()?.sync_all()?;
        tmp.persist(&path)?;
        Ok(())
    };
    match write() {
        Ok(()) => debug!("Persisted delta snapshot for {table_url} to {path:?}"),
        Err(e) => warn!("Failed to persist delta snapshot for {table_url}: {e}"),
    }
}

/// Load a previously persisted snapshot. Any failure (missing, corrupt,
/// incompatible, or a table-url mismatch) returns `None`; the caller must then
/// perform a full load.
pub fn load_snapshot(dir: &std::path::Path, table_url: &str) -> Option<DeltaTableState> {
    [("cbor", FORMAT_VERSION), ("json", 1)].into_iter().find_map(|(format, expected)| {
        let path = path_for(dir, table_url, format);
        let file = fs::File::open(&path).ok()?;
        let read = || -> anyhow::Result<(u32, String, DeltaTableState)> {
            let mut reader = BufReader::new(zstd::Decoder::new(file)?);
            if expected == 1 {
                return Ok(serde_json::from_reader(reader)?);
            }
            let saved = ciborium::from_reader(&mut reader)?;
            anyhow::ensure!(reader.fill_buf()?.is_empty(), "trailing data after snapshot");
            Ok(saved)
        };
        match read() {
            Ok((version, url, state)) if version == expected && url == table_url => {
                debug!("Restored delta snapshot for {table_url} at version {}", state.version());
                Some(state)
            }
            Ok((version, url, _)) => {
                debug!("Ignoring delta snapshot {path:?}: version {version} / url {url} does not match {expected} / {table_url}");
                None
            }
            Err(e) => {
                warn!("Discarding unreadable delta snapshot {path:?}: {e}");
                let _ = fs::remove_file(&path);
                None
            }
        }
    })
}

/// Remove snapshot files not refreshed within `max_age`. Best-effort.
pub fn prune_stale(dir: &std::path::Path, max_age: Duration) {
    fs::read_dir(dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|e| e.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|age| age > max_age))
        .for_each(|e| {
            debug!("Pruning stale delta snapshot {:?}", e.path());
            let _ = fs::remove_file(e.path());
        });
}

#[cfg(test)]
mod snapshot_cache_tests {
    use std::{collections::HashMap, sync::Arc};

    use deltalake::{DeltaTable, DeltaTableBuilder};
    use object_store::memory::InMemory;
    use url::Url;

    use super::*;
    use crate::schema::get_default_schema;

    fn mem_store(name: &str) -> anyhow::Result<(Arc<InMemory>, Url)> {
        Ok((Arc::new(InMemory::new()), Url::parse(&format!("memory:///{name}"))?))
    }

    fn builder(mem: &Arc<InMemory>, url: &Url) -> anyhow::Result<DeltaTableBuilder> {
        Ok(DeltaTableBuilder::from_url(url.clone())?.with_storage_backend(mem.clone(), url.clone()))
    }

    async fn create_table(mem: &Arc<InMemory>, url: &Url) -> anyhow::Result<DeltaTable> {
        Ok(builder(mem, url)?.build()?.create().with_columns(get_default_schema().columns().unwrap_or_default()).await?)
    }

    /// Exercises the same `CommitBuilder` post-commit hook the flush path uses.
    async fn commit_property(table: DeltaTable) -> anyhow::Result<DeltaTable> {
        Ok(table.set_tbl_properties().with_properties(HashMap::from([("delta.checkpointInterval".to_string(), "50".to_string())])).await?)
    }

    fn materialized(table: &DeltaTable) -> bool {
        table.state.as_ref().unwrap().has_materialized_files()
    }

    /// A commit must preserve the materialized file list, and
    /// `ensure_materialized_files` must restore it after a full load.
    #[tokio::test(flavor = "multi_thread")]
    async fn full_load_materialization() -> anyhow::Result<()> {
        let (mem, url) = mem_store("full_load")?;
        let table = create_table(&mem, &url).await?;
        assert!(materialized(&table), "freshly created table is materialized");

        let table = commit_property(table).await?;
        assert_eq!(table.version(), Some(1));
        assert!(materialized(&table), "post-commit state must stay materialized; if false, every flush full-scans");

        let mut loaded = builder(&mem, &url)?.load().await?;
        let materialized_on_load = materialized(&loaded);
        let log_store = loaded.log_store();
        loaded.state.as_mut().unwrap().ensure_materialized_files(log_store.as_ref()).await?;
        assert!(materialized(&loaded), "ensure_materialized_files must materialize after a full load");
        eprintln!("FULL_LOAD_MATERIALIZED_ON_LOAD={materialized_on_load}");
        Ok(())
    }

    #[tokio::test]
    async fn snapshot_upgrade_preserves_the_legacy_seed_for_rollback() -> anyhow::Result<()> {
        let (mem, url) = mem_store("snap_upgrade")?;
        let table = create_table(&mem, &url).await?;
        let dir = tempfile::tempdir()?;
        let legacy = path_for(dir.path(), url.as_str(), "json");
        let seed = zstd::encode_all(serde_json::to_vec(&(1, url.as_str(), table.snapshot()?))?.as_slice(), 3)?;
        fs::write(&legacy, &seed)?;
        let version = || load_snapshot(dir.path(), url.as_str()).map(|s| s.version());
        assert_eq!(version(), Some(0));

        let table = commit_property(table).await?;
        store_snapshot(dir.path(), url.as_str(), table.snapshot()?);
        assert_eq!(version(), Some(1));
        assert!(fs::read(legacy)? == seed, "a rollback must still be able to open the legacy snapshot");

        let current = path_for(dir.path(), url.as_str(), "cbor");
        let mut data = fs::read(&current)?;
        let mut trailing = data.clone();
        trailing.extend(zstd::encode_all(&b"extra"[..], 3)?);
        *data.last_mut().unwrap() ^= 1;
        for invalid in [trailing, data] {
            fs::write(&current, invalid)?;
            assert_eq!(version(), Some(0));
            assert!(!current.exists());
        }
        Ok(())
    }

    /// The boot path: restore at version V, replay commits > V.
    #[tokio::test(flavor = "multi_thread")]
    async fn snapshot_roundtrip_and_incremental_catchup() -> anyhow::Result<()> {
        let (mem, url) = mem_store("snap_tbl")?;
        let table = create_table(&mem, &url).await?;
        assert_eq!(table.version(), Some(0));

        let dir = tempfile::tempdir()?;
        store_snapshot(dir.path(), url.as_str(), table.state.as_ref().unwrap());

        // External commit after the persist — restore must catch up to it.
        commit_property(table).await?;

        let state = load_snapshot(dir.path(), url.as_str()).expect("persisted snapshot loads");
        assert_eq!(state.version(), 0);
        let mut restored = builder(&mem, &url)?.build()?;
        restored.state = Some(state);
        restored.update_state().await?;
        assert_eq!(restored.version(), Some(1), "restored snapshot must incrementally reach the latest commit");

        assert!(materialized(&restored), "restored snapshot must come back materialized");
        let log_store = restored.log_store();
        restored.state.as_mut().unwrap().ensure_materialized_files(log_store.as_ref()).await?;
        restored.update_state().await?;
        assert!(materialized(&restored), "materialization must survive update (stays incremental)");
        restored.state.as_mut().unwrap().rematerialize_files(log_store.as_ref()).await?;
        assert!(materialized(&restored), "rematerialize_files keeps the file list materialized");

        // A wrong table url must miss, not mis-restore.
        assert!(load_snapshot(dir.path(), "memory:///other_tbl").is_none());

        let path = path_for(dir.path(), url.as_str(), "cbor");
        let file = fs::OpenOptions::new().write(true).open(&path)?;
        file.set_len(file.metadata()?.len() / 2)?;
        assert!(load_snapshot(dir.path(), url.as_str()).is_none());
        assert!(!path.exists(), "a truncated cache must not poison the next recovery");
        Ok(())
    }
}

// ===== certification_store =====
// Best-effort durable record of sweep certifications, so the read-side dedup
// skip survives a restart. Loaded entries face the same fingerprint check as
// in-memory ones, so a stale record can only cost a skip, never grant a wrong one.

use std::io::ErrorKind;

/// Newest-first cap on what is written; the oldest entries are dropped.
pub const PERSIST_CAP: usize = 20_000;

/// Only evidence produced with position-correct deletion-vector scans is reusable.
/// Missing or unknown generations must be rebuilt, never promoted to a proof.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DedupProofVersion {
    PhysicalVisibilityV2,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StoredCertification {
    pub proof_version: DedupProofVersion,
    pub project_id: String,
    pub table_name: String,
    pub date: String,
    /// `partition_file_fp` over the file set the certifying pass proved clean.
    pub fp: u64,
    /// Wall-clock ms since the epoch — not a monotonic instant, because it must
    /// survive the process.
    pub granted_unix_ms: u64,
    /// Exact file visibility proved clean. Path-only records cannot restore this proof.
    pub files: crate::read::CountFiles,
    /// When true the certification only vouches for the files it names, never
    /// the WHOLE partition. Slice-derived certifications are stale by
    /// construction: they proved one time window, not a day.
    #[serde(default)]
    pub stale: bool,
}

/// Wall-clock ms since the epoch.
pub fn now_unix_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// How long ago `granted_unix_ms` was, or `None` if it is in the future.
pub fn age_since(granted_unix_ms: u64) -> Option<Duration> {
    now_unix_ms().checked_sub(granted_unix_ms).map(Duration::from_millis)
}

// ===== dirty_bin_queue =====
// Best-effort durable metadata for sealed-bin dedup scheduling.

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct DirtyBin {
    pub project_id: String,
    pub table_name: String,
    pub date: String,
    pub bin: i64,
    /// The bin width `bin` was computed at. Per record, so a sidecar written
    /// across a width change still reads correctly.
    #[serde(default = "default_bin_minutes")]
    pub width_minutes: i64,
}

fn default_bin_minutes() -> i64 {
    crate::database::DEFAULT_BIN_MINUTES
}

/// Every bin at `to_micros` that overlaps bin `bin` of width `from_micros`.
/// Must over-approximate: a spurious dirty bin costs one probe, a missed one
/// leaves duplicates in place forever.
pub fn remap_bin(bin: i64, from_micros: i64, to_micros: i64) -> std::ops::RangeInclusive<i64> {
    if from_micros == to_micros {
        return bin..=bin;
    }
    let lo = bin.saturating_mul(from_micros);
    let hi = lo.saturating_add(from_micros - 1);
    lo.div_euclid(to_micros)..=hi.div_euclid(to_micros)
}

/// Load a best-effort sidecar file from the WAL meta dir. A missing, unreadable
/// or corrupt file degrades to empty rather than failing a boot.
pub fn load_sidecar<T: serde::de::DeserializeOwned>(data_dir: &std::path::Path, (file, what): (&str, &str)) -> Vec<T> {
    let path = crate::write::wal::meta_path(data_dir, file);
    match fs::read(&path).map(|data| serde_json::from_slice(&data)) {
        Ok(Ok(items)) => items,
        Ok(Err(error)) => {
            warn!(?path, %error, "discarding unreadable {what}");
            Vec::new()
        }
        Err(error) if error.kind() == ErrorKind::NotFound => Vec::new(),
        Err(error) => {
            warn!(?path, %error, "failed to load {what}");
            Vec::new()
        }
    }
}

/// Returns whether the write landed. Deliberately not `#[must_use]` — hint
/// stores may ignore it, but a store whose contents are an AUTHORITY must check it.
pub fn store_sidecar<T: Serialize>(data_dir: &std::path::Path, (file, what): (&str, &str), items: &[T]) -> bool {
    use std::io::Write;
    let path = crate::write::wal::meta_path(data_dir, file);
    // The SERIALIZE must be inside the blocking wrap too — it can be a multi-MB
    // `to_vec` and must not run on a worker thread.
    let result = crate::support::without_blocking_the_worker(|| {
        path.parent()
            .map_or(Ok(()), fs::create_dir_all)
            .and_then(|()| serde_json::to_vec(items).map_err(std::io::Error::other))
            .and_then(|bytes| crate::write::wal::write_atomic_with(&path, false, |f| f.write_all(&bytes)))
    });
    result.inspect_err(|error| warn!(%error, "failed to persist {what}")).is_ok()
}

/// Sidecar file names, paired with the label their warnings use.
pub const CERTIFICATIONS: (&str, &str) = ("dedup_certifications.json", "certification store");
pub const SLICE_COVERAGE: (&str, &str) = ("dedup_slice_coverage.json", "slice coverage store");
pub const UNTAGGED_CELLS: (&str, &str) = ("rollup_untagged_cells.json", "untagged tier cell store");
/// `Database::lossy_refusals` as `(path, (dv cardinality, strikes, parked until µs))`.
pub const LOSSY_PARKS: (&str, &str) = ("lossy_rewrite_parks.json", "lossy rewrite park store");

/// A `(source, project, tier table, date)` partition holding tier files with no
/// identity tags, persisted so the repair damage rank survives a restart.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StoredUntaggedCell {
    pub source: String,
    pub project_id: String,
    pub table_name: String,
    pub date: String,
}

/// One partition's accumulated clean-slice intervals, persisted write-through.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StoredSliceCoverage {
    pub proof_version: DedupProofVersion,
    pub project_id: String,
    pub table_name: String,
    pub date: String,
    pub fp: u64,
    pub intervals: Vec<(i64, i64)>,
    /// Exact file visibility proved clean. Missing evidence must not become an empty map.
    pub files: crate::read::CountFiles,
}
pub const DIRTY_BINS: (&str, &str) = ("dedup_dirty_bins.json", "dirty-bin queue");

pub const ROLLUP_COVERAGE: (&str, &str) = ("rollup_coverage_ledger.json", "rollup coverage ledger");

/// Rollup slice witnesses carried across row-dropping rewrites, keyed by the slice's build
/// identity. Recovery reads the tier files' tags, which keep the pre-rewrite counts.
pub const ROLLUP_CARRIED_WITNESSES: (&str, &str) = ("rollup_carried_witnesses.json", "carried rollup witness store");

/// One carried witness: the slice `(project, source, tier, start, end)` built as
/// `(generation, source_fp)` now proves `source_rows` / `source_rows_below`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct StoredCarriedWitness {
    pub slice: (String, String, String, i64, i64),
    pub build: (String, u64),
    pub source_rows: Option<u64>,
    pub source_rows_below: Option<u64>,
}

/// One slice of a rollup tier, and what it was built FROM. The same facts also
/// live in Delta metadata tags on each parquet file (`TAG_SLICE_START` etc.).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct CoverageEntry {
    pub start_micros: i64,
    /// EXCLUSIVE, like `TimeSlice`, and unlike a file statistic's `hi`.
    pub end_micros: i64,
    pub generation: String,
    pub source_fingerprint: u64,
    /// The witness that this slice is not stale: the source partition's PHYSICAL
    /// `num_records` sum at build time. Must stay the same computation the read
    /// path re-derives. `None` means unverifiable, never fresh.
    pub source_rows: Option<i64>,
    /// The tier files that SERVE this range.
    #[serde(default)]
    pub files: Vec<String>,
    /// The measure columns these files actually MATERIALIZED. `None` means
    /// unproven, not "no measures".
    #[serde(default)]
    pub measures: Option<Vec<String>>,
}

/// `(source, project_id, tier table, date)` — the partition a coverage entry
/// belongs to, and the unit retirement and repair work in.
pub type CoverageCell = (String, String, String, String);

/// Where rollup coverage is recorded and read. Callers must not reach past this
/// trait to `JsonCoverageLedger`.
///
/// **Ordering is the safety property.** The Delta commit and the ledger write
/// are not one transaction: call `record` only AFTER the commit lands, never
/// before. An understating ledger costs a rebuild; an overstating one returns
/// wrong query results.
pub trait CoverageLedger: Send + Sync {
    fn coverage(&self, cell: &CoverageCell) -> Vec<CoverageEntry>;
    /// Record a slice that is ALREADY COMMITTED. See the ordering note above.
    fn record(&self, cell: &CoverageCell, entry: CoverageEntry);
    /// Replace a cell's coverage wholesale with what a replay just proved.
    /// `record` is append-only and coverage is not: without replacement the
    /// ledger keeps serving ranges whose files are gone.
    fn replace(&self, cell: &CoverageCell, entries: Vec<CoverageEntry>);
    /// Apply a whole tier's worth of replacements as ONE durable write —
    /// `replace` persists the entire ledger, so per-cell calls cost O(cells^2)
    /// serialization. An empty entry list retires that cell, same as `replace`.
    fn replace_many(&self, cells: Vec<(CoverageCell, Vec<CoverageEntry>)>) {
        for (cell, entries) in cells {
            self.replace(&cell, entries);
        }
    }
    /// Drop a cell entirely.
    fn retire(&self, cell: &CoverageCell);
    fn cells(&self) -> Vec<CoverageCell>;
}

/// Merge touching or overlapping entries with identical generation, source evidence, and measures.
/// Whole-partition row witnesses remain unchanged when their ranges merge.
pub fn merge_coverage(mut entries: Vec<CoverageEntry>) -> Vec<CoverageEntry> {
    entries.sort_by(|a, b| (&a.generation, a.start_micros).cmp(&(&b.generation, b.start_micros)));
    entries.into_iter().fold(Vec::new(), |mut merged: Vec<CoverageEntry>, entry| {
        match merged.last_mut() {
            Some(last)
                if last.generation == entry.generation
                    && last.source_fingerprint == entry.source_fingerprint
                    && last.source_rows == entry.source_rows
                    && last.measures == entry.measures
                    && entry.start_micros <= last.end_micros =>
            {
                last.end_micros = last.end_micros.max(entry.end_micros);
                // Union, not replace: a merged range is served by every file that
                // served any part of it.
                last.files.extend(entry.files);
                last.files.sort_unstable();
                last.files.dedup();
            }
            _ => merged.push(entry),
        }
        merged
    })
}

/// One `(cell -> entries)` row as persisted. Flat because a tuple key is not a
/// valid JSON object key.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct StoredCoverage {
    pub source: String,
    pub project_id: String,
    pub table_name: String,
    pub date: String,
    pub entries: Vec<CoverageEntry>,
}

// Nest the payload so older readers also reject the changed witness semantics.
// Incompatible caches recover from Delta tags, not guessed source row counts.
#[derive(Debug, Deserialize, Serialize)]
#[serde(tag = "version", content = "coverage")]
enum VersionedStoredCoverage {
    #[serde(rename = "1")]
    V1(StoredCoverage),
}

/// `CoverageLedger` backed by an in-memory map written through to a JSON
/// sidecar on every mutation (never only on shutdown).
#[derive(Debug)]
pub struct JsonCoverageLedger {
    data_dir: PathBuf,
    cells: DashMap<CoverageCell, Vec<CoverageEntry>>,
}

impl JsonCoverageLedger {
    pub fn load(data_dir: impl Into<PathBuf>) -> Self {
        let data_dir = data_dir.into();
        let cells = load_sidecar::<VersionedStoredCoverage>(&data_dir, ROLLUP_COVERAGE)
            .into_iter()
            .map(|VersionedStoredCoverage::V1(row)| ((row.source, row.project_id, row.table_name, row.date), row.entries))
            .collect();
        Self { data_dir, cells }
    }

    /// A failed write is not fatal (the Delta tags remain the authority) but it
    /// must be counted: a ledger that silently stopped persisting reads exactly
    /// like one with nothing to say.
    fn persist(&self) {
        let rows: Vec<_> = self
            .cells
            .iter()
            .map(|cell| {
                let (source, project_id, table_name, date) = cell.key().clone();
                VersionedStoredCoverage::V1(StoredCoverage { source, project_id, table_name, date, entries: cell.value().clone() })
            })
            .collect();
        if !store_sidecar(&self.data_dir, ROLLUP_COVERAGE, &rows) {
            crate::observability::maintenance_stats().coverage_ledger_persist_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    /// The covered ranges for one `(source, tier table)`, keyed by project.
    /// Ranges come back MERGED — coarser than the per-slice map, same covered set.
    pub fn routing_view(&self, source: &str, table_name: &str) -> std::collections::HashMap<String, Vec<CoverageEntry>> {
        self.cells
            .iter()
            .filter(|cell| cell.key().0 == source && cell.key().2 == table_name)
            .map(|cell| (cell.key().1.clone(), cell.value().clone()))
            .into_group_map()
            .into_iter()
            .map(|(project, entries)| (project, merge_coverage(entries.into_iter().flatten().collect())))
            .collect()
    }

    /// Drop the cells `is_stale` selects, returning how many went.
    pub fn retire_where(&self, is_stale: impl Fn(&CoverageCell) -> bool) -> usize {
        let stale: Vec<CoverageCell> = self.cells.iter().filter(|e| is_stale(e.key())).map(|e| e.key().clone()).collect();
        for cell in &stale {
            self.cells.remove(cell);
        }
        if !stale.is_empty() {
            self.persist();
        }
        stale.len()
    }

    /// Empty entries mean retirement. Returns true when a persist is owed.
    fn apply(&self, cell: CoverageCell, entries: Vec<CoverageEntry>) -> bool {
        if entries.is_empty() {
            return self.cells.remove(&cell).is_some();
        }
        self.cells.insert(cell, merge_coverage(entries));
        true
    }
}

impl CoverageLedger for JsonCoverageLedger {
    fn coverage(&self, cell: &CoverageCell) -> Vec<CoverageEntry> {
        self.cells.get(cell).map(|entries| entries.clone()).unwrap_or_default()
    }

    fn record(&self, cell: &CoverageCell, entry: CoverageEntry) {
        {
            // Scoped so the map guard is released before `persist` iterates the map.
            let mut entries = self.cells.entry(cell.clone()).or_default();
            entries.push(entry);
            *entries = merge_coverage(std::mem::take(&mut *entries));
        }
        self.persist();
    }

    fn replace(&self, cell: &CoverageCell, entries: Vec<CoverageEntry>) {
        if self.apply(cell.clone(), entries) {
            self.persist();
        }
    }

    fn replace_many(&self, cells: Vec<(CoverageCell, Vec<CoverageEntry>)>) {
        if cells.is_empty() {
            return;
        }
        cells.into_iter().for_each(|(cell, entries)| {
            self.apply(cell, entries);
        });
        self.persist();
    }

    fn retire(&self, cell: &CoverageCell) {
        self.replace(cell, Vec::new());
    }

    fn cells(&self) -> Vec<CoverageCell> {
        self.cells.iter().map(|entry| entry.key().clone()).collect()
    }
}

#[cfg(test)]
mod bin_remap_tests {
    use super::*;

    const MIN: i64 = 60 * 1_000_000;

    /// Re-keying the dirty-bin queue across a width change must never LOSE a
    /// dirty bin: the new bins must fully cover the old bin's time span.
    #[test_case::test_case(7, 10, 60, 1..=1; "widen 10->60: six old bins collapse onto one")]
    #[test_case::test_case(6, 10, 60, 1..=1; "widen: the first bin of the hour")]
    #[test_case::test_case(5, 10, 60, 0..=0; "widen: the last bin of hour zero")]
    #[test_case::test_case(1, 60, 10, 6..=11; "narrow 60->10: one old bin fans out to six")]
    #[test_case::test_case(2, 10, 45, 0..=0; "non-multiple, contained")]
    #[test_case::test_case(4, 10, 45, 0..=1; "non-multiple, straddling a boundary")]
    #[test_case::test_case(3, 10, 10, 3..=3; "same width is the identity")]
    #[test_case::test_case(-1, 10, 60, -1..=-1; "negative bins (pre-epoch) stay contained")]
    fn remap_bin_covers_the_old_span(bin: i64, from_min: i64, to_min: i64, expect: std::ops::RangeInclusive<i64>) {
        let (from, to) = (from_min * MIN, to_min * MIN);
        let got = remap_bin(bin, from, to);
        assert_eq!(got, expect, "bin {bin} at {from_min}min -> {to_min}min");
        // The coverage property, asserted independently of the expected values.
        let (lo, hi) = (bin * from, (bin + 1) * from - 1);
        assert!(*got.start() * to <= lo, "first new bin must start at or before the old bin");
        assert!((*got.end() + 1) * to > hi, "last new bin must end at or after the old bin");
    }
}

#[cfg(test)]
mod coverage_ledger_tests {
    use super::*;

    fn entry(start: i64, end: i64, generation: &str, rows: Option<i64>) -> CoverageEntry {
        CoverageEntry {
            start_micros: start,
            end_micros: end,
            generation: generation.to_owned(),
            source_fingerprint: 7,
            source_rows: rows,
            files: vec![format!("{start}-{end}.parquet")],
            measures: None,
        }
    }

    fn cell() -> CoverageCell {
        ("otel_logs_and_spans".to_owned(), "p".to_owned(), "tier".to_owned(), "2026-08-24".to_owned())
    }

    /// A fresh on-disk ledger; the `TempDir` must be held for the test's lifetime.
    fn ledger() -> (tempfile::TempDir, JsonCoverageLedger) {
        let dir = tempfile::tempdir().expect("temp dir");
        let ledger = JsonCoverageLedger::load(dir.path());
        (dir, ledger)
    }

    /// Merging `(0,10,"g1",Some(3))` with a second slice, summarised as
    /// `(start, end, rows, file count)` per surviving range.
    #[test_case::test_case("g1", Some(3), 7, None => vec![(0, 20, Some(3), 2)] ; "equal whole-partition witnesses are not added")]
    #[test_case::test_case("g1", Some(4), 7, None => vec![(0, 10, Some(3), 1), (10, 20, Some(4), 1)] ; "different source witnesses retain separate proofs")]
    #[test_case::test_case("g2", Some(4), 7, None => vec![(0, 10, Some(3), 1), (10, 20, Some(4), 1)] ; "different generations never merge")]
    #[test_case::test_case("g1", None, 7, None => vec![(0, 10, Some(3), 1), (10, 20, None, 1)] ; "unknown coverage does not erase a neighboring proof")]
    #[test_case::test_case("g1", Some(3), 8, None => vec![(0, 10, Some(3), 1), (10, 20, Some(3), 1)] ; "different fingerprints retain separate proofs")]
    #[test_case::test_case("g1", Some(3), 7, Some("count") => vec![(0, 10, Some(3), 1), (10, 20, Some(3), 1)] ; "different measure evidence retains separate proofs")]
    fn merge_coverage_joins_only_what_one_generation_proved(
        generation: &str, rows: Option<i64>, fingerprint: u64, measure: Option<&str>,
    ) -> Vec<(i64, i64, Option<i64>, usize)> {
        let next = CoverageEntry { source_fingerprint: fingerprint, measures: measure.map(|name| vec![name.to_owned()]), ..entry(10, 20, generation, rows) };
        merge_coverage(vec![entry(0, 10, "g1", Some(3)), next]).into_iter().map(|e| (e.start_micros, e.end_micros, e.source_rows, e.files.len())).collect()
    }

    /// One cell's whole life: record → restart → supersede → retire.
    #[test_case::test_case(true ; "old readers reject corrected witness semantics")]
    #[test_case::test_case(false ; "old summed witnesses require metadata replay")]
    fn a_cells_coverage_is_written_through_superseded_then_retired(old_reader: bool) {
        let (dir, ledger) = ledger();
        ledger.record(&cell(), entry(0, 10, "g1", Some(5)));

        // Write-through, not on shutdown.
        let reloaded = JsonCoverageLedger::load(dir.path());
        assert_eq!(reloaded.coverage(&cell()), vec![entry(0, 10, "g1", Some(5))], "a recorded slice is on disk before the process ends");

        if old_reader {
            assert!(load_sidecar::<StoredCoverage>(dir.path(), ROLLUP_COVERAGE).is_empty(), "rollback must not reinterpret corrected witnesses");
        } else {
            let (source, project_id, table_name, date) = cell();
            let legacy = StoredCoverage { source, project_id, table_name, date, entries: vec![entry(0, 20, "g1", Some(10))] };
            assert!(store_sidecar(dir.path(), ROLLUP_COVERAGE, &[legacy]));
            assert!(JsonCoverageLedger::load(dir.path()).cells().is_empty(), "unversioned summed witnesses cannot seed routing");
        }

        ledger.record(&cell(), entry(20, 30, "g1", Some(5)));
        assert_eq!(ledger.coverage(&cell()).len(), 2, "two disjoint ranges are two entries");
        ledger.replace(&cell(), vec![entry(0, 10, "g2", Some(9))]);
        assert_eq!(ledger.coverage(&cell()), vec![entry(0, 10, "g2", Some(9))], "what the replay proved is ALL the cell holds");
        assert_eq!(JsonCoverageLedger::load(dir.path()).coverage(&cell()).len(), 1, "and the replacement is durable");

        ledger.replace(&cell(), Vec::new());
        assert!(ledger.cells().is_empty(), "the cell is gone, not empty");
    }

    /// `replace` persists the WHOLE ledger, so a per-cell call in the recovery
    /// pass would be O(cells^2) serialization on the boot path.
    #[test]
    fn a_batch_replacement_is_one_durable_write() {
        let (dir, ledger) = ledger();
        let other = ("s".to_owned(), "q".to_owned(), "tier".to_owned(), "2026-08-24".to_owned());
        ledger.record(&cell(), entry(0, 10, "g1", Some(1)));
        ledger.record(&other, entry(0, 10, "g1", Some(1)));

        ledger.replace_many(vec![(cell(), vec![entry(20, 30, "g2", Some(4))]), (other.clone(), Vec::new())]);

        assert_eq!(ledger.coverage(&cell()), vec![entry(20, 30, "g2", Some(4))], "the replacement applied");
        assert!(ledger.coverage(&other).is_empty(), "an empty list retires the cell, same as replace");
        let reloaded = JsonCoverageLedger::load(dir.path());
        assert_eq!(reloaded.coverage(&cell()).len(), 1, "and the batch reached disk");
        assert!(reloaded.coverage(&other).is_empty(), "including the retirement");
    }

    /// A ledger that cannot write must count the loss while still serving from
    /// memory. `data_dir` is a FILE so directory creation fails on every platform;
    /// a permission bit would not, since CI may run as root.
    #[test]
    fn a_ledger_that_cannot_reach_disk_counts_the_loss() {
        let dir = tempfile::tempdir().expect("temp dir");
        let blocked = dir.path().join("not-a-directory");
        std::fs::write(&blocked, b"").expect("write file");
        let ledger = JsonCoverageLedger::load(&blocked);
        let before = crate::observability::maintenance_stats().coverage_ledger_persist_failures.load(std::sync::atomic::Ordering::Relaxed);

        ledger.record(&cell(), entry(0, 10, "g1", Some(5)));

        assert!(
            crate::observability::maintenance_stats().coverage_ledger_persist_failures.load(std::sync::atomic::Ordering::Relaxed) > before,
            "a failed persist must be visible in timefusion_stats, not only in a log line"
        );
        assert_eq!(ledger.coverage(&cell()).len(), 1, "and the in-memory ledger still answers — losing the write is not losing the coverage");
    }

    #[test]
    fn retiring_drops_only_dates_before_the_bound() {
        let (dir, ledger) = ledger();
        let old = ("s".to_owned(), "p".to_owned(), "tier".to_owned(), "2026-07-01".to_owned());
        ledger.record(&old, entry(0, 10, "g1", Some(1)));
        ledger.record(&cell(), entry(0, 10, "g1", Some(1)));

        assert_eq!(ledger.retire_where(|cell| cell.3.as_str() < "2026-08-01"), 1, "only the July cell is past retention");
        assert!(ledger.coverage(&old).is_empty(), "the retired cell is gone");
        assert_eq!(ledger.coverage(&cell()).len(), 1, "the in-retention cell is untouched");
        assert!(JsonCoverageLedger::load(dir.path()).coverage(&old).is_empty(), "retirement is durable, not in-memory only");
    }
}

#[cfg(test)]
mod dedup_proof_version_tests {
    use super::{StoredCertification, StoredSliceCoverage};

    /// Returns whether the proof is still usable; both stored shapes must agree.
    #[test_case::test_case(None, false => false ; "a legacy proof carrying no version must be rebuilt")]
    #[test_case::test_case(Some("physical_row_order_v1"), false => false ; "path-only evidence cannot prove visibility")]
    #[test_case::test_case(Some("physical_visibility_v2"), true => true ; "the current proof version is accepted")]
    #[test_case::test_case(Some("physical_visibility_v2"), false => false ; "a version stamp cannot upgrade path-only evidence")]
    #[test_case::test_case(Some("unknown_future_version"), true => false ; "a version this build does not know must be rebuilt")]
    fn legacy_and_unknown_proofs_require_rebuilding(version: Option<&str>, visibility: bool) -> bool {
        let mut proof = serde_json::json!({
            "project_id": "p", "table_name": "otel", "date": "2026-08-14",
            "fp": 7, "granted_unix_ms": 1, "files": ["a.parquet"], "stale": false,
            "intervals": [[0, 10]]
        });
        if let Some(version) = version {
            proof["proof_version"] = version.into();
        }
        if visibility {
            proof["files"] = serde_json::json!({"a.parquet": null});
        }
        let certification = serde_json::from_value::<StoredCertification>(proof.clone()).is_ok();
        assert_eq!(serde_json::from_value::<StoredSliceCoverage>(proof).is_ok(), certification, "both stored shapes must accept or reject alike");
        certification
    }
}

use deltalake::datafusion::parquet::{
    arrow::{arrow_reader::ArrowReaderOptions, async_reader::AsyncFileReader},
    errors::{ParquetError, Result as ParquetResult},
    file::metadata::{ParquetMetaData, ParquetMetaDataReader},
};
use futures::{FutureExt, future::BoxFuture};

/// Parquet `AsyncFileReader` over an object of known size. Arrow 59.3 deprecated
/// `ParquetObjectReader` in favour of implementing the trait directly.
#[derive(Clone, Debug)]
pub struct ObjectStoreReader {
    store: Arc<dyn ObjectStore>,
    path: Path,
    file_size: u64,
}

impl ObjectStoreReader {
    pub fn new(store: Arc<dyn ObjectStore>, path: Path, file_size: u64) -> Self {
        Self { store, path, file_size }
    }
}

fn external(e: object_store::Error) -> ParquetError {
    ParquetError::External(Box::new(e))
}

impl AsyncFileReader for ObjectStoreReader {
    fn get_bytes(&mut self, range: Range<u64>) -> BoxFuture<'_, ParquetResult<Bytes>> {
        async move { ObjectStoreExt::get_range(self.store.as_ref(), &self.path, range).await.map_err(external) }.boxed()
    }

    fn get_byte_ranges(&mut self, ranges: Vec<Range<u64>>) -> BoxFuture<'_, ParquetResult<Vec<Bytes>>> {
        async move { self.store.get_ranges(&self.path, &ranges).await.map_err(external) }.boxed()
    }

    fn get_metadata<'a>(&'a mut self, options: Option<&'a ArrowReaderOptions>) -> BoxFuture<'a, ParquetResult<Arc<ParquetMetaData>>> {
        async move {
            let reader = ParquetMetaDataReader::new().with_metadata_options(options.map(|o| o.metadata_options().clone()));
            let reader = match options {
                Some(o) => reader.with_column_index_policy(o.column_index_policy()).with_offset_index_policy(o.offset_index_policy()),
                None => reader,
            };
            let file_size = self.file_size;
            Ok(Arc::new(reader.load_and_finish(self, file_size).await?))
        }
        .boxed()
    }
}
