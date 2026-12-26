//! Range-readable indexes: what a search must read, so it can be fetched by byte range
//! instead of installing the whole blob (Quickwit's hotcache).

use std::{
    collections::HashMap,
    io,
    ops::Range,
    path::{Path, PathBuf},
    sync::Arc,
};

use bytes::Bytes;
use itertools::Itertools;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tantivy::{
    Directory, HasLen,
    directory::{
        FileHandle, OwnedBytes, WatchCallback, WatchHandle, WritePtr,
        error::{DeleteError, OpenReadError, OpenWriteError},
    },
};

/// Every `(file, byte range)` a wrapped directory served, in order.
pub type ReadLog = Arc<Mutex<Vec<(PathBuf, Range<usize>)>>>;

/// Passes reads through to `inner`, logging each range read.
#[derive(Debug, Clone)]
pub struct RecordingDirectory<D> {
    inner: D,
    pub log: ReadLog,
}

impl<D> RecordingDirectory<D> {
    pub fn new(inner: D) -> Self {
        Self { inner, log: Default::default() }
    }
}

#[derive(Debug)]
struct RecordingHandle {
    path: PathBuf,
    inner: Arc<dyn FileHandle>,
    log: ReadLog,
}

impl HasLen for RecordingHandle {
    fn len(&self) -> usize {
        self.inner.len()
    }
}

#[async_trait::async_trait]
impl FileHandle for RecordingHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        self.log.lock().push((self.path.clone(), range.clone()));
        self.inner.read_bytes(range)
    }
}

impl<D: Directory + Clone> Directory for RecordingDirectory<D> {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        Ok(Arc::new(RecordingHandle { path: path.to_owned(), inner: self.inner.get_file_handle(path)?, log: self.log.clone() }))
    }
    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.inner.delete(path)
    }
    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        self.inner.exists(path)
    }
    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.inner.open_write(path)
    }
    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let bytes = self.inner.atomic_read(path)?;
        self.log.lock().push((path.to_owned(), 0..bytes.len()));
        Ok(bytes)
    }
    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.inner.atomic_write(path, data)
    }
    fn sync_directory(&self) -> io::Result<()> {
        self.inner.sync_directory()
    }
    fn acquire_lock(&self, lock: &tantivy::directory::Lock) -> Result<tantivy::directory::DirectoryLock, tantivy::directory::error::LockError> {
        self.inner.acquire_lock(lock)
    }
    fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.inner.watch(watch_callback)
    }
}

// A bundle is `[MAGIC][u32 table len][table json][hot bytes][zstd blocks…]`: every file cut
// into independently compressed `BUNDLE_BLOCK` blocks, so any byte range costs one ranged
// read, plus the bytes opening the index reads (the hotcache) stored raw up front, so one
// GET of the head opens it. A sequential reader streams it like the `tar.zst` it replaces.

const BUNDLE_MAGIC: &[u8; 4] = b"TFB1";
/// Uncompressed bytes per block; a search's postings ranges average ~90 KB.
pub const BUNDLE_BLOCK: usize = 64 << 10;

#[derive(Debug, Serialize, Deserialize)]
struct BundleFile {
    name: String,
    len: u64,
    /// Compressed size of each block, in order.
    blocks: Vec<u32>,
}

#[derive(Debug, Serialize, Deserialize)]
struct BundleTable {
    files: Vec<BundleFile>,
    /// `(file, start, len)` ranges stored raw after the table, in order.
    hot: Vec<(String, u64, u64)>,
}

pub fn is_bundle(head: &[u8]) -> bool {
    head.starts_with(BUNDLE_MAGIC)
}

/// Bytes before the first block: what one GET must fetch to open the bundle.
pub fn head_len(blob: &[u8]) -> anyhow::Result<u64> {
    let mut cursor = blob;
    let table = read_table(&mut cursor)?;
    Ok((blob.len() - cursor.len()) as u64 + table.hot.iter().map(|h| h.2).sum::<u64>())
}

type CachedBlock = Arc<Mutex<Option<Vec<u8>>>>;

/// Decompressed blocks shared by every open bundle, keyed `(bundle, file, block)`.
pub type BlockCache = Arc<Mutex<lru::LruCache<(u64, u32, u32), CachedBlock>>>;

pub fn block_cache(bytes: usize) -> BlockCache {
    Arc::new(Mutex::new(lru::LruCache::new(std::num::NonZeroUsize::new(bytes / BUNDLE_BLOCK).unwrap_or(std::num::NonZeroUsize::MIN))))
}

thread_local! { static PREFETCH: std::cell::Cell<bool> = const {std::cell::Cell::new(false)}; }
pub enum Warm {
    Miss,
    Exact,
    Reduced(Box<dyn tantivy::query::Query>),
}

/// Cold postings share a bounded pool outside the blocking threads driving each search.
/// Local postings can disprove a whole phrase or individual alternatives before reading positions.
pub fn warm(searcher: &tantivy::Searcher, query: &dyn tantivy::query::Query, fanout: usize, local_postings: bool) -> anyhow::Result<Warm> {
    use futures::{
        executor::{ThreadPool, block_on},
        stream::{self, TryStreamExt},
        task::SpawnExt,
    };
    use tantivy::{
        query::{BooleanQuery, EnableScoring, Occur, PhraseQuery, Query, TermQuery},
        schema::IndexRecordOption,
    };
    // Relax each phrase to its terms, retaining the Boolean structure.
    // Relaxing a negated clause could remove a real match.
    fn postings(q: &dyn Query) -> Option<Box<dyn Query>> {
        if q.is::<TermQuery>() {
            return Some(q.box_clone());
        }
        if let Some(phrase) = q.downcast_ref::<PhraseQuery>() {
            let terms = phrase.phrase_terms().into_iter().unique().map(|t| Box::new(TermQuery::new(t, IndexRecordOption::Basic)) as Box<dyn Query>);
            return Some(Box::new(BooleanQuery::intersection(terms.collect())));
        }
        let children = q.downcast_ref::<BooleanQuery>()?.clauses();
        if let [(Occur::Must | Occur::Should, only)] = children {
            return postings(&**only);
        }
        let mut clauses = Vec::with_capacity(children.len());
        for (occur, child) in children {
            (*occur != Occur::MustNot).then_some(())?;
            clauses.push((*occur, postings(&**child)?));
        }
        Some(Box::new(BooleanQuery::new(clauses)))
    }
    const LIMIT: usize = 128;
    static POOL: std::sync::LazyLock<io::Result<ThreadPool>> =
        std::sync::LazyLock::new(|| ThreadPool::builder().pool_size(LIMIT).name_prefix("tf-prefetch-").after_start(|_| PREFETCH.set(true)).create());
    let possible = |q: &dyn Query| -> anyhow::Result<bool> {
        let Some(required) = postings(q) else { return Ok(true) };
        let weight = required.weight(EnableScoring::disabled_from_searcher(searcher))?;
        let scorers = searcher.segment_readers().iter().map(|s| weight.scorer(s, 1.0));
        Ok(itertools::process_results(scorers, |mut docs| docs.any(|d| d.doc() != tantivy::TERMINATED))?)
    };
    let prefetch = |q: &dyn Query| {
        let mut terms = HashMap::<_, bool>::new();
        let mut count = 0;
        q.query_terms(&mut |term, positions| {
            count += 1;
            if terms.len() < LIMIT && (!local_postings || positions) {
                *terms.entry(term.clone()).or_default() |= positions;
            }
        });
        (terms, count)
    };
    let (mut terms, count) = prefetch(query);
    let mut warmed = Warm::Exact;
    if local_postings && count <= LIMIT && !terms.is_empty() {
        if let Some(q) = query.downcast_ref::<BooleanQuery>()
            && q.clauses().len() > 1
            && q.clauses().iter().all(|(occur, _)| *occur == Occur::Should)
        {
            let mut keep = Vec::new();
            for (_, child) in q.clauses() {
                if possible(&**child)? {
                    keep.push(child.box_clone());
                }
            }
            if keep.is_empty() {
                return Ok(Warm::Miss);
            }
            if keep.len() < q.clauses().len() {
                let reduced = BooleanQuery::union(keep);
                terms = prefetch(&reduced).0;
                warmed = Warm::Reduced(Box::new(reduced));
            }
        } else if !possible(query)? {
            return Ok(Warm::Miss);
        }
    }
    if terms.is_empty() {
        return Ok(warmed);
    }
    let Ok(pool) = &*POOL else { return Ok(warmed) };
    // Give each index a share of the pool so one large query cannot queue all its terms ahead of the others.
    let per_index = (LIMIT / fanout.max(1)).max(4);
    let work = searcher.segment_readers().iter().cartesian_product(&terms).take(LIMIT);
    block_on(stream::iter(work.map(Ok)).try_for_each_concurrent(per_index, |(segment, (term, &positions))| async move {
        let reader = segment.inverted_index(term.field()).map_err(io::Error::other)?;
        let term = term.clone();
        let option = if positions { IndexRecordOption::WithFreqsAndPositions } else { IndexRecordOption::Basic };
        pool.spawn_with_handle(async move {
            match reader.read_postings(&term, option) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => Ok(()),
                r => r.map(drop),
            }
        })
        .map_err(io::Error::other)?
        .await
    }))?;
    Ok(warmed)
}

/// The merged byte ranges that opening `dir` and creating a searcher read.
fn open_set(dir: &Path) -> anyhow::Result<Vec<(PathBuf, Range<usize>)>> {
    let recording = RecordingDirectory::new(tantivy::directory::MmapDirectory::open(dir)?);
    let log = recording.log.clone();
    drop(super::immutable_reader(&super::open_index_in(recording)?)?.searcher());
    let mut ranges = std::mem::take(&mut *log.lock());
    ranges.sort_by(|(a, x), (b, y)| (a, x.start).cmp(&(b, y.start)));
    Ok(ranges
        .into_iter()
        .coalesce(|(pa, a), (pb, b)| if pa == pb && b.start <= a.end { Ok((pa, a.start..a.end.max(b.end))) } else { Err(((pa, a), (pb, b))) })
        .collect())
}

pub fn pack_bundle(dir: &Path, level: i32) -> anyhow::Result<Bytes> {
    use std::{io::Read, os::unix::fs::FileExt};
    let hot = open_set(dir)?;
    let mut names: Vec<String> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok().filter(|e| e.file_type().is_ok_and(|t| t.is_file())).map(|e| e.file_name().to_string_lossy().into_owned()))
        .collect();
    names.sort();
    let (mut files, mut data, mut block) = (vec![], vec![], vec![0; BUNDLE_BLOCK]);
    let mut encoder = zstd::bulk::Compressor::new(level)?;
    let mut compressed = vec![0; zstd::zstd_safe::compress_bound(BUNDLE_BLOCK)];
    for name in names {
        let mut file = std::fs::File::open(dir.join(&name))?;
        let mut entry = BundleFile { name, len: file.metadata()?.len(), blocks: vec![] };
        for start in (0..entry.len).step_by(BUNDLE_BLOCK) {
            let chunk = &mut block[..BUNDLE_BLOCK.min((entry.len - start) as usize)];
            file.read_exact(chunk)?;
            let size = encoder.compress_to_buffer(chunk, &mut compressed[..])?;
            entry.blocks.push(u32::try_from(size)?);
            data.extend_from_slice(&compressed[..size]);
        }
        files.push(entry);
    }
    let mut hot_bytes = vec![];
    for (path, range) in &hot {
        let start = hot_bytes.len();
        hot_bytes.resize(start + range.len(), 0);
        std::fs::File::open(dir.join(path))?.read_exact_at(&mut hot_bytes[start..], range.start as u64)?;
    }
    let hot = hot.into_iter().map(|(path, r)| (path.to_string_lossy().into_owned(), r.start as u64, r.len() as u64)).collect();
    let table = serde_json::to_vec(&BundleTable { files, hot })?;
    let mut out = Vec::with_capacity(8 + table.len() + hot_bytes.len());
    out.extend_from_slice(BUNDLE_MAGIC);
    out.extend_from_slice(&u32::try_from(table.len())?.to_le_bytes());
    out.extend_from_slice(&table);
    out.extend_from_slice(&hot_bytes);
    // Shift the compressed payload in place instead of holding two full bundles.
    data.splice(..0, out);
    Ok(data.into())
}

fn read_table(r: &mut impl std::io::Read) -> anyhow::Result<BundleTable> {
    let mut head = [0; 8];
    r.read_exact(&mut head)?;
    anyhow::ensure!(is_bundle(&head), "not a bundle");
    let len = u64::from(u32::from_le_bytes(head[4..].try_into()?));
    let mut encoded = vec![];
    std::io::Read::read_to_end(&mut std::io::Read::take(r, len), &mut encoded)?;
    anyhow::ensure!(encoded.len() as u64 == len, "truncated bundle table");
    let table: BundleTable = serde_json::from_slice(&encoded)?;
    let bound = zstd::zstd_safe::compress_bound(BUNDLE_BLOCK);
    for file in &table.files {
        anyhow::ensure!(file.len.div_ceil(BUNDLE_BLOCK as u64) == file.blocks.len() as u64, "invalid bundle file length");
        anyhow::ensure!(file.blocks.iter().all(|&b| b > 0 && b as usize <= bound), "invalid compressed block length");
    }
    Ok(table)
}

/// Stream a bundle into `dest` as plain files; memory is one block.
/// Beside an install whose positions stayed in the bundle: the bundle head, and its blob path.
pub const HEAD_FILE: &str = "bundle.head";
pub const SOURCE_FILE: &str = "bundle.source";

/// Copies what it reads into `.1`.
struct Tee<'a, R>(&'a mut R, &'a mut Vec<u8>);

impl<R: std::io::Read> std::io::Read for Tee<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf)?;
        self.1.extend_from_slice(&buf[..n]);
        Ok(n)
    }
}

/// Does the index whose bundle `head` this is hold a positional gram field? Read from its own
/// `meta.json`, which opening reads and the head therefore holds; unreadable means no.
fn holds_positional_grams(head: Bytes) -> bool {
    let Ok(meta) = BundleDirectory::new(head.clone(), Arc::new(head)).and_then(|d| Ok(d.atomic_read(Path::new("meta.json"))?)) else { return false };
    serde_json::from_slice::<serde_json::Value>(&meta).is_ok_and(|m| {
        m["schema"]
            .as_array()
            .is_some_and(|fields| fields.iter().any(|f| f["options"]["indexing"]["tokenizer"].as_str().is_some_and(super::is_positional_tokenizer)))
    })
}

/// Unpack a bundle into `dest`. With `remote_positions`, an index holding positional grams
/// leaves its `.pos` files (most of such an index, read only by phrase queries) in the bundle
/// and saves its head as [`HEAD_FILE`], so [`LocalFirst`] can range-read them. Every other
/// index unpacks whole, so binaries without [`LocalFirst`] can still open it.
pub fn unpack_bundle(mut r: impl std::io::Read, dest: &Path, remote_positions: bool) -> anyhow::Result<()> {
    use std::io::Write;
    fn skip_exact(r: &mut impl std::io::Read, size: u64) -> io::Result<()> {
        if std::io::copy(&mut std::io::Read::take(r, size), &mut std::io::sink())? != size {
            return Err(io::Error::from(io::ErrorKind::UnexpectedEof));
        }
        Ok(())
    }
    let mut head = vec![];
    let table = {
        let mut tee = Tee(&mut r, &mut head);
        let table = read_table(&mut tee)?;
        skip_exact(&mut tee, table.hot.iter().map(|h| h.2).sum())?;
        table
    };
    let head = Bytes::from(head);
    let remote_positions = remote_positions && holds_positional_grams(head.clone());
    let mut buf = vec![];
    let mut decoder = zstd::bulk::Decompressor::new()?;
    let mut block = vec![0; BUNDLE_BLOCK];
    for file in &table.files {
        if remote_positions && file.name.ends_with(".pos") {
            skip_exact(&mut r, file.blocks.iter().map(|&b| u64::from(b)).sum())?;
            continue;
        }
        let mut out = std::io::BufWriter::new(std::fs::File::create(dest.join(&file.name))?);
        let mut left = usize::try_from(file.len)?;
        for &size in &file.blocks {
            buf.resize(size as usize, 0);
            r.read_exact(&mut buf)?;
            let n = decoder.decompress_to_buffer(&buf, &mut block[..])?;
            anyhow::ensure!(n == left.min(BUNDLE_BLOCK), "invalid bundle block length");
            out.write_all(&block[..n])?;
            left -= n;
        }
        out.flush()?;
    }
    if remote_positions {
        std::fs::write(dest.join(HEAD_FILE), head)?;
    }
    Ok(())
}

/// Where a bundle's bytes come from: the blob in memory, or ranged object-store reads.
pub trait BundleSource: Send + Sync + std::fmt::Debug + 'static {
    fn read(&self, range: Range<u64>) -> io::Result<Bytes>;
    /// `read` on behalf of `file`, the index file the range belongs to.
    fn read_file(&self, range: Range<u64>, _file: &Path) -> io::Result<Bytes> {
        self.read(range)
    }
}

impl BundleSource for Bytes {
    fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
        let range = usize::try_from(range.start).map_err(io::Error::other)?..usize::try_from(range.end).map_err(io::Error::other)?;
        (range.end <= self.len()).then(|| self.slice(range)).ok_or_else(|| io::Error::new(io::ErrorKind::UnexpectedEof, "bundle range past end"))
    }
}

#[derive(Debug)]
struct FileLayout {
    index: u32,
    len: usize,
    /// Absolute offsets of each block, plus the end of the last.
    blocks: Vec<u64>,
    /// File range -> offset of its raw bytes in `head`.
    hot: Vec<(Range<usize>, usize)>,
}

/// A read-only tantivy directory over a bundle: hot ranges from the head, the rest by
/// decompressing the covering blocks, fetched in one read.
#[derive(Debug, Clone)]
pub struct BundleDirectory {
    head: Bytes,
    files: Arc<HashMap<PathBuf, FileLayout>>,
    source: Arc<dyn BundleSource>,
    cache: Option<(u64, BlockCache)>,
}

impl BundleDirectory {
    /// `head` must hold at least the table and hot bytes; `source` serves the whole bundle.
    pub fn new(head: Bytes, source: Arc<dyn BundleSource>) -> anyhow::Result<Self> {
        let mut cursor = &head[..];
        let table = read_table(&mut cursor)?;
        let hot_start = head.len() - cursor.len();
        let data_start = hot_start as u64 + table.hot.iter().map(|h| h.2).sum::<u64>();
        anyhow::ensure!(head.len() as u64 >= data_start, "bundle head is truncated");
        let mut hot_at = hot_start;
        let mut hot: HashMap<&str, Vec<(Range<usize>, usize)>> = HashMap::new();
        for (file, start, len) in &table.hot {
            hot.entry(file.as_str()).or_default().push((*start as usize..(start + len) as usize, hot_at));
            hot_at += *len as usize;
        }
        let mut offset = data_start;
        let files = table
            .files
            .iter()
            .zip(0..)
            .map(|(f, index)| {
                let blocks = std::iter::once(offset).chain(f.blocks.iter().map(|&size| {
                    offset += u64::from(size);
                    offset
                }));
                (
                    PathBuf::from(&f.name),
                    FileLayout { index, len: f.len as usize, blocks: blocks.collect(), hot: hot.remove(f.name.as_str()).unwrap_or_default() },
                )
            })
            .collect();
        Ok(Self { head, files: Arc::new(files), source, cache: None })
    }

    /// Share decompressed blocks through `cache`, keyed by `bundle`, unique per blob.
    pub fn with_cache(self, bundle: u64, cache: BlockCache) -> Self {
        Self { cache: Some((bundle, cache)), ..self }
    }

    /// The byte length of the whole bundle this head describes.
    pub fn bundle_len(&self) -> u64 {
        self.files.values().filter_map(|f| f.blocks.last().copied()).max().unwrap_or(0)
    }

    pub fn in_memory(blob: Bytes) -> anyhow::Result<Self> {
        Self::new(blob.clone(), Arc::new(blob))
    }

    fn read(&self, path: &Path, file: &FileLayout, range: Range<usize>) -> io::Result<Vec<u8>> {
        if range.is_empty() {
            return Ok(vec![]);
        }
        if range.end > file.len {
            return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "bundle read beyond file"));
        }
        if let Some((hot, at)) = file.hot.iter().find(|(hot, _)| hot.start <= range.start && range.end <= hot.end) {
            let start = at + range.start - hot.start;
            return Ok(self.head[start..start + range.len()].to_vec());
        }
        let (first, last) = (range.start / BUNDLE_BLOCK, (range.end - 1) / BUNDLE_BLOCK);
        // Take block locks in file order. A miss can wait on storage without
        // holding the LRU lock, and other readers reuse the completed run.
        let cells = if let Some((bundle, cache)) = &self.cache {
            let mut cache = cache.lock();
            (first..=last).map(|block| cache.get_or_insert((*bundle, file.index, block as u32), CachedBlock::default).clone()).collect_vec()
        } else {
            (first..=last).map(|_| CachedBlock::default()).collect_vec()
        };
        // Don't park every prefetch worker on a single cold positions block.
        // The actual search always waits for the read or retries on failure.
        let mut blocks = if PREFETCH.get() && path.extension().is_some_and(|ext| ext == "pos") {
            cells.iter().map(|b| b.try_lock()).collect::<Option<Vec<_>>>().ok_or(io::ErrorKind::WouldBlock)?
        } else {
            cells.iter().map(|b| b.lock()).collect_vec()
        };
        let missing = (first..=last).filter(|b| blocks[b - first].is_none()).collect_vec();
        for run in missing.chunk_by(|a, b| a + 1 == *b) {
            let (lo, hi) = (run[0], run[run.len() - 1]);
            let range = file.blocks[lo]..file.blocks[hi + 1];
            let span = self.source.read_file(range.clone(), path)?;
            if span.len() as u64 != range.end - range.start {
                return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "short bundle read"));
            }
            for block in lo..=hi {
                let compressed = &span[(file.blocks[block] - file.blocks[lo]) as usize..(file.blocks[block + 1] - file.blocks[lo]) as usize];
                let bytes = zstd::bulk::decompress(compressed, BUNDLE_BLOCK)?;
                if bytes.len() != (file.len - block * BUNDLE_BLOCK).min(BUNDLE_BLOCK) {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "invalid bundle block length"));
                }
                *blocks[block - first] = Some(bytes);
            }
        }
        // Slice copies: tantivy opens a fast-field column by reading it whole, so on a day-sized
        // index this runs over hundreds of MB per query, where a per-byte copy cost seconds.
        let mut out = Vec::with_capacity(range.len());
        let mut skip = range.start - first * BUNDLE_BLOCK;
        for block in blocks.iter().filter_map(|b| b.as_deref()) {
            let block = &block[skip.min(block.len())..];
            skip = 0;
            out.extend_from_slice(&block[..block.len().min(range.len() - out.len())]);
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct BundleHandle {
    dir: BundleDirectory,
    path: PathBuf,
}

impl HasLen for BundleHandle {
    fn len(&self) -> usize {
        self.dir.files[&self.path].len
    }
}

#[async_trait::async_trait]
impl FileHandle for BundleHandle {
    fn read_bytes(&self, range: Range<usize>) -> io::Result<OwnedBytes> {
        Ok(OwnedBytes::new(self.dir.read(&self.path, &self.dir.files[&self.path], range)?))
    }
}

fn read_only(path: &Path) -> io::Error {
    io::Error::other(format!("bundle directory is read-only: {}", path.display()))
}

impl Directory for BundleDirectory {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        self.files
            .contains_key(path)
            .then(|| Arc::new(BundleHandle { dir: self.clone(), path: path.to_owned() }) as Arc<dyn FileHandle>)
            .ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_owned()))
    }
    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.files.contains_key(path))
    }
    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        let file = self.files.get(path).ok_or_else(|| OpenReadError::FileDoesNotExist(path.to_owned()))?;
        self.read(path, file, 0..file.len).map_err(|e| OpenReadError::wrap_io_error(e, path.to_owned()))
    }
    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        Err(DeleteError::IoError { io_error: Arc::new(read_only(path)), filepath: path.to_owned() })
    }
    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        Err(OpenWriteError::wrap_io_error(read_only(path), path.to_owned()))
    }
    fn atomic_write(&self, path: &Path, _data: &[u8]) -> io::Result<()> {
        Err(read_only(path))
    }
    fn sync_directory(&self) -> io::Result<()> {
        Ok(())
    }
    fn acquire_lock(&self, _lock: &tantivy::directory::Lock) -> Result<tantivy::directory::DirectoryLock, tantivy::directory::error::LockError> {
        Ok(tantivy::directory::DirectoryLock::from(Box::new(())))
    }
    fn watch(&self, _watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        Ok(WatchHandle::empty())
    }
}

/// An installed index whose `.pos` files stayed in its bundle: local files first, the rest by
/// range from `remote`.
#[derive(Debug, Clone)]
pub struct LocalFirst<L> {
    pub local: L,
    pub remote: BundleDirectory,
}

impl<L: Directory + Clone> Directory for LocalFirst<L> {
    fn get_file_handle(&self, path: &Path) -> Result<Arc<dyn FileHandle>, OpenReadError> {
        if self.local.exists(path)? { self.local.get_file_handle(path) } else { self.remote.get_file_handle(path) }
    }
    fn exists(&self, path: &Path) -> Result<bool, OpenReadError> {
        Ok(self.local.exists(path)? || self.remote.exists(path)?)
    }
    fn atomic_read(&self, path: &Path) -> Result<Vec<u8>, OpenReadError> {
        if self.local.exists(path)? { self.local.atomic_read(path) } else { self.remote.atomic_read(path) }
    }
    fn delete(&self, path: &Path) -> Result<(), DeleteError> {
        self.local.delete(path)
    }
    fn open_write(&self, path: &Path) -> Result<WritePtr, OpenWriteError> {
        self.local.open_write(path)
    }
    fn atomic_write(&self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.local.atomic_write(path, data)
    }
    fn sync_directory(&self) -> io::Result<()> {
        self.local.sync_directory()
    }
    fn acquire_lock(&self, lock: &tantivy::directory::Lock) -> Result<tantivy::directory::DirectoryLock, tantivy::directory::error::LockError> {
        self.local.acquire_lock(lock)
    }
    fn watch(&self, watch_callback: WatchCallback) -> tantivy::Result<WatchHandle> {
        self.local.watch(watch_callback)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::*;
    use crate::tantivy::{
        search::{PredsQuery, build_node_query},
        udf::{PredNode, TextMatchPred},
    };

    fn test_bundle(data: &[u8]) -> Bytes {
        let dir = tempfile::tempdir().unwrap();
        let mut schema = tantivy::schema::Schema::builder();
        schema.add_text_field("t", tantivy::schema::STRING);
        tantivy::Index::create_in_dir(dir.path(), schema.build()).unwrap().writer::<tantivy::TantivyDocument>(15_000_000).unwrap().commit().unwrap();
        std::fs::write(dir.path().join("x.fast"), data).unwrap();
        pack_bundle(dir.path(), 1).unwrap()
    }

    #[test]
    fn reject_an_incomplete_bundle_before_install_or_search() -> anyhow::Result<()> {
        let blob = test_bundle(&[42; 133]);
        let mut cursor = &blob[..];
        let mut table = read_table(&mut cursor)?;
        let dest = tempfile::tempdir()?;
        for len in [134, BUNDLE_BLOCK as u64 + 1] {
            table.files.iter_mut().find(|f| f.name == "x.fast").unwrap().len = len;
            let json = serde_json::to_vec(&table)?;
            let broken = [BUNDLE_MAGIC, &(json.len() as u32).to_le_bytes()[..], &json, cursor].concat();
            assert!(unpack_bundle(&broken[..], dest.path(), false).is_err());
            if len > BUNDLE_BLOCK as u64 {
                assert!(BundleDirectory::in_memory(broken.into()).is_err());
            }
        }
        Ok(())
    }

    #[test]
    fn concurrent_bundle_misses_share_a_run_and_retry_after_io_failure() -> anyhow::Result<()> {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        #[derive(Debug)]
        struct Source(Bytes, AtomicUsize);
        impl BundleSource for Source {
            fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
                if self.1.fetch_add(1, Relaxed) == 0 {
                    return Err(io::ErrorKind::TimedOut.into());
                }
                std::thread::sleep(std::time::Duration::from_millis(20));
                self.0.read(range)
            }
        }
        let data = vec![9; 2 * BUNDLE_BLOCK + 7];
        let blob = test_bundle(&data);
        let source = Arc::new(Source(blob.clone(), AtomicUsize::new(0)));
        let directory = BundleDirectory::new(blob, source.clone())?.with_cache(7, block_cache(1 << 20));
        let handle = directory.get_file_handle(Path::new("x.fast"))?;
        assert_eq!(handle.read_bytes(1..data.len()).unwrap_err().kind(), io::ErrorKind::TimedOut);
        let ready = std::sync::Barrier::new(8);
        std::thread::scope(|s| {
            for _ in 0..8 {
                s.spawn(|| {
                    ready.wait();
                    assert_eq!(handle.read_bytes(1..data.len()).unwrap().as_slice(), &data[1..]);
                });
            }
        });
        assert_eq!(source.1.load(Relaxed), 2);
        Ok(())
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(32))]
        /// Any byte range of a multi-block file reads back exactly, cold or from the block cache.
        #[test]
        fn a_bundle_range_reads_back_exactly(len in 1usize..(3 * BUNDLE_BLOCK + 17), a in 0usize..(3 * BUNDLE_BLOCK + 17), b in 0usize..(3 * BUNDLE_BLOCK + 17)) {
            let data: Vec<u8> = (0..len).map(|i| (i * 31 % 251) as u8).collect();
            let blob=test_bundle(&data);
            let directory = BundleDirectory::new(blob.clone(), Arc::new(blob)).unwrap().with_cache(7, block_cache(1 << 20));
            let handle = tantivy::Directory::get_file_handle(&directory, Path::new("x.fast")).unwrap();
            let (lo, hi) = (a.min(b) % len, (a.max(b) % len).max(a.min(b) % len));
            for _ in 0..2 {
                let read = handle.read_bytes(lo..hi).unwrap();
                proptest::prop_assert_eq!(read.as_slice(), &data[lo..hi]);
            }
        }
    }

    /// Per file extension: (reads, bytes read).
    fn summarize(log: &[(PathBuf, Range<usize>)]) -> BTreeMap<String, (usize, usize)> {
        let mut out: BTreeMap<String, (usize, usize)> = BTreeMap::new();
        for (path, range) in log {
            let ext = path.extension().map_or_else(|| path.display().to_string(), |e| e.to_string_lossy().into_owned());
            let e = out.entry(ext).or_default();
            e.0 += 1;
            e.1 += range.len();
        }
        out
    }

    /// What opening an unpacked prod index and running needle queries reads.
    /// `TF_HOTCACHE_INDEX=<unpacked index dir> cargo nextest run --lib --run-ignored only measure_reads`
    #[test]
    #[ignore]
    fn measure_reads_of_a_needle_search() -> anyhow::Result<()> {
        let dir = std::env::var("TF_HOTCACHE_INDEX")?;
        let recording = RecordingDirectory::new(tantivy::directory::MmapDirectory::open(&dir)?);
        let log = recording.log.clone();
        let index = super::super::open_index_in(recording)?;
        let searcher = index.reader()?.searcher();
        println!("open: {:?}", summarize(&log.lock().drain(..).collect::<Vec<_>>()));
        for (column, query) in [("body", "timeout"), ("summary", "connection refused"), ("attributes", "shipment"), ("name", "GET"), ("level", "ERROR")] {
            let PredsQuery::Query(q) = build_node_query(&index, &PredNode::Leaf(TextMatchPred { column: column.into(), query: query.into() }))? else {
                println!("{column}: missing field");
                continue;
            };
            let hits = searcher.search(&*q, &tantivy::collector::Count)?;
            println!("{column}={query:?} hits={hits}: {:?}", summarize(&log.lock().drain(..).collect::<Vec<_>>()));
        }
        Ok(())
    }

    #[derive(Debug)]
    struct Counted(Bytes, Mutex<(usize, u64)>);
    impl BundleSource for Counted {
        fn read(&self, range: Range<u64>) -> io::Result<Bytes> {
            let mut c = self.1.lock();
            (c.0, c.1) = (c.0 + 1, c.1 + range.end - range.start);
            self.0.read(range)
        }
    }

    /// Positions left in the bundle: no `.pos` on disk, nothing remote to open, the same hits as
    /// a whole install, and only a phrase reads positions.
    #[test]
    fn an_install_with_remote_positions_answers_like_a_whole_one() -> anyhow::Result<()> {
        use tantivy::schema::{IndexRecordOption, TextFieldIndexing, TextOptions};
        let (whole_dir, part_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let mut schema = tantivy::schema::Schema::builder();
        let indexing = TextFieldIndexing::default().set_tokenizer(crate::tantivy::NGRAM3W_TOKENIZER).set_index_option(IndexRecordOption::WithFreqsAndPositions);
        let body = schema.add_text_field("body", TextOptions::default().set_indexing_options(indexing));
        let index = tantivy::Index::create_in_dir(whole_dir.path(), schema.build())?;
        crate::tantivy::register_tokenizers(&index);
        let mut writer = index.writer::<tantivy::TantivyDocument>(15_000_000)?;
        for (i, text) in ["ER_LOCK_DEADLOCK: Deadlock found", "deadlo then a lock", "read timeout"].iter().cycle().take(3000).enumerate() {
            writer.add_document(tantivy::doc!(body => format!("{text} {i}")))?;
        }
        for text in ["violet", "vio iol ole let"] {
            writer.add_document(tantivy::doc!(body => text))?;
        }
        writer.commit()?;
        std::fs::write(whole_dir.path().join("z.pos"), [1; 42])?;
        let blob = pack_bundle(whole_dir.path(), 3)?;
        let short = tempfile::tempdir()?;
        assert!(unpack_bundle(&blob[..blob.len() - 1], short.path(), true).is_err());
        unpack_bundle(&blob[..], part_dir.path(), true)?;
        assert!(!std::fs::read_dir(part_dir.path())?.flatten().any(|e| e.path().extension().is_some_and(|x| x == "pos")), "positions stay remote");
        let source = Arc::new(Counted(blob.clone(), Default::default()));
        let remote = BundleDirectory::new(std::fs::read(part_dir.path().join(HEAD_FILE))?.into(), source.clone())?;
        let hybrid = super::super::open_index_in(LocalFirst { local: tantivy::directory::MmapDirectory::open(part_dir.path())?, remote })?;
        let whole = super::super::open_index(whole_dir.path())?;
        assert_eq!(source.1.lock().0, 0, "opening reads nothing remote");
        let count = |index: &tantivy::Index, query: &PredNode, installed: bool| -> anyhow::Result<usize> {
            let PredsQuery::Query(mut q) = build_node_query(index, query)? else { anyhow::bail!("body is indexed") };
            let searcher = index.reader()?.searcher();
            if installed {
                match warm(&searcher, &*q, 1, true)? {
                    Warm::Miss => return Ok(0),
                    Warm::Reduced(reduced) => q = reduced,
                    Warm::Exact => {}
                }
            }
            Ok(searcher.search(&*q, &tantivy::collector::Count)?)
        };
        let text = |query: &str| PredNode::Leaf(TextMatchPred { column: "body".into(), query: query.into() });
        let mixed = PredNode::Or(vec![text("read deadlock"), text("violet"), text("missing")]);
        let PredsQuery::Query(q) = build_node_query(&hybrid, &mixed)? else { anyhow::bail!("body is indexed") };
        let searcher = hybrid.reader()?.searcher();
        let Warm::Reduced(reduced) = warm(&searcher, &*q, 1, true)? else { anyhow::bail!("only one phrase can match") };
        assert_eq!(searcher.search(&*reduced, &tantivy::collector::Count)?, 1, "the scattered grams must still fail positional verification");
        for (query, expected, positions) in [
            (text("read deadlock"), 0, false),
            (PredNode::Or(vec![text("read deadlock"), text("missing")]), 0, false),
            (PredNode::And(vec![text("read"), PredNode::Or(vec![text("deadlock"), text("missing")])]), 0, false),
            (text("deadlock"), 1000, true),
            (PredNode::Or(vec![text("missing"), text("timeout")]), 1000, true),
            (text("loc"), 2000, false),
        ] {
            let before = source.1.lock().1;
            assert_eq!((count(&hybrid, &query, true)?, count(&whole, &query, false)?), (expected, expected), "{query:?}");
            assert_eq!(source.1.lock().1 > before, positions, "{query:?}");
        }
        Ok(())
    }

    /// An index without positional grams unpacks whole: an older binary must still open it.
    #[test]
    fn an_index_without_positional_grams_unpacks_whole() -> anyhow::Result<()> {
        let (whole_dir, part_dir) = (tempfile::tempdir()?, tempfile::tempdir()?);
        let mut schema = tantivy::schema::Schema::builder();
        let body = schema.add_text_field("body", tantivy::schema::TEXT);
        let index = tantivy::Index::create_in_dir(whole_dir.path(), schema.build())?;
        let mut writer = index.writer::<tantivy::TantivyDocument>(15_000_000)?;
        writer.add_document(tantivy::doc!(body => "read timeout"))?;
        writer.commit()?;
        unpack_bundle(&pack_bundle(whole_dir.path(), 3)?[..], part_dir.path(), true)?;
        assert!(!part_dir.path().join(HEAD_FILE).exists());
        assert!(std::fs::read_dir(part_dir.path())?.flatten().any(|e| e.path().extension().is_some_and(|x| x == "pos")));
        tantivy::Index::open_in_dir(part_dir.path())?;
        Ok(())
    }

    /// Bundle size and per-query object reads for an unpacked prod index.
    /// `TF_HOTCACHE_INDEX=<dir> cargo nextest run --lib --run-ignored only measure_bundle --no-capture`
    #[test]
    #[ignore]
    fn measure_bundle_reads() -> anyhow::Result<()> {
        let dir = std::env::var("TF_HOTCACHE_INDEX")?;
        let started = std::time::Instant::now();
        let blob = pack_bundle(Path::new(&dir), 3)?;
        let source = Arc::new(Counted(blob.clone(), Default::default()));
        let directory = BundleDirectory::new(blob.clone(), source.clone())?.with_cache(1, block_cache(1 << 30));
        println!(
            "bundle {} MB in {:?}, head {} KB",
            blob.len() >> 20,
            started.elapsed(),
            (directory.files.values().flat_map(|f| f.hot.iter().map(|h| h.0.len())).sum::<usize>()) >> 10
        );
        let index = super::super::open_index_in(directory)?;
        let searcher = index.reader()?.searcher();
        println!("open: {:?}", std::mem::take(&mut *source.1.lock()));
        for (column, query) in [("body", "timeout"), ("summary", "connection refused"), ("attributes", "shipment"), ("name", "GET"), ("level", "ERROR")] {
            let PredsQuery::Query(q) = build_node_query(&index, &PredNode::Leaf(TextMatchPred { column: column.into(), query: query.into() }))? else {
                continue;
            };
            let phase = |name: &str| {
                let (reads, bytes) = std::mem::take(&mut *source.1.lock());
                println!("  {column}={query:?} {name}: reads={reads} bytes={} KB", bytes >> 10);
            };
            let (lo, hi) = (1_790_726_400_000_000, 1_790_737_200_000_000);
            let range: Box<dyn tantivy::query::Query> = Box::new(tantivy::query::RangeQuery::new_i64_bounds(
                crate::tantivy::TS_FIELD.into(),
                std::ops::Bound::Included(lo),
                std::ops::Bound::Included(hi),
            ));
            let q: Box<dyn tantivy::query::Query> =
                Box::new(tantivy::query::BooleanQuery::new(vec![(tantivy::query::Occur::Must, q), (tantivy::query::Occur::Must, range.box_clone())]));
            warm(&searcher, &*q, 1, false)?;
            phase("warm");
            searcher.search(&*range, &tantivy::collector::Count)?;
            phase("window count");
            let hits = searcher.search(&*q, &tantivy::collector::Count)?;
            phase("term count");
            if hits <= 10_000 {
                crate::tantivy::search::query_with_searcher(&searcher, &*q, Some(10_001))?;
                phase("hits");
            }
            println!("{column}={query:?} hits={hits}");
        }
        Ok(())
    }
}
