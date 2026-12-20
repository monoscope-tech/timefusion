use std::{
    collections::HashMap,
    sync::{Arc, RwLock, mpsc},
};

use super::{
    WalIndex,
    allocator::{BlockAllocator, FileStateTracker},
    background::start_background_workers,
    reader::Reader,
    writer::Writer,
};
use crate::wal::{
    block::Block,
    config::{DEFAULT_BLOCK_SIZE, FsyncSchedule, MAX_FILE_SIZE, PREFIX_META_SIZE, debug_print},
    paths::WalPathManager,
    storage::{SharedMmapKeeper, set_fsync_schedule},
};

#[derive(Clone, Copy, Debug)]
pub enum ReadConsistency {
    StrictlyAtOnce,
    AtLeastOnce { persist_every: u32 },
}

pub struct Walrus {
    pub(super) allocator: Arc<BlockAllocator>,
    pub(super) reader: Arc<Reader>,
    pub(super) writers: RwLock<HashMap<String, Arc<Writer>>>,
    pub(super) fsync_tx: Arc<mpsc::Sender<String>>,
    pub(super) read_offset_index: Arc<RwLock<WalIndex>>,
    pub(super) read_consistency: ReadConsistency,
    pub(super) fsync_schedule: FsyncSchedule,
}

impl Walrus {
    pub fn new() -> std::io::Result<Self> {
        Self::with_consistency(ReadConsistency::StrictlyAtOnce)
    }

    pub fn with_consistency(mode: ReadConsistency) -> std::io::Result<Self> {
        Self::with_consistency_and_schedule(mode, FsyncSchedule::Milliseconds(200))
    }

    pub fn with_consistency_and_schedule(mode: ReadConsistency, fsync_schedule: FsyncSchedule) -> std::io::Result<Self> {
        let paths = Arc::new(WalPathManager::default());
        Self::with_paths(paths, mode, fsync_schedule)
    }

    /// Open a WAL rooted at an explicit directory, bypassing `WALRUS_DATA_DIR`.
    /// Required whenever more than one instance lives in a process — the env
    /// var is global, so instances that fall back to it collide.
    pub fn with_root(root: impl Into<std::path::PathBuf>, mode: ReadConsistency, fsync_schedule: FsyncSchedule) -> std::io::Result<Self> {
        Self::with_paths(Arc::new(WalPathManager::under(root.into())), mode, fsync_schedule)
    }

    pub fn new_for_key(key: &str) -> std::io::Result<Self> {
        Self::with_consistency_for_key(key, ReadConsistency::StrictlyAtOnce)
    }

    pub fn with_consistency_for_key(key: &str, mode: ReadConsistency) -> std::io::Result<Self> {
        Self::with_consistency_and_schedule_for_key(key, mode, FsyncSchedule::Milliseconds(200))
    }

    pub fn with_consistency_and_schedule_for_key(key: &str, mode: ReadConsistency, fsync_schedule: FsyncSchedule) -> std::io::Result<Self> {
        let paths = WalPathManager::for_key(key);
        Self::with_paths(Arc::new(paths), mode, fsync_schedule)
    }

    fn with_paths(paths: Arc<WalPathManager>, mode: ReadConsistency, fsync_schedule: FsyncSchedule) -> std::io::Result<Self> {
        debug_print!("[walrus] new");

        // Store the fsync schedule globally for SharedMmap::new to access
        set_fsync_schedule(fsync_schedule);

        let segments = paths.segments()?;
        let allocator = Arc::new(BlockAllocator::new(paths.clone())?);
        let reader = Arc::new(Reader::new());
        let tx_arc = start_background_workers(fsync_schedule);

        let idx = WalIndex::new_in(&paths, "position")?;
        let instance = Walrus {
            allocator,
            reader,
            writers: RwLock::new(HashMap::new()),
            fsync_tx: tx_arc,
            read_offset_index: Arc::new(RwLock::new(idx)),
            read_consistency: mode,
            fsync_schedule,
        };
        instance.startup_chore(segments)?;
        Ok(instance)
    }

    pub fn reader_topics(&self) -> std::io::Result<std::collections::HashSet<String>> {
        let map = self.reader.data.read().map_err(|_| std::io::Error::other("reader map poisoned"))?;
        Ok(map.keys().cloned().collect())
    }

    /// Roll every writer whose active block lives in a file `stale` accepts, so the file
    /// stops being live and GC may reclaim it. Returns how many rolled.
    pub fn roll_writers_in(&self, stale: impl Fn(&std::path::Path) -> bool) -> std::io::Result<usize> {
        let writers: Vec<Arc<Writer>> = self.writers.read().map_err(|_| std::io::Error::other("writers read lock poisoned"))?.values().cloned().collect();
        writers.iter().try_fold(0, |rolled, writer| Ok(rolled + usize::from(writer.roll_if(|path| stale(std::path::Path::new(path)))?)))
    }

    pub(super) fn get_or_create_writer(&self, col_name: &str) -> std::io::Result<Arc<Writer>> {
        if let Some(writer) = {
            let map = self.writers.read().map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "writers read lock poisoned"))?;
            map.get(col_name).cloned()
        } {
            return Ok(writer);
        }

        let mut map = self.writers.write().map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "writers write lock poisoned"))?;

        if let Some(writer) = map.get(col_name).cloned() {
            return Ok(writer);
        }

        // SAFETY: The returned block will be held by this writer only
        // and appended/sealed before being exposed to readers.
        let initial_block = unsafe { self.allocator.get_next_available_block()? };
        let writer =
            Arc::new(Writer::new(self.allocator.clone(), initial_block, self.reader.clone(), col_name.to_string(), self.fsync_tx.clone(), self.fsync_schedule));
        map.insert(col_name.to_string(), writer.clone());
        Ok(writer)
    }

    fn startup_chore(&self, files: Vec<(u64, String)>) -> std::io::Result<()> {
        for (base, path) in files {
            let len = (SharedMmapKeeper::get_mmap_arc(&path)?.len() as u64).min(MAX_FILE_SIZE);
            let mut offset = 0;
            while offset < len {
                let mut block = Block { id: base + offset / DEFAULT_BLOCK_SIZE, file_path: path.clone(), offset, limit: len - offset, used: 0 };
                if offset == 0 && len < MAX_FILE_SIZE {
                    block.quarantine(len)?;
                }
                // Rebuild offsets from validated headers. Only replay needs to read and checksum payloads.
                let mut owner = None;
                loop {
                    let meta = match block.metadata(block.used) {
                        Ok(None) => break,
                        Ok(Some(m)) => m,
                        Err(e) if e.kind() == std::io::ErrorKind::InvalidData => {
                            block.quarantine(block.used)?;
                            break;
                        }
                        Err(e) => return Err(e),
                    };
                    let end = meta.next_block_start;
                    if end <= offset
                        || end > MAX_FILE_SIZE
                        || !end.is_multiple_of(DEFAULT_BLOCK_SIZE)
                        || end - offset < block.used + PREFIX_META_SIZE as u64 + meta.read_size as u64
                        || owner.as_ref().is_some_and(|col| col != &meta.owned_by || end.min(len) != offset + block.limit)
                    {
                        block.quarantine(block.used)?;
                        break;
                    }
                    block.limit = end.min(len) - offset;
                    block.used += PREFIX_META_SIZE as u64 + meta.read_size as u64;
                    owner = Some(meta.owned_by);
                }
                if let Some(col) = owner {
                    offset += block.limit;
                    FileStateTracker::register(&block, false);
                    self.reader.append_block_to_chain(&col, block)?;
                } else {
                    // An empty reservation can precede committed blocks from other topics.
                    offset += DEFAULT_BLOCK_SIZE;
                }
            }
        }

        if let (Ok(index), Ok(readers)) = (self.read_offset_index.read(), self.reader.data.read()) {
            for (col, reader) in readers.iter() {
                if let Some(pos) = index.get(col)
                    && let Ok(mut info) = reader.write()
                {
                    info.restore(pos, None);
                    info.hydrated_from_index = true;
                    let end = info.cur_block_idx + usize::from(info.chain.get(info.cur_block_idx).is_some_and(|b| info.cur_block_offset >= b.used));
                    for block in &info.chain[..end] {
                        FileStateTracker::checkpoint(block);
                    }
                    info.checkpointed = end;
                }
            }
        }

        Ok(())
    }
}
