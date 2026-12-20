use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock},
};

use super::DELETION_TX;
use crate::wal::{
    block::Block,
    config::{DEFAULT_BLOCK_SIZE, MAX_ALLOC, MAX_FILE_SIZE, debug_print},
    paths::WalPathManager,
    storage::SharedMmapKeeper,
};

pub(super) struct BlockAllocator {
    /// A plain `Mutex`, not a hand-rolled spinlock: the critical section is not
    /// reliably tiny — a file rollover creates and mmaps a file inside it — and
    /// the fallible steps use `?`, so a spinlock released only on the success
    /// path stays LOCKED FOREVER after the first file-creation or mmap error,
    /// burning a core per waiter. The guard releases on every exit, error and
    /// unwind included.
    next_block: Mutex<Block>,
    paths: Arc<WalPathManager>,
}

impl Drop for BlockAllocator {
    fn drop(&mut self) {
        allocating_files().remove(&self.state().file_path);
    }
}

impl BlockAllocator {
    pub(super) fn new(paths: Arc<WalPathManager>) -> std::io::Result<Self> {
        let (id, file1) = paths.create_new_file()?;
        SharedMmapKeeper::get_mmap_arc(&file1)?;
        allocating_files().insert(file1.clone());
        debug_print!("[alloc] init: created file={}, max_file_size={}B, block_size={}B", file1, MAX_FILE_SIZE, DEFAULT_BLOCK_SIZE);
        Ok(BlockAllocator { next_block: Mutex::new(Block { id, offset: 0, limit: DEFAULT_BLOCK_SIZE, file_path: file1, used: 0 }), paths })
    }

    /// Allocator state, recovering from poisoning.
    ///
    /// Every fallible step below assigns only AFTER its call returns, so a panic
    /// cannot tear the state mid-update; the worst an error leaves behind is a
    /// rolled-over `file_path` with the old `offset`, which the next call
    /// re-detects as needing rollover and repeats. Refusing to allocate forever
    /// is strictly worse than continuing from that.
    fn state(&self) -> MutexGuard<'_, Block> {
        self.next_block.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Switch allocation to a fresh file and mark the previous one fully allocated.
    fn roll_over(&self, data: &mut Block) -> std::io::Result<()> {
        let (id, file) = self.paths.create_new_file()?;
        SharedMmapKeeper::get_mmap_arc(&file)?;
        let prev = std::mem::replace(&mut data.file_path, file.clone());
        (data.id, data.offset, data.used) = (id, 0, 0);
        let mut live = allocating_files();
        live.insert(file);
        live.remove(&prev);
        drop(live);
        FileStateTracker::set_fully_allocated(prev);
        debug_print!("[alloc] rolled over to new file: {}", data.file_path);
        Ok(())
    }

    /// SAFETY: Caller must ensure the returned `Block` is treated as uniquely
    /// owned by a single writer until it is sealed — two writers sharing one
    /// block would race on its mmap. The allocator itself hands out disjoint
    /// (id, offset) ranges under the state mutex.
    pub(super) unsafe fn get_next_available_block(&self) -> std::io::Result<Block> {
        // SAFETY: the caller assumes exclusive ownership of the returned block.
        unsafe { self.alloc_block(DEFAULT_BLOCK_SIZE) }
    }

    /// SAFETY: Caller must ensure the resulting `Block` remains uniquely used
    /// by one writer and not read concurrently while being written. The state
    /// mutex only guarantees the handed-out ranges are disjoint.
    pub(super) unsafe fn alloc_block(&self, want_bytes: u64) -> std::io::Result<Block> {
        if want_bytes == 0 || want_bytes > MAX_ALLOC.min(MAX_FILE_SIZE) {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "invalid allocation size, a single entry can't be more than 1gb"));
        }
        let alloc_units = want_bytes.div_ceil(DEFAULT_BLOCK_SIZE);
        let alloc_size = alloc_units * DEFAULT_BLOCK_SIZE;
        debug_print!("[alloc] alloc_block: want_bytes={}, units={}, size={}", want_bytes, alloc_units, alloc_size);

        let mut guard = self.state();
        let data = &mut *guard;
        if data.offset + alloc_size > MAX_FILE_SIZE {
            self.roll_over(data)?;
        }
        let ret = Block { id: data.id, file_path: data.file_path.clone(), offset: data.offset, limit: alloc_size, used: 0 };
        FileStateTracker::register(&ret, true);
        data.offset += alloc_size;
        data.id += alloc_units;
        drop(guard);
        debug_print!("[alloc] handout(sized): block_id={}, file={}, offset={}, limit={}", ret.id, ret.file_path, ret.offset, ret.limit);
        Ok(ret)
    }
}

pub(super) fn flush_check(file_path: String) {
    if let Some((locked, checkpointed, total, fully_allocated)) = FileStateTracker::get_state_snapshot(&file_path) {
        let ready_to_delete = fully_allocated && locked == 0 && total > 0 && checkpointed >= total;
        if ready_to_delete {
            if let Some(tx) = DELETION_TX.get() {
                let _ = tx.send(file_path);
            }
        }
    }
}

/// Files an allocator still hands blocks out of: the next block it allocates lands there.
fn allocating_files() -> MutexGuard<'static, HashSet<String>> {
    static FILES: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();
    FILES.get_or_init(Default::default).lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Whether a writer may still write into `path`: an allocator's current file, or one
/// holding a block a writer has not sealed. Deleting such a file wedges its writers,
/// whose next append can no longer open it.
pub fn is_file_live(path: &std::path::Path) -> bool {
    let path = path.to_string_lossy();
    allocating_files().contains(path.as_ref()) || FileStateTracker::get_state_snapshot(&path).is_some_and(|(locked, ..)| locked > 0)
}

struct BlockState {
    locked: bool,
    checkpointed: bool,
}

#[derive(Default)]
struct FileState {
    blocks: HashMap<u64, BlockState>,
    fully_allocated: bool,
}

pub(super) struct FileStateTracker;

pub(crate) fn forget_file(path: &std::path::Path) {
    FileStateTracker::map().write().unwrap().remove(path.to_string_lossy().as_ref());
}

impl FileStateTracker {
    fn map() -> &'static RwLock<HashMap<String, FileState>> {
        static MAP: OnceLock<RwLock<HashMap<String, FileState>>> = OnceLock::new();
        MAP.get_or_init(Default::default)
    }

    pub(super) fn all_paths() -> Vec<String> {
        Self::map().read().unwrap().keys().cloned().collect()
    }

    // Block IDs are local to a WAL. A segment owns at most BLOCKS_PER_FILE blocks.
    pub(super) fn register(block: &Block, locked: bool) {
        let mut files = Self::map().write().unwrap();
        files.entry(block.file_path.clone()).or_default().blocks.insert(block.id, BlockState { locked, checkpointed: false });
    }

    pub(super) fn set_fully_allocated(file_path: String) {
        if let Some(file) = Self::map().write().unwrap().get_mut(&file_path) {
            file.fully_allocated = true;
        }
        flush_check(file_path);
    }

    pub(super) fn unlock(block: &Block) {
        Self::update(block, |state| state.locked = false);
    }

    pub(super) fn checkpoint(block: &Block) {
        Self::update(block, |state| state.checkpointed = true);
    }

    fn update(block: &Block, change: impl FnOnce(&mut BlockState)) {
        let mut files = Self::map().write().unwrap();
        let Some(state) = files.get_mut(&block.file_path).and_then(|f| f.blocks.get_mut(&block.id)) else { return };
        change(state);
        drop(files);
        flush_check(block.file_path.clone());
    }

    pub(super) fn get_state_snapshot(file_path: &str) -> Option<(u16, u16, u16, bool)> {
        let files = Self::map().read().unwrap();
        let file = files.get(file_path)?;
        let locked = file.blocks.values().filter(|b| b.locked).count();
        let checkpointed = file.blocks.values().filter(|b| b.checkpointed).count();
        Some((locked as u16, checkpointed as u16, file.blocks.len() as u16, file.fully_allocated))
    }

    pub(super) fn path_for_block(id: u64) -> Option<String> {
        Self::map().read().unwrap().iter().find(|(_, f)| f.blocks.contains_key(&id)).map(|(p, _)| p.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wal::config::BLOCKS_PER_FILE;

    /// A failed file rollover must leave the allocator USABLE.
    ///
    /// The state lock was a hand-rolled spinlock released only on the success
    /// path, so the `?` on `create_new_file` returned while still holding it and
    /// every later allocation spun forever on a live core. The second attempt
    /// below is the assertion: it must come back (with an error), not hang.
    ///
    /// Reinstate the spinlock and this fails on the `recv_timeout`.
    #[test]
    fn a_failed_rollover_releases_the_state_lock() {
        let root = std::env::temp_dir().join(format!("walrus-rollover-wedge-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        let allocator = Arc::new(BlockAllocator::new(Arc::new(WalPathManager::under(root.clone()))).expect("initial file"));

        // Make every later `create_new_file` fail for ANY uid: `ensure_root`'s
        // `create_dir_all` cannot succeed while the root path is a regular file.
        // (A permissions-based injection would be a no-op for root, which is how
        // CI runs.)
        std::fs::remove_dir_all(&root).unwrap();
        std::fs::write(&root, b"not a directory").unwrap();

        // The first BLOCKS_PER_FILE hand-outs consume the initial file; the next
        // needs a new one and fails.
        let failed = (0..=BLOCKS_PER_FILE).any(|_| unsafe { allocator.get_next_available_block() }.is_err());
        assert!(failed, "rollover should fail while the WAL root is a regular file");

        let (tx, rx) = std::sync::mpsc::channel();
        let probe = Arc::clone(&allocator);
        std::thread::spawn(move || {
            let _ = tx.send(unsafe { probe.get_next_available_block() }.is_err());
        });
        let still_answers = rx.recv_timeout(std::time::Duration::from_secs(5)).expect("allocator wedged: the failed rollover never released the state lock");
        assert!(still_answers, "the root is still a file, so this must error rather than hand out a block");

        let _ = std::fs::remove_file(&root);
    }
}
