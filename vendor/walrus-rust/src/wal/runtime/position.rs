//! Public position type + APIs added for TimeFusion's zero-replay-shutdown
//! work. Lets callers snapshot the current write tail per topic and later
//! set the persisted-read cursor directly to that position, atomically.
//!
//! Persist a segment and slot in both the sealed and active cases. A chain
//! index counts reclaimed blocks and is therefore only meaningful in memory.

use std::{collections::HashMap, io};

use super::{Walrus, allocator::FileStateTracker};

/// A position in the WAL for a single topic — `block_id` is the persistent
/// block identifier, `offset` is bytes consumed within that block.
///
/// `(0, 0)` is the sentinel meaning "origin / unread". A position obtained
/// from [`Walrus::current_position`] can be persisted by the caller (e.g.
/// to durable storage alongside downstream data) and later replayed via
/// [`Walrus::set_persisted_read_position`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WalPosition {
    pub block_id: u64,
    pub offset: u64,
}

impl WalPosition {
    pub const ORIGIN: WalPosition = WalPosition { block_id: 0, offset: 0 };

    pub fn is_origin(&self) -> bool {
        self.block_id == 0 && self.offset == 0
    }
}

impl Walrus {
    /// Snapshot the current write tail for `col_name`. Reading up to this
    /// position consumes exactly the entries currently durable for `col_name`.
    ///
    /// Returns [`WalPosition::ORIGIN`] if the column has never been written
    /// in this process. A column that was written in a *previous* process
    /// run but not yet in this one returns the chain tail (last sealed
    /// block's used offset), since the writer is created lazily on append.
    pub fn current_position(&self, col_name: &str) -> io::Result<WalPosition> {
        // Active writer present? Use its tail.
        if let Ok(map) = self.writers.read() {
            if let Some(w) = map.get(col_name) {
                let (block, written) = w.snapshot_block()?;
                return Ok(WalPosition { block_id: block.id, offset: written });
            }
        }

        // No active writer — column may exist in the recovered chain but
        // hasn't been appended to in this session. Use the last sealed
        // block's tail.
        if let Ok(map) = self.reader.data.read() {
            if let Some(info_arc) = map.get(col_name) {
                if let Ok(info) = info_arc.read() {
                    if let Some(last) = info.chain.last() {
                        return Ok(WalPosition { block_id: last.id, offset: last.used });
                    }
                }
            }
        }

        Ok(WalPosition::ORIGIN)
    }

    pub fn persisted_read_position(&self, col_name: &str) -> io::Result<Option<WalPosition>> {
        let index = self.read_offset_index.read().map_err(|_| io::Error::other("index lock poisoned"))?;
        Ok(index.get(col_name).map(|pos| WalPosition { block_id: pos.cur_block_idx, offset: pos.cur_block_offset }))
    }

    pub(super) fn persist_position(&self, col_name: &str, id: u64, offset: u64) -> io::Result<()> {
        self.read_offset_index.write().map_err(|_| io::Error::other("index lock poisoned"))?.set(col_name.to_owned(), id, offset)
    }

    // A snapshot or Delta watermark can outlive its segment. Only a
    // position on this topic may authorize reclaiming the sealed prefix.
    fn known_position(&self, col: &str, pos: WalPosition) -> io::Result<bool> {
        if pos.is_origin() {
            return Ok(true);
        }
        let tail = self.current_position(col)?;
        if tail.is_origin() {
            return Ok(true);
        }
        if pos.block_id == tail.block_id {
            return Ok(pos.offset <= tail.offset);
        }
        let reader = self.reader.info(col)?;
        let info = reader.read().map_err(|_| io::Error::other("column lock poisoned"))?;
        Ok(info.sealed_index(pos.block_id).is_some_and(|i| pos.offset <= info.chain[i].used))
    }

    pub fn set_persisted_read_position(&self, col_name: &str, pos: WalPosition) -> io::Result<()> {
        self.set_read_positions(HashMap::from([(col_name.to_owned(), pos)]), true).map(drop)
    }

    /// Save a flush or rewind in one atomic index replacement. Compare and
    /// advance under the same lock so concurrent flushes cannot undo progress.
    pub fn set_read_positions(&self, mut updates: HashMap<String, WalPosition>, allow_rewind: bool) -> io::Result<usize> {
        for (col, pos) in &mut updates {
            if !self.known_position(col, *pos)? {
                *pos = WalPosition::ORIGIN;
            }
        }
        let mut index = self.read_offset_index.write().map_err(|_| io::Error::other("index lock poisoned"))?;
        if !allow_rewind {
            updates.retain(|col, pos| index.get(col).map_or(!pos.is_origin(), |p| (p.cur_block_idx, p.cur_block_offset) < (pos.block_id, pos.offset)));
        }
        if updates.is_empty() {
            return Ok(0);
        }
        index.set_many(updates.iter().map(|(key, pos)| (key.clone(), pos.block_id, pos.offset)))?;
        drop(index);
        for (col, pos) in &updates {
            self.reset_reader(col, *pos);
        }
        Ok(updates.len())
    }

    /// Re-evaluate every tracked file's delete-eligibility and ask the
    /// background worker to run its deletion sweep immediately instead of
    /// waiting for the fsync or periodic 1000-tick cadence. The re-evaluation
    /// matters as much as the sweep: a
    /// checkpoint-time `flush_check` can race `set_fully_allocated` /
    /// block-unlock and miss the enqueue, and its built-in retry only fires
    /// on a future checkpoint of the same file — which never comes after a
    /// final cursor fast-forward (e.g. a boot's cursor restore over a fully
    /// consumed backlog). Safe to call at any time — deletion still happens
    /// on the worker thread with the mmap/fd pool dropped first.
    pub fn request_reclaim_sweep(&self) -> u64 {
        for path in FileStateTracker::all_paths() {
            super::allocator::flush_check(path);
        }
        let epoch = super::SWEEP_REQUEST_EPOCH.fetch_add(1, std::sync::atomic::Ordering::AcqRel) + 1;
        super::SWEEP_NOW.store(true, std::sync::atomic::Ordering::Release);
        if let Some(thread) = super::DELETION_THREAD.get() {
            thread.unpark();
        }
        epoch
    }

    /// True after the deletion worker has processed the requested sweep.
    pub fn reclaim_sweep_complete(&self, epoch: u64) -> bool {
        super::SWEEP_COMPLETE_EPOCH.load(std::sync::atomic::Ordering::Acquire) >= epoch
    }

    /// Test/diagnostic accessor: every tracked file's reclaim state as
    /// `(path, locked, checkpointed, total, fully_allocated)`.
    #[doc(hidden)]
    pub fn file_reclaim_states() -> Vec<(String, u16, u16, u16, bool)> {
        FileStateTracker::all_paths().into_iter().filter_map(|p| FileStateTracker::get_state_snapshot(&p).map(|(l, c, t, f)| (p, l, c, t, f))).collect()
    }

    /// Test/diagnostic accessor: per-block file accounting for the file
    /// owning `block_id`. Returns `(checkpointed, total)` block counts on
    /// that file — file becomes eligible for deletion when
    /// `checkpointed >= total` (and unlocked, fully allocated). Useful for
    /// regression tests covering the cursor fast-forward → file-reclaim
    /// path; not part of normal runtime use.
    // test-only: kept `pub` so cross-crate regression tests in tests/position.rs
    // can probe file-level checkpoint counts after fast-forward.
    #[doc(hidden)]
    pub fn block_file_checkpoint_state(block_id: u64) -> Option<(u16, u16)> {
        let path = FileStateTracker::path_for_block(block_id)?;
        FileStateTracker::get_state_snapshot(&path).map(|(_l, c, t, _f)| (c, t))
    }

    /// Rehydrate on the next read. A fast-forward bypasses normal read-side
    /// checkpointing. Only visit newly passed sealed blocks, after index sync.
    fn reset_reader(&self, col_name: &str, pos: WalPosition) {
        let Ok(map) = self.reader.data.read() else { return };
        let Some(info_arc) = map.get(col_name).cloned() else { return };
        drop(map);
        let Ok(mut info) = info_arc.write() else { return };
        while let Some(block) = info.chain.get(info.checkpointed) {
            if block.id > pos.block_id || (block.id == pos.block_id && pos.offset < block.used) {
                break;
            }
            FileStateTracker::checkpoint(block);
            info.checkpointed += 1;
        }
        info.hydrated_from_index = false;
        info.cur_block_idx = 0;
        info.cur_block_offset = 0;
        info.tail_block_id = 0;
        info.tail_offset = 0;
    }
}
