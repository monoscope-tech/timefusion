use std::{
    collections::HashMap,
    io,
    sync::{Arc, RwLock},
};

use super::index::BlockPos;
use crate::wal::block::Block;

#[derive(Debug, Default)]
pub(super) struct ColReaderInfo {
    pub(super) chain: Vec<Block>,
    /// Monotone even on a reader rewind, just like the per-block checkpoint bits.
    pub(super) checkpointed: usize,
    pub(super) cur_block_idx: usize,
    pub(super) cur_block_offset: u64,
    pub(super) reads_since_persist: u32,
    // In-memory progress for tail (active writer block). This allows AtLeastOnce
    // to advance between reads within a single process without persisting every time.
    pub(super) tail_block_id: u64,
    pub(super) tail_offset: u64,
    // Ensure we only hydrate from persisted index once per process per column
    pub(super) hydrated_from_index: bool,
}

impl ColReaderInfo {
    pub(super) fn sealed_index(&self, id: u64) -> Option<usize> {
        let i = self.chain.partition_point(|b| b.id < id);
        self.chain.get(i).filter(|b| b.id == id).map(|_| i)
    }

    /// A persisted tail can now be sealed, still active, or unrecognizable
    /// after a restart. In the last case replay from the beginning.
    pub(super) fn restore(&mut self, pos: &BlockPos, active: Option<(u64, u64)>) {
        let id = pos.cur_block_idx;
        let offset = pos.cur_block_offset;
        match self.sealed_index(id) {
            Some(i) if offset <= self.chain[i].used => {
                self.cur_block_idx = i;
                self.cur_block_offset = offset;
            }
            None if active.is_some_and(|(current, written)| id == current && offset <= written) => {
                self.cur_block_idx = self.chain.len();
                self.cur_block_offset = 0;
                self.tail_block_id = id;
                self.tail_offset = offset;
            }
            _ => {
                self.cur_block_idx = 0;
                self.cur_block_offset = 0;
            }
        }
    }
}

pub(super) struct Reader {
    pub(super) data: RwLock<HashMap<String, Arc<RwLock<ColReaderInfo>>>>,
}

impl Reader {
    pub(super) fn new() -> Self {
        Self { data: RwLock::new(HashMap::new()) }
    }

    pub(super) fn info(&self, col: &str) -> io::Result<Arc<RwLock<ColReaderInfo>>> {
        if let Some(info) = self.data.read().map_err(|_| io::Error::other("reader map read lock poisoned"))?.get(col) {
            return Ok(info.clone());
        }
        let mut map = self.data.write().map_err(|_| io::Error::other("reader map write lock poisoned"))?;
        Ok(map.entry(col.to_owned()).or_default().clone())
    }

    pub(super) fn append_block_to_chain(&self, col: &str, block: Block) -> io::Result<()> {
        let info = self.info(col)?;
        let mut info = info.write().map_err(|_| io::Error::other("col info write lock poisoned"))?;
        if info.tail_block_id == block.id {
            info.cur_block_idx = info.chain.len();
            info.cur_block_offset = info.tail_offset.min(block.used);
        }
        info.chain.push(block);
        Ok(())
    }
}
