use std::io;
#[cfg(target_os = "linux")]
use std::os::unix::io::AsRawFd;
#[cfg(target_os = "linux")]
use std::sync::atomic::Ordering;

#[cfg(target_os = "linux")]
use io_uring;

use super::{ReadConsistency, Walrus, allocator::FileStateTracker, position::WalPosition, reader::ColReaderInfo};
#[cfg(target_os = "linux")]
use crate::wal::config::USE_FD_BACKEND;
use crate::wal::{
    block::{Block, Entry, Metadata},
    config::{MAX_BATCH_ENTRIES, PREFIX_META_SIZE, checksum64},
};

impl Walrus {
    // A rotating writer acquires the column lock. Snapshot it before locking the reader.
    fn active_block(&self, col: &str) -> io::Result<Option<(Block, u64)>> {
        let writer = self.writers.read().map_err(|_| io::Error::other("writers lock poisoned"))?.get(col).cloned();
        writer.map(|w| w.snapshot_block()).transpose()
    }

    fn hydrate_reader(&self, col: &str, info: &mut ColReaderInfo, active: &Option<(Block, u64)>) -> io::Result<()> {
        if !info.hydrated_from_index {
            let index = self.read_offset_index.read().map_err(|_| io::Error::other("index lock poisoned"))?;
            if let Some(pos) = index.get(col) {
                info.restore(pos, active.as_ref().map(|(b, n)| (b.id, *n)));
            }
            info.hydrated_from_index = true;
        }
        Ok(())
    }

    /// Read the next entry, discarding its position. Thin wrapper over
    /// [`Self::read_next_with_position`] for callers that don't need the
    /// entry's WAL position (the common case).
    pub fn read_next(&self, col_name: &str, checkpoint: bool) -> io::Result<Option<Entry>> {
        Ok(self.read_next_with_position(col_name, checkpoint)?.map(|(entry, _)| entry))
    }

    /// Like [`Self::read_next`] but also returns the [`WalPosition`] of the
    /// returned entry — the position *before* it was consumed, i.e. setting the
    /// read cursor back to it via [`Self::set_persisted_read_position`] would
    /// re-read exactly this entry. Used by WAL replay to pin buffered data at
    /// its real WAL position so a crash mid-replay can resume rather than
    /// re-read the whole log.
    pub fn read_next_with_position(&self, col_name: &str, checkpoint: bool) -> io::Result<Option<(Entry, WalPosition)>> {
        self.read_next_with_position_inner(col_name, checkpoint, checkpoint)
    }

    /// Advance the in-memory read head without persisting the cursor index.
    ///
    /// This is intended for a caller that owns a separate durable replay
    /// transaction/rewind marker and will explicitly persist its final cursor.
    /// A process crash therefore replays from that marker instead of trusting
    /// this volatile head, avoiding one index fsync per replayed entry.
    pub fn read_next_volatile_with_position(&self, col_name: &str) -> io::Result<Option<(Entry, WalPosition)>> {
        self.read_next_with_position_inner(col_name, true, false)
    }

    fn read_next_with_position_inner(&self, col_name: &str, checkpoint: bool, persist_checkpoint: bool) -> io::Result<Option<(Entry, WalPosition)>> {
        let active = self.active_block(col_name)?;
        let info_arc = self.reader.info(col_name)?;
        let mut info = info_arc.write().map_err(|_| io::Error::other("column lock poisoned"))?;
        self.hydrate_reader(col_name, &mut info, &active)?;
        loop {
            let (block, off, sealed) = if let Some(block) = info.chain.get(info.cur_block_idx) {
                if info.cur_block_offset >= block.used {
                    if persist_checkpoint && info.reads_since_persist == 0 {
                        FileStateTracker::checkpoint(block);
                    }
                    info.cur_block_idx += 1;
                    info.cur_block_offset = 0;
                    continue;
                }
                (block, info.cur_block_offset, true)
            } else {
                let Some((block, written)) = &active else {
                    return Ok(None);
                };
                let off = if info.tail_block_id == block.id { info.tail_offset } else { 0 };
                if off >= *written || info.chain.last().is_some_and(|b| b.id >= block.id) {
                    return Ok(None);
                }
                (block, off, false)
            };
            let pos = WalPosition { block_id: block.id, offset: off };
            let (entry, consumed) = match block.read(off) {
                Ok(result) => result,
                Err(e) if sealed && e.kind() == io::ErrorKind::InvalidData => {
                    block.quarantine(off)?;
                    let Some(meta) = block.metadata(off)? else {
                        return Err(e);
                    };
                    info.cur_block_offset += PREFIX_META_SIZE as u64 + meta.read_size as u64;
                    continue;
                }
                Err(e) => return Err(e),
            };
            if checkpoint {
                let end = off + consumed as u64;
                if persist_checkpoint {
                    let every = match self.read_consistency {
                        ReadConsistency::StrictlyAtOnce => 1,
                        ReadConsistency::AtLeastOnce { persist_every } => persist_every.max(1),
                    };
                    if info.reads_since_persist >= every - 1 {
                        self.persist_position(col_name, pos.block_id, end)?;
                        info.reads_since_persist = 0;
                    } else {
                        info.reads_since_persist += 1;
                    }
                }
                if sealed {
                    info.cur_block_offset = end;
                } else {
                    info.tail_block_id = pos.block_id;
                    info.tail_offset = end;
                }
            }
            return Ok(Some((entry, pos)));
        }
    }

    pub fn batch_read_for_topic(&self, col_name: &str, max_bytes: usize, checkpoint: bool) -> io::Result<Vec<Entry>> {
        // Helper struct for read planning
        struct ReadPlan {
            blk: Block,
            start: u64,
            end: u64,
            is_tail: bool,
            chain_idx: Option<usize>,
        }

        let writer_snapshot = self.active_block(col_name)?;
        let info_arc = self.reader.info(col_name)?;
        let mut info = info_arc.write().map_err(|_| io::Error::other("column lock poisoned"))?;
        self.hydrate_reader(col_name, &mut info, &writer_snapshot)?;

        // 2) Build read plan up to byte and entry limits
        let mut plan: Vec<ReadPlan> = Vec::new();
        let mut planned_bytes: usize = 0;
        let chain_len_at_plan = info.chain.len();
        let mut cur_idx = info.cur_block_idx;
        let mut cur_off = info.cur_block_offset;

        while cur_idx < info.chain.len() && planned_bytes < max_bytes {
            let block = info.chain[cur_idx].clone();
            if cur_off >= block.used {
                if checkpoint && matches!(self.read_consistency, ReadConsistency::StrictlyAtOnce) {
                    FileStateTracker::checkpoint(&block);
                }
                cur_idx += 1;
                cur_off = 0;
                continue;
            }

            let end = block.used.min(cur_off + (max_bytes - planned_bytes) as u64);
            if end > cur_off {
                plan.push(ReadPlan { blk: block.clone(), start: cur_off, end, is_tail: false, chain_idx: Some(cur_idx) });
                planned_bytes += (end - cur_off) as usize;
            }
            cur_idx += 1;
            cur_off = 0;
        }

        // Plan tail if we're at the end of sealed chain
        if cur_idx >= chain_len_at_plan {
            if let Some((active_block, written)) = writer_snapshot.filter(|(active, _)| info.chain.last().is_none_or(|b| b.id < active.id)) {
                // Use in-memory tail progress if available for this block
                let tail_start = if info.tail_block_id == active_block.id { info.tail_offset } else { 0 };
                if tail_start < written {
                    let end = written; // read up to current writer offset
                    plan.push(ReadPlan { blk: active_block.clone(), start: tail_start, end, is_tail: true, chain_idx: None });
                }
            }
        }

        if plan.is_empty() {
            return Ok(Vec::new());
        }

        // Hold lock across IO/parse for StrictlyAtOnce to avoid duplicate consumption
        let hold_lock_during_io = matches!(self.read_consistency, ReadConsistency::StrictlyAtOnce);
        // Manage the guard explicitly to satisfy the borrow checker
        let mut info_opt = Some(info);
        if !hold_lock_during_io {
            // Release lock for AtLeastOnce before IO
            drop(info_opt.take().unwrap());
        }

        // 3) Read ranges via io_uring (FD backend) or mmap
        #[cfg(target_os = "linux")]
        let buffers = if USE_FD_BACKEND.load(Ordering::Relaxed) && crate::wal::config::io_uring_available() {
            // io_uring path
            let ring_size = (plan.len() + 64).min(4096) as u32;
            let mut ring = io_uring::IoUring::new(ring_size).map_err(|e| io::Error::new(io::ErrorKind::Other, format!("io_uring init failed: {}", e)))?;

            let mut temp_buffers: Vec<Vec<u8>> = vec![Vec::new(); plan.len()];
            let mut expected_sizes: Vec<usize> = vec![0; plan.len()];
            // Kept until submit_and_wait returns: the raw fds handed to the kernel must stay open.
            let handles = plan.iter().map(|read_plan| read_plan.blk.mmap()).collect::<io::Result<Vec<_>>>()?;

            for (plan_idx, read_plan) in plan.iter().enumerate() {
                let size = (read_plan.end - read_plan.start) as usize;
                expected_sizes[plan_idx] = size;
                let mut buffer = vec![0u8; size];
                let file_offset = read_plan.blk.offset + read_plan.start;

                let fd = if let Some(fd_backend) = handles[plan_idx].storage().as_fd() {
                    io_uring::types::Fd(fd_backend.file().as_raw_fd())
                } else {
                    return Err(io::Error::new(io::ErrorKind::Unsupported, "batch reads require FD backend when io_uring is enabled"));
                };

                let read_op = io_uring::opcode::Read::new(fd, buffer.as_mut_ptr(), size as u32).offset(file_offset).build().user_data(plan_idx as u64);

                temp_buffers[plan_idx] = buffer;

                unsafe {
                    ring.submission().push(&read_op).map_err(|e| io::Error::new(io::ErrorKind::Other, format!("io_uring push failed: {}", e)))?;
                }
            }

            // Submit and wait for all reads
            ring.submit_and_wait(plan.len())?;

            // Process completions and validate read lengths
            for _ in 0..plan.len() {
                if let Some(cqe) = ring.completion().next() {
                    let plan_idx = cqe.user_data() as usize;
                    let got = cqe.result();
                    if got < 0 {
                        return Err(io::Error::new(io::ErrorKind::Other, format!("io_uring read failed: {}", got)));
                    }
                    if (got as usize) != expected_sizes[plan_idx] {
                        return Err(io::Error::new(
                            io::ErrorKind::UnexpectedEof,
                            format!("short read: got {} bytes, expected {}", got, expected_sizes[plan_idx]),
                        ));
                    }
                }
            }

            temp_buffers
        } else {
            plan.iter()
                .map(|read_plan| {
                    let mut buffer = vec![0u8; (read_plan.end - read_plan.start) as usize];
                    read_plan.blk.mmap()?.read((read_plan.blk.offset + read_plan.start) as usize, &mut buffer)?;
                    Ok(buffer)
                })
                .collect::<io::Result<_>>()?
        };

        #[cfg(not(target_os = "linux"))]
        let buffers: Vec<Vec<u8>> = plan
            .iter()
            .map(|read_plan| {
                let mut buffer = vec![0u8; (read_plan.end - read_plan.start) as usize];
                read_plan.blk.mmap()?.read((read_plan.blk.offset + read_plan.start) as usize, &mut buffer)?;
                Ok(buffer)
            })
            .collect::<io::Result<_>>()?;

        // 4) Parse entries from buffers in plan order
        let mut entries = Vec::new();
        let mut total_data_bytes = 0usize;
        let mut final_block_idx = 0usize;
        let mut final_block_offset = 0u64;
        let mut final_tail_block_id = 0u64;
        let mut final_tail_offset = 0u64;
        let mut entries_parsed = 0u32;
        let mut saw_tail = false;

        for (plan_idx, read_plan) in plan.iter().enumerate() {
            if entries.len() >= MAX_BATCH_ENTRIES {
                break;
            }
            let buffer = &buffers[plan_idx];
            let mut buf_offset = 0usize;

            while buf_offset < buffer.len() {
                if entries.len() >= MAX_BATCH_ENTRIES {
                    break;
                }
                // Try to read metadata header
                if buf_offset + PREFIX_META_SIZE > buffer.len() {
                    break; // Not enough data for header
                }

                let Some(meta) = Metadata::decode(&buffer[buf_offset..buf_offset + PREFIX_META_SIZE])? else {
                    break;
                };
                let data_size = meta.read_size;
                if data_size > buffer.len() - buf_offset - PREFIX_META_SIZE {
                    break;
                }
                let entry_consumed = PREFIX_META_SIZE + data_size;

                // Enforce byte budget on payload bytes, but always allow at least one entry.
                let next_total = total_data_bytes.checked_add(data_size).unwrap_or(usize::MAX);
                if next_total > max_bytes && !entries.is_empty() {
                    break;
                }

                // Extract and verify data
                let data_start = buf_offset + PREFIX_META_SIZE;
                let data_end = data_start + data_size;
                let data_slice = &buffer[data_start..data_end];

                // Verify checksum
                if checksum64(data_slice) != meta.checksum {
                    return Err(io::Error::new(io::ErrorKind::InvalidData, "checksum mismatch in batch read"));
                }

                // Add to results
                entries.push(Entry { data: data_slice.to_vec() });
                total_data_bytes = next_total;
                entries_parsed += 1;

                // Update position tracking
                let in_block_offset = read_plan.start + buf_offset as u64 + entry_consumed as u64;

                if read_plan.is_tail {
                    saw_tail = true;
                    final_tail_block_id = read_plan.blk.id;
                    final_tail_offset = in_block_offset;
                } else if let Some(idx) = read_plan.chain_idx {
                    final_block_idx = idx;
                    final_block_offset = in_block_offset;
                }

                buf_offset += entry_consumed;
            }
        }

        if checkpoint && entries_parsed > 0 {
            let mut info = match info_opt {
                Some(guard) => guard,
                None => info_arc.write().map_err(|_| io::Error::other("column lock poisoned"))?,
            };
            match self.read_consistency {
                ReadConsistency::StrictlyAtOnce => {
                    let (id, offset) = if saw_tail { (final_tail_block_id, final_tail_offset) } else { (info.chain[final_block_idx].id, final_block_offset) };
                    self.persist_position(col_name, id, offset)?;
                }
                ReadConsistency::AtLeastOnce { persist_every } => {
                    // A batch contributes up to the next single-read checkpoint.
                    info.reads_since_persist = info.reads_since_persist.saturating_add(entries_parsed).min(persist_every.saturating_sub(1));
                }
            }
            if saw_tail {
                info.cur_block_idx = chain_len_at_plan;
                info.cur_block_offset = 0;
                info.tail_block_id = final_tail_block_id;
                info.tail_offset = final_tail_offset;
            } else {
                info.cur_block_idx = final_block_idx;
                info.cur_block_offset = final_block_offset;
            }
        }

        Ok(entries)
    }
}
