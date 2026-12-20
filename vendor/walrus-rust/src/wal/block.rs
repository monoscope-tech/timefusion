use std::sync::Arc;

use rkyv::{Archive, Deserialize, Serialize};

use crate::wal::{
    config::{PREFIX_META_SIZE, checksum64, debug_print},
    storage::{SharedMmap, SharedMmapKeeper},
};

#[derive(Clone, Debug)]
pub struct Entry {
    pub data: Vec<u8>,
}

#[derive(Archive, Deserialize, Serialize, Debug)]
#[archive(check_bytes)]
pub(crate) struct Metadata {
    pub(crate) read_size: usize,
    pub(crate) owned_by: String,
    pub(crate) next_block_start: u64,
    pub(crate) checksum: u64,
}

impl Metadata {
    pub(crate) fn decode(header: &[u8]) -> std::io::Result<Option<Self>> {
        let len = u16::from_le_bytes([header[0], header[1]]) as usize;
        let invalid = || std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid WAL entry header");
        if len == 0 {
            return if header.iter().all(|b| *b == 0) { Ok(None) } else { Err(invalid()) };
        }
        let mut bytes = rkyv::AlignedVec::new();
        bytes.extend_from_slice(header.get(2..2 + len).ok_or_else(invalid)?);
        let meta = rkyv::from_bytes::<Metadata>(&bytes).map_err(|_| invalid())?;
        Ok(Some(meta))
    }
}

#[derive(Clone, Debug)]
pub struct Block {
    pub(crate) id: u64,
    pub(crate) file_path: String,
    pub(crate) offset: u64,
    pub(crate) limit: u64,
    pub(crate) used: u64,
}

impl Block {
    /// This block's file handle, looked up per access: a block never owns one,
    /// so a released (deleted) file is not pinned open by blocks still chained.
    pub(crate) fn mmap(&self) -> std::io::Result<Arc<SharedMmap>> {
        SharedMmapKeeper::get_mmap_arc(&self.file_path)
    }

    pub(crate) fn flush(&self) -> std::io::Result<()> {
        self.mmap()?.flush()
    }

    pub(crate) fn write(&self, in_block_offset: u64, data: &[u8], owned_by: &str, next_block_start: u64) -> std::io::Result<()> {
        debug_assert!(in_block_offset + (data.len() as u64 + PREFIX_META_SIZE as u64) <= self.limit);

        let new_meta = Metadata { read_size: data.len(), owned_by: owned_by.to_string(), next_block_start, checksum: checksum64(data) };

        let meta_bytes =
            rkyv::to_bytes::<_, 256>(&new_meta).map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, format!("serialize metadata failed: {:?}", e)))?;
        if meta_bytes.len() > PREFIX_META_SIZE - 2 {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "metadata too large"));
        }

        let mut meta_buffer = vec![0u8; PREFIX_META_SIZE];
        // Store actual length in first 2 bytes (little endian)
        meta_buffer[0] = (meta_bytes.len() & 0xFF) as u8;
        meta_buffer[1] = ((meta_bytes.len() >> 8) & 0xFF) as u8;
        // Copy actual metadata starting at byte 2
        meta_buffer[2..2 + meta_bytes.len()].copy_from_slice(&meta_bytes);

        // Combine and write
        let mut combined = Vec::with_capacity(PREFIX_META_SIZE + data.len());
        combined.extend_from_slice(&meta_buffer);
        combined.extend_from_slice(data);

        let file_offset = self.offset + in_block_offset;
        self.mmap()?.write(file_offset as usize, &combined)
    }

    /// Recovered files are immutable. Pin the original inode before skipping
    /// damage, so normal reclamation cannot destroy the evidence.
    pub(crate) fn quarantine(&self, at: u64) -> std::io::Result<()> {
        use std::{fs, os::unix::fs::MetadataExt, path::Path};
        let path = Path::new(&self.file_path);
        let root = path.parent().expect("segment belongs to a WAL directory");
        let dir = root.join("quarantine").join("segments");
        fs::create_dir_all(&dir)?;
        let dest = dir.join(path.file_name().unwrap()).with_extension("bin");
        if let Err(e) = fs::hard_link(path, &dest) {
            if e.kind() != std::io::ErrorKind::AlreadyExists {
                return Err(e);
            }
            let identity = |m: fs::Metadata| (m.dev(), m.ino());
            if identity(fs::metadata(path)?) != identity(fs::symlink_metadata(&dest)?) {
                return Err(e);
            }
        }
        for parent in dir.ancestors().take(3) {
            fs::File::open(parent)?.sync_all()?;
        }
        eprintln!("WAL corruption at {} byte {}, preserved in {}", self.file_path, self.offset + at, dest.display());
        Ok(())
    }

    pub(crate) fn metadata(&self, in_block_offset: u64) -> std::io::Result<Option<Metadata>> {
        let Some(remaining) = self.limit.checked_sub(in_block_offset + PREFIX_META_SIZE as u64) else { return Ok(None) };
        let mut header = [0; PREFIX_META_SIZE];
        self.mmap()?.read((self.offset + in_block_offset) as usize, &mut header)?;
        let Some(meta) = Metadata::decode(&header)? else { return Ok(None) };
        if meta.read_size as u64 > remaining {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "WAL entry exceeds block"));
        }
        Ok(Some(meta))
    }

    pub(crate) fn read(&self, in_block_offset: u64) -> std::io::Result<(Entry, usize)> {
        let meta = self.metadata(in_block_offset)?.ok_or_else(|| std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "empty WAL header"))?;
        let actual_entry_size = meta.read_size;
        let file_offset = self.offset + in_block_offset;
        let mmap = self.mmap()?;

        // Read the actual data
        let new_offset = file_offset + PREFIX_META_SIZE as u64;
        let mut ret_buffer = vec![0; actual_entry_size];
        mmap.read(new_offset as usize, &mut ret_buffer)?;

        // Verify checksum
        let expected = meta.checksum;
        if checksum64(&ret_buffer) != expected {
            debug_print!("[reader] checksum mismatch; skipping corrupted entry at offset={} in file={}, block_id={}", in_block_offset, self.file_path, self.id);
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, "checksum mismatch, data corruption detected"));
        }

        let consumed = PREFIX_META_SIZE + actual_entry_size;
        Ok((Entry { data: ret_buffer }, consumed))
    }

    pub(crate) fn zero_range(&self, in_block_offset: u64, size: u64) -> std::io::Result<()> {
        // Zero a small region within this block; used to invalidate headers on rollback
        // Caller ensures size is reasonable (typically PREFIX_META_SIZE)
        let len = size as usize;
        if len == 0 {
            return Ok(());
        }
        let zeros = vec![0u8; len];
        let file_offset = self.offset + in_block_offset;
        self.mmap()?.write(file_offset as usize, &zeros)
    }
}
