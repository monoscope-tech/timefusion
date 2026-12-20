use std::{
    cell::RefCell,
    fs,
    path::{Path, PathBuf},
};

use crate::wal::config::{BLOCKS_PER_FILE, LAST_MILLIS, MAX_FILE_SIZE, next_segment_millis, sanitize_namespace, wal_data_dir};

#[derive(Debug, Clone)]
pub(crate) struct WalPathManager {
    root: PathBuf,
}

impl WalPathManager {
    pub(crate) fn default() -> Self {
        let mut root = wal_data_dir();
        if let Some(key) = thread_namespace() {
            root.push(sanitize_namespace(&key));
        } else if let Ok(key) = std::env::var("WALRUS_INSTANCE_KEY") {
            root.push(sanitize_namespace(&key));
        }
        Self { root }
    }

    pub(crate) fn for_key(key: &str) -> Self {
        let mut root = wal_data_dir();
        root.push(sanitize_namespace(key));
        Self { root }
    }

    /// Root supplied by the caller instead of read from `WALRUS_DATA_DIR`.
    /// The env var is process-global, so two `Walrus` instances in one process
    /// (every concurrent test) otherwise share one WAL directory and corrupt
    /// each other's blocks.
    pub(crate) fn under(root: PathBuf) -> Self {
        Self { root }
    }

    pub(crate) fn ensure_root(&self) -> std::io::Result<()> {
        fs::create_dir_all(&self.root)
    }

    pub(crate) fn index_path(&self, file_name: &str) -> PathBuf {
        self.root.join(format!("{}_index.db", file_name))
    }

    pub(crate) fn segments(&self) -> std::io::Result<Vec<(u64, String)>> {
        self.ensure_root()?;
        let mut files = Vec::new();
        for entry in fs::read_dir(self.root())? {
            let entry = entry?;
            let Ok(ms) = entry.file_name().to_string_lossy().parse::<u64>() else { continue };
            if entry.file_type()?.is_file() {
                files.push((segment_base(ms)?, entry.path().to_string_lossy().into_owned()));
                LAST_MILLIS.fetch_max(ms, std::sync::atomic::Ordering::Relaxed);
            }
        }
        files.sort_unstable();
        Ok(files)
    }

    pub(crate) fn create_new_file(&self) -> std::io::Result<(u64, String)> {
        self.ensure_root()?;
        let ms = next_segment_millis();
        let path = self.root.join(ms.to_string());
        let base = segment_base(ms)?;
        let f = std::fs::File::create_new(&path)?;
        f.set_len(MAX_FILE_SIZE)?;

        // Sync file metadata (size, etc.) to disk
        f.sync_all()?;

        // CRITICAL for Linux: Sync parent directory to ensure directory entry is durable
        // Without this, the file might exist but not be visible in directory listing after crash
        let dir = std::fs::File::open(&self.root)?;
        dir.sync_all()?;

        Ok((base, path.to_string_lossy().into_owned()))
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }
}

// Position zero is origin. Reserve a stable range for each segment, even
// after earlier segments have been reclaimed or a block spans several slots.
fn segment_base(ms: u64) -> std::io::Result<u64> {
    ms.checked_add(1)
        .and_then(|n| n.checked_mul(BLOCKS_PER_FILE))
        .map(|end| end - BLOCKS_PER_FILE + 1)
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidData, "invalid WAL timestamp"))
}

thread_local! {
    static THREAD_NAMESPACE: RefCell<Option<String>> = const { RefCell::new(None) };
}

pub(crate) fn set_thread_namespace(key: &str) {
    THREAD_NAMESPACE.with(|tls| {
        *tls.borrow_mut() = Some(key.to_string());
    });
}

pub(crate) fn clear_thread_namespace() {
    THREAD_NAMESPACE.with(|tls| {
        tls.borrow_mut().take();
    });
}

pub(crate) fn thread_namespace() -> Option<String> {
    THREAD_NAMESPACE.with(|tls| tls.borrow().clone())
}
