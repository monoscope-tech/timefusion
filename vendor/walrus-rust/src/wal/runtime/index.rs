use std::{collections::HashMap, fs};

use rkyv::{Archive, Deserialize, Serialize};

use crate::wal::{config::checksum64, paths::WalPathManager};

#[derive(Archive, Deserialize, Serialize, Debug, Clone)]
#[archive(check_bytes)]
pub struct BlockPos {
    pub cur_block_idx: u64,
    pub cur_block_offset: u64,
}

pub struct WalIndex {
    store: HashMap<String, BlockPos>,
    path: String,
}

impl WalIndex {
    pub fn new(file_name: &str) -> std::io::Result<Self> {
        let paths = WalPathManager::default();
        Self::new_in(&paths, file_name)
    }

    pub(super) fn new_in(paths: &WalPathManager, file_name: &str) -> std::io::Result<Self> {
        paths.ensure_root()?;
        let path = paths.index_path(file_name);
        let store = match fs::read(&path) {
            Ok(bytes) => bytes
                .split_last_chunk::<8>()
                .filter(|(data, sum)| checksum64(data).to_le_bytes() == **sum)
                .and_then(|(data, _)| rkyv::from_bytes::<HashMap<String, BlockPos>>(data).ok())
                .unwrap_or_else(|| {
                    eprintln!("Invalid WAL cursor index at {}, replaying from origin", path.display());
                    HashMap::new()
                }),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => HashMap::new(),
            Err(e) => return Err(e),
        };

        Ok(Self { store, path: path.to_string_lossy().into_owned() })
    }

    pub fn set(&mut self, key: String, idx: u64, offset: u64) -> std::io::Result<()> {
        self.set_many([(key, idx, offset)])
    }

    pub(super) fn set_many(&mut self, positions: impl IntoIterator<Item = (String, u64, u64)>) -> std::io::Result<()> {
        let undo = positions
            .into_iter()
            .map(|(key, cur_block_idx, cur_block_offset)| {
                let old = self.store.insert(key.clone(), BlockPos { cur_block_idx, cur_block_offset });
                (key, old)
            })
            .collect::<Vec<_>>();
        self.persist().inspect_err(|_| {
            for (key, old) in undo.into_iter().rev() {
                if let Some(old) = old {
                    self.store.insert(key, old);
                } else {
                    self.store.remove(&key);
                }
            }
        })
    }

    pub fn get(&self, key: &str) -> Option<&BlockPos> {
        self.store.get(key)
    }

    pub fn remove(&mut self, key: &str) -> std::io::Result<Option<BlockPos>> {
        let Some((key, old)) = self.store.remove_entry(key) else { return Ok(None) };
        if let Err(e) = self.persist() {
            self.store.insert(key, old);
            return Err(e);
        }
        Ok(Some(old))
    }

    fn persist(&self) -> std::io::Result<()> {
        let tmp_path = format!("{}.tmp", self.path);
        let mut bytes =
            rkyv::to_bytes::<_, 256>(&self.store).map_err(|e| std::io::Error::new(std::io::ErrorKind::Other, format!("index serialize failed: {:?}", e)))?;

        bytes.extend_from_slice(&checksum64(&bytes).to_le_bytes());
        fs::write(&tmp_path, &bytes)?;
        fs::File::open(&tmp_path)?.sync_all()?;
        fs::rename(&tmp_path, &self.path)?;
        fs::File::open(std::path::Path::new(&self.path).parent().unwrap())?.sync_all()
    }
}
