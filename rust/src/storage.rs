use std::path::PathBuf;

use anyhow::{Context, Result};

/// Blob storage abstraction. The ingestion pipeline writes each raw event to a
/// blob (source of truth) before queueing it for processing, mirroring how
/// Langfuse uses S3. Here the backend is the local filesystem so the binary has
/// no external object-store dependency.
#[derive(Clone)]
pub struct BlobStorage {
    root: PathBuf,
}

impl BlobStorage {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        BlobStorage { root: root.into() }
    }

    fn path_for(&self, key: &str) -> PathBuf {
        // Keys are slash-delimited logical paths; map straight onto the FS.
        let mut p = self.root.clone();
        for segment in key.split('/').filter(|s| !s.is_empty() && *s != ".." && *s != ".") {
            p.push(segment);
        }
        p
    }

    pub async fn put(&self, key: &str, bytes: Vec<u8>) -> Result<()> {
        let path = self.path_for(key);
        if let Some(parent) = path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .with_context(|| format!("create dir for blob {key}"))?;
        }
        tokio::fs::write(&path, bytes)
            .await
            .with_context(|| format!("write blob {key}"))?;
        Ok(())
    }

    pub async fn get(&self, key: &str) -> Result<Vec<u8>> {
        let path = self.path_for(key);
        tokio::fs::read(&path)
            .await
            .with_context(|| format!("read blob {key}"))
    }
}
