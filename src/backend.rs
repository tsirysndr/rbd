// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use std::{fs::File, future::Future, io, os::unix::fs::FileExt, path::Path, sync::Arc};
use tokio::task::spawn_blocking;

/// One fixed-size export. Return the request buffer so the connection can reuse its allocation.
/// A successful write must be visible to subsequent reads. Flush makes acknowledged writes durable.
pub trait Backend: Send + Sync + 'static {
    fn size(&self) -> u64;
    fn writable(&self) -> bool;
    fn read(&self, offset: u64, buf: Vec<u8>) -> impl Future<Output = io::Result<Vec<u8>>> + Send;
    fn write(&self, offset: u64, buf: Vec<u8>) -> impl Future<Output = io::Result<Vec<u8>>> + Send;
    fn flush(&self) -> impl Future<Output = io::Result<()>> + Send;
}

pub struct FileBackend {
    file: Arc<File>,
    size: u64,
    writable: bool,
}

impl FileBackend {
    pub fn open(path: impl AsRef<Path>, writable: bool) -> io::Result<Self> {
        let file = File::options().read(true).write(writable).open(path)?;
        if writable {
            file.try_lock()?;
        } else {
            file.try_lock_shared()?;
        }
        let meta = file.metadata()?;
        if !meta.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a raw disk image",
            ));
        }
        Ok(Self {
            file: Arc::new(file),
            size: meta.len(),
            writable,
        })
    }
}

impl Backend for FileBackend {
    fn size(&self) -> u64 {
        self.size
    }
    fn writable(&self) -> bool {
        self.writable
    }
    async fn read(&self, offset: u64, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
        let file = self.file.clone();
        spawn_blocking(move || {
            file.read_exact_at(&mut buf, offset)?;
            Ok(buf)
        })
        .await?
    }
    async fn write(&self, offset: u64, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        let file = self.file.clone();
        spawn_blocking(move || {
            file.write_all_at(&buf, offset)?;
            Ok(buf)
        })
        .await?
    }
    async fn flush(&self) -> io::Result<()> {
        let file = self.file.clone();
        spawn_blocking(move || file.sync_data()).await?
    }
}
