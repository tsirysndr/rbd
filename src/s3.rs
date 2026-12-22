// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

mod cache;
mod journal;
mod prefetch;
use crate::{Backend, readahead::Readahead};
use bytes::Bytes;
use futures_util::{StreamExt, stream::FuturesUnordered};
pub use journal::JournalBackend;
use object_store::{
    ObjectStore, PutMode, UpdateVersion,
    aws::{AmazonS3Builder, S3ConditionalPut},
    path::Path,
};
use std::{io, ops::Range, sync::Arc};
use tokio::{
    sync::{Mutex, Semaphore},
    task::AbortHandle,
};

// Part of the on-disk format. Changing the chunk size requires a new version.
const MAGIC: &[u8; 8] = b"UKS3VOL1";
const CHUNK: usize = 64 * 1024;

// Direct-mapped, per-volume cache: 64 MiB of clean payload at most.
// Holding the slot lock across I/O also coalesces simultaneous cache misses.
const CACHE_SLOTS: usize = 1024;
const FETCH_WINDOW: usize = 16;
const BOOT_CHUNKS: usize = 32;
/// Readahead starts at 4 chunks (256 KiB) and grows to 64 (4 MiB) while reads stay sequential.
const READAHEAD_INITIAL: u64 = 4;
const READAHEAD_MAX: u64 = 64;
/// Concurrent speculative downloads, apart from the demand window.
const READAHEAD_WINDOW: usize = 8;

enum Chunk {
    Hole,
    Data(Bytes, UpdateVersion),
}
type Slot = Option<(u64, Chunk)>;

/// A sparse, write-through volume under one bucket prefix.
/// What a chunk fetch needs, shared with readahead tasks.
struct Fetcher {
    store: Arc<dyn ObjectStore>,
    chunks: Path,
    cache: Vec<Mutex<Slot>>,
    downloads: Semaphore,
    speculative: Semaphore,
    persistent: Option<cache::DiskCache>,
    /// Readahead tasks, aborted when the backend goes away so that they do
    /// not keep its cache directory locked.
    tasks: std::sync::Mutex<Vec<AbortHandle>>,
}

impl Drop for S3Backend {
    fn drop(&mut self) {
        for task in self.fetcher.tasks.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

pub struct S3Backend {
    fetcher: Arc<Fetcher>,
    size: u64,
    writable: bool,
    boot_reads: Option<prefetch::StartupReads>,
    readahead: Option<Readahead>,
}

impl S3Backend {
    /// Open an existing volume, or exclusively create a blank one with the given byte size.
    pub async fn open(uri: &str, writable: bool, create_size: Option<u64>) -> io::Result<Self> {
        let (bucket, prefix) = uri
            .strip_prefix("s3://")
            .and_then(|s| s.split_once('/'))
            .filter(|(b, p)| !b.is_empty() && !p.trim_matches('/').is_empty())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected s3://bucket/volume-prefix",
                )
            })?;
        let path = Path::parse(prefix).map_err(io::Error::other)?;
        let store = AmazonS3Builder::from_env()
            .with_bucket_name(bucket)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()?;
        Self::open_store(Arc::new(store), path, writable, create_size).await
    }

    async fn open_store(
        store: Arc<dyn ObjectStore>,
        prefix: Path,
        writable: bool,
        create_size: Option<u64>,
    ) -> io::Result<Self> {
        let manifest = prefix.child("volume");
        let meta = if let Some(size) = create_size {
            if !writable || size == 0 || size % 512 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "creation requires --write and a positive size divisible by 512",
                ));
            }
            // Refuse an existing volume even on endpoints that ignore conditional
            // PUT. The create-only PUT below closes the race on AWS S3 and R2.
            match store.head(&manifest).await {
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "volume already exists",
                    ));
                }
                Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => return Err(error.into()),
            }
            let mut bytes = [0; 32];
            bytes[..8].copy_from_slice(MAGIC);
            bytes[8..16].copy_from_slice(&size.to_be_bytes());
            getrandom::fill(&mut bytes[16..]).map_err(io::Error::other)?;
            store
                .put_opts(&manifest, bytes.to_vec().into(), PutMode::Create.into())
                .await?;
            bytes
        } else {
            let result = store.get(&manifest).await?;
            if result.meta.size != 32 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "invalid volume manifest size",
                ));
            }
            result
                .bytes()
                .await?
                .as_ref()
                .try_into()
                .map_err(|_| io::ErrorKind::InvalidData)?
        };
        let size = u64::from_be_bytes(meta[8..16].try_into().unwrap());
        if &meta[..8] != MAGIC || size == 0 || size % 512 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid UKS3VOL1 volume manifest",
            ));
        }
        let id = u128::from_be_bytes(meta[16..].try_into().unwrap());
        Ok(Self {
            fetcher: Arc::new(Fetcher {
                store,
                chunks: prefix.child(format!("{id:032x}")),
                cache: (0..CACHE_SLOTS).map(|_| Mutex::new(None)).collect(),
                downloads: Semaphore::new(FETCH_WINDOW),
                speculative: Semaphore::new(READAHEAD_WINDOW),
                persistent: None,
                tasks: Default::default(),
            }),
            size,
            writable,
            boot_reads: Default::default(),
            readahead: Some(Readahead::new(READAHEAD_INITIAL, READAHEAD_MAX)),
        })
    }

    /// Serve only what is asked for; no speculative downloads on sequential reads.
    pub fn without_readahead(mut self) -> Self {
        self.readahead = None;
        self
    }

    pub async fn with_read_cache(self, dir: &std::path::Path, bytes: u64) -> io::Result<Self> {
        self.with_read_cache_options(dir, bytes, true).await
    }

    pub async fn with_read_cache_options(
        mut self,
        dir: &std::path::Path,
        bytes: u64,
        prefetch: bool,
    ) -> io::Result<Self> {
        if !self.writable {
            return Err(io::Error::other(
                "persistent cache requires the sole writable provider",
            ));
        }
        let fetcher =
            Arc::get_mut(&mut self.fetcher).expect("no readahead before the cache is attached");
        let (cache, empty) =
            cache::DiskCache::open(dir, bytes, fetcher.store.as_ref(), &fetcher.chunks).await?;
        fetcher.persistent = Some(cache);
        if prefetch && empty {
            self.boot_reads = Some(
                prefetch::StartupReads::start(
                    self.fetcher.store.clone(),
                    &self.fetcher.chunks,
                    self.size.div_ceil(CHUNK as u64),
                    BOOT_CHUNKS.min((bytes / CHUNK as u64) as usize),
                )
                .await,
            );
        }
        Ok(self)
    }

    fn check_range(&self, offset: u64, len: usize) -> io::Result<()> {
        if offset > self.size || len as u64 > self.size - offset {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn key(&self, index: u64) -> Path {
        self.fetcher.key(index)
    }

    async fn remember(&self, index: u64, chunk: &Chunk) {
        self.fetcher.remember(index, chunk).await
    }

    async fn fetch(&self, index: u64) -> io::Result<Chunk> {
        if let Some(chunk) = self.fetcher.cached(index).await {
            return Ok(chunk);
        }
        let job = self.boot_reads.as_ref().and_then(|reads| reads.take(index));
        let chunk = if let Some(job) = job
            && let Ok(Ok(chunk)) = job.await
        {
            chunk
        } else {
            Self::download(
                self.fetcher.store.as_ref(),
                &self.key(index),
                &self.fetcher.downloads,
            )
            .await?
        };
        self.remember(index, &chunk).await;
        Ok(chunk)
    }

    async fn download(
        store: &dyn ObjectStore,
        key: &Path,
        downloads: &Semaphore,
    ) -> io::Result<Chunk> {
        let _permit = downloads.acquire().await.expect("permanent semaphore");
        let result = match store.get(key).await {
            Ok(result) => result,
            Err(object_store::Error::NotFound { .. }) => return Ok(Chunk::Hole),
            Err(e) => return Err(e.into()),
        };
        if result.meta.size != CHUNK as u64 {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let version = UpdateVersion {
            e_tag: result.meta.e_tag.clone(),
            version: result.meta.version.clone(),
        };
        let bytes = result.bytes().await?;
        if bytes.len() != CHUNK {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        Ok(Chunk::Data(bytes, version))
    }

    async fn read_chunk(&self, index: u64, start: usize, dst: &mut [u8]) -> io::Result<()> {
        let end = start + dst.len();
        // An independent read-only provider can coexist with an external writer.
        if !self.writable {
            let _permit = self
                .fetcher
                .downloads
                .acquire()
                .await
                .expect("permanent semaphore");
            match self
                .fetcher
                .store
                .get_range(&self.key(index), start as u64..end as u64)
                .await
            {
                Ok(bytes) if bytes.len() == dst.len() => dst.copy_from_slice(&bytes),
                Ok(_) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Err(object_store::Error::NotFound { .. }) => dst.fill(0),
                Err(e) => return Err(e.into()),
            }
            return Ok(());
        }
        let mut slot = self.fetcher.cache[index as usize % CACHE_SLOTS]
            .lock()
            .await;
        if slot.as_ref().map(|(key, _)| *key) != Some(index) {
            *slot = Some((index, self.fetch(index).await?));
        }
        match &slot.as_ref().unwrap().1 {
            Chunk::Hole => dst.fill(0),
            Chunk::Data(bytes, _) => dst.copy_from_slice(&bytes[start..end]),
        }
        Ok(())
    }

    async fn write_chunk(&self, index: u64, start: usize, src: &[u8]) -> io::Result<()> {
        self.write_patches(index, &[(start, src)]).await
    }

    async fn write_patches(&self, index: u64, edits: &[(usize, &[u8])]) -> io::Result<()> {
        let mut slot = self.fetcher.cache[index as usize % CACHE_SLOTS]
            .lock()
            .await;
        // Invalidate before submitting a PUT, including on cancellation or ambiguous failure.
        let previous = slot.take().filter(|(key, _)| *key == index);
        let full = edits.iter().rposition(|(_, data)| data.len() == CHUNK);
        let (mut data, mode, begin) = if let Some(i) = full {
            (edits[i].1.to_vec(), PutMode::Overwrite, i + 1)
        } else {
            let old = match previous {
                Some((_, chunk)) => chunk,
                None => self.fetch(index).await?,
            };
            let (data, mode) = match old {
                Chunk::Hole => (vec![0; CHUNK], PutMode::Create),
                Chunk::Data(bytes, version) if version.e_tag.is_some() => {
                    (bytes.to_vec(), PutMode::Update(version))
                }
                Chunk::Data(_, _) => return Err(io::ErrorKind::InvalidData.into()),
            };
            (data, mode, 0)
        };
        for &(start, src) in &edits[begin..] {
            data[start..start + src.len()].copy_from_slice(src);
        }
        // Under the chunk lock: a speculative GET issued before this PUT must
        // never populate the cache later, even after an ambiguous write failure.
        if let Some(job) = self.boot_reads.as_ref().and_then(|reads| reads.take(index)) {
            job.abort();
        }
        let bytes = Bytes::from(data);
        if let Some(cache) = self.fetcher.persistent.as_ref().filter(|c| c.enabled())
            && let Err(error) = cache.forget(index).await
        {
            cache.bypass(error);
        }
        let result = self
            .fetcher
            .store
            .put_opts(&self.key(index), bytes.clone().into(), mode.into())
            .await?;
        if result.e_tag.is_some() {
            let chunk = Chunk::Data(bytes, result.into());
            self.remember(index, &chunk).await;
            *slot = Some((index, chunk));
        }
        Ok(())
    }
}

impl Fetcher {
    fn key(&self, index: u64) -> Path {
        self.chunks.child(format!("{index:016x}"))
    }

    async fn remember(&self, index: u64, chunk: &Chunk) {
        if let Some(cache) = self.persistent.as_ref().filter(|c| c.enabled())
            && let Err(error) = cache.remember(&self.chunks, index, chunk).await
        {
            cache.bypass(error);
        }
    }

    /// The chunk from the SSD cache, if it is there.
    async fn cached(&self, index: u64) -> Option<Chunk> {
        let cache = self.persistent.as_ref().filter(|c| c.enabled())?;
        match cache.get(index).await {
            Ok(found) => found,
            Err(error) => {
                cache.bypass(error);
                None
            }
        }
    }

    /// Download `range` into the caches in the background. A demand read of
    /// one of these chunks waits on its slot and finds it filled.
    fn spawn_readahead(self: &Arc<Self>, range: Range<u64>) {
        let fetcher = self.clone();
        let task = tokio::spawn(async move {
            let mut pending = FuturesUnordered::new();
            for index in range {
                let fetcher = &fetcher;
                pending.push(async move {
                    let mut slot = fetcher.cache[index as usize % CACHE_SLOTS].lock().await;
                    if slot.as_ref().map(|(key, _)| *key) == Some(index) {
                        return;
                    }
                    let chunk = match fetcher.cached(index).await {
                        Some(chunk) => chunk,
                        None => {
                            let Ok(chunk) = S3Backend::download(
                                fetcher.store.as_ref(),
                                &fetcher.key(index),
                                &fetcher.speculative,
                            )
                            .await
                            else {
                                return;
                            };
                            fetcher.remember(index, &chunk).await;
                            chunk
                        }
                    };
                    *slot = Some((index, chunk));
                });
                if pending.len() == READAHEAD_WINDOW {
                    pending.next().await;
                }
            }
            while pending.next().await.is_some() {}
        });
        let mut tasks = self.tasks.lock().unwrap();
        tasks.retain(|task| !task.is_finished());
        tasks.push(task.abort_handle());
    }
}

impl Backend for S3Backend {
    fn size(&self) -> u64 {
        self.size
    }
    fn writable(&self) -> bool {
        self.writable
    }

    async fn read(&self, mut offset: u64, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.check_range(offset, buf.len())?;
        if self.writable
            && !buf.is_empty()
            && let Some(readahead) = &self.readahead
            && let Some(range) = readahead.observe(
                offset / CHUNK as u64,
                (offset + buf.len() as u64 - 1) / CHUNK as u64,
                self.size.div_ceil(CHUNK as u64),
            )
        {
            self.fetcher.spawn_readahead(range);
        }
        let mut remaining = buf.as_mut_slice();
        let mut pending = FuturesUnordered::new();
        while !remaining.is_empty() {
            let start = (offset % CHUNK as u64) as usize;
            let n = remaining.len().min(CHUNK - start);
            let (dst, rest) = remaining.split_at_mut(n);
            pending.push(self.read_chunk(offset / CHUNK as u64, start, dst));
            if pending.len() == FETCH_WINDOW {
                pending.next().await.unwrap()?;
            }
            offset += n as u64;
            remaining = rest;
        }
        while let Some(result) = pending.next().await {
            result?;
        }
        drop(pending);
        Ok(buf)
    }

    async fn write(&self, mut offset: u64, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        if !self.writable {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        self.check_range(offset, buf.len())?;
        let mut src = buf.as_slice();
        while !src.is_empty() {
            let start = (offset % CHUNK as u64) as usize;
            let n = src.len().min(CHUNK - start);
            self.write_chunk(offset / CHUNK as u64, start, &src[..n])
                .await?;
            offset += n as u64;
            src = &src[n..];
        }
        Ok(buf)
    }

    async fn flush(&self) -> io::Result<()> {
        // The wire session awaits each PUT before acknowledging a write.
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn cold_prefetch_respects_capacity_and_never_reuses_pre_write_bytes() {
        let store = Arc::new(InMemory::new());
        let prefix = Path::from("cold");
        let eviction = CACHE_SLOTS as u64 * CHUNK as u64;
        let seed = S3Backend::open_store(
            store.clone(),
            prefix.clone(),
            true,
            Some(eviction + CHUNK as u64),
        )
        .await
        .unwrap();
        for index in [0, 3, 7] {
            seed.write(index * CHUNK as u64, vec![1; CHUNK])
                .await
                .unwrap();
        }
        drop(seed);
        let dir = tempfile::tempdir().unwrap();
        let disk = S3Backend::open_store(store.clone(), prefix.clone(), true, None)
            .await
            .unwrap()
            .with_read_cache(dir.path(), CHUNK as u64)
            .await
            .unwrap();
        assert_eq!(disk.boot_reads.as_ref().unwrap().queued(), 1);
        // Overwrite the prefetched chunk, then evict both RAM and SSD slots.
        disk.write(0, vec![2; CHUNK]).await.unwrap();
        disk.write(eviction, vec![3; CHUNK]).await.unwrap();
        assert_eq!(disk.boot_reads.as_ref().unwrap().queued(), 0);
        assert_eq!(disk.read(0, vec![0; 5]).await.unwrap(), [2; 5]);
        drop(disk);
        let retained = S3Backend::open_store(store.clone(), prefix.clone(), true, None)
            .await
            .unwrap()
            .with_read_cache(dir.path(), CHUNK as u64)
            .await
            .unwrap();
        assert!(retained.boot_reads.is_none());
        let empty = tempfile::tempdir().unwrap();
        let disabled = S3Backend::open_store(store, prefix, true, None)
            .await
            .unwrap()
            .with_read_cache_options(empty.path(), CHUNK as u64, false)
            .await
            .unwrap();
        assert!(disabled.boot_reads.is_none());
        assert_eq!(disabled.read(0, vec![0; 5]).await.unwrap(), [2; 5]);
    }

    #[tokio::test]
    async fn sequential_reads_fetch_the_following_chunks_ahead() {
        let store = Arc::new(InMemory::new());
        let prefix = Path::from("ra");
        let disk =
            S3Backend::open_store(store.clone(), prefix.clone(), true, Some(64 * CHUNK as u64))
                .await
                .unwrap();
        for i in 0..64u64 {
            disk.write(i * CHUNK as u64, vec![i as u8 + 1; CHUNK])
                .await
                .unwrap();
        }
        drop(disk);
        let disk = S3Backend::open_store(store, prefix, true, None)
            .await
            .unwrap();
        // Two sequential reads: the window after them (chunks 2..) is fetched ahead.
        disk.read(0, vec![0; CHUNK]).await.unwrap();
        disk.read(CHUNK as u64, vec![0; CHUNK]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let ahead = (2..10u64).filter(|i| {
            disk.fetcher.cache[*i as usize % CACHE_SLOTS]
                .try_lock()
                .is_ok_and(|slot| slot.as_ref().map(|(k, _)| *k) == Some(*i))
        });
        assert_eq!(ahead.count(), 8, "chunks 2..10 should be cached ahead");
        assert_eq!(
            disk.read(5 * CHUNK as u64, vec![0; 8]).await.unwrap(),
            [6; 8]
        );
        // A jump does not read ahead.
        let quiet = S3Backend::open_store(
            Arc::new(InMemory::new()),
            Path::from("q"),
            true,
            Some(64 * CHUNK as u64),
        )
        .await
        .unwrap()
        .without_readahead();
        quiet.read(0, vec![0; CHUNK]).await.unwrap();
        quiet.read(CHUNK as u64, vec![0; CHUNK]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(quiet.fetcher.cache[2].try_lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn sparse_volume_reopens_without_losing_untouched_bytes() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let prefix = Path::from("test/volume");
        let size = 2 * CHUNK as u64 + 512;
        let volume = S3Backend::open_store(store.clone(), prefix.clone(), true, Some(size))
            .await
            .unwrap();
        let mut expected = vec![0; size as usize];
        for (offset, data) in [
            (0, vec![7; CHUNK]),
            (CHUNK - 3, vec![2; 7]),
            (CHUNK + 1, vec![4; 2]),
            (size as usize - 1, vec![6]),
        ] {
            volume.write(offset as u64, data.clone()).await.unwrap();
            expected[offset..offset + data.len()].copy_from_slice(&data);
        }
        volume.flush().await.unwrap();
        assert!(volume.write(size, vec![2]).await.is_err());
        assert!(volume.read(u64::MAX, vec![0]).await.is_err());
        drop(volume);
        assert!(
            S3Backend::open_store(store.clone(), prefix.clone(), true, Some(size))
                .await
                .is_err()
        );
        let reader = S3Backend::open_store(store, prefix, false, None)
            .await
            .unwrap();
        assert_eq!(reader.size(), size);
        assert_eq!(
            reader.read(0, vec![99; size as usize]).await.unwrap(),
            expected
        );
        assert!(reader.write(0, vec![3]).await.is_err());
    }
}
