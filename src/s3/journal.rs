// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use super::{CHUNK, S3Backend};
use crate::Backend;
use futures_util::{StreamExt, TryStreamExt, stream};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{
    collections::BTreeMap,
    fs, io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{RwLock, mpsc, watch};

const RECORD_LIMIT: i64 = 8192;
const BATCH: i64 = 256;
type Patch = (i64, i64, i64, Vec<u8>); // sequence, chunk, start, payload

/// A single-writer S3 volume with a persistent local redo journal.
pub struct JournalBackend {
    _lock: Arc<fs::File>,
    remote: Arc<S3Backend>,
    db: SqlitePool,
    wake: mpsc::Sender<()>,
    progress: watch::Receiver<Option<String>>,
    barrier: RwLock<()>,
    dirty_epoch: Arc<AtomicU64>,
}

impl JournalBackend {
    pub async fn open(remote: S3Backend, dir: &Path) -> io::Result<Self> {
        if !remote.writable {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        let lock = fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .open(dir.join("writer.lock"))?;
        lock.try_lock()?;
        let lock = Arc::new(lock);
        let options = SqliteConnectOptions::new()
            .filename(dir.join("journal.sqlite"))
            .create_if_missing(true)
            // A write is acknowledged once the journal has it; the flush is the
            // durability barrier and waits for the uploads. WAL with NORMAL
            // syncing survives a process crash, so each write skips the fsync
            // that only a power loss before the next checkpoint would miss.
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Normal);
        let db = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await
            .map_err(io::Error::other)?;
        let mut init = db.begin().await.map_err(io::Error::other)?;
        sqlx::raw_sql("CREATE TABLE IF NOT EXISTS volume (id INTEGER PRIMARY KEY CHECK(id=1), namespace TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS pending (seq INTEGER PRIMARY KEY AUTOINCREMENT, chunk INTEGER NOT NULL, start INTEGER NOT NULL, data BLOB NOT NULL);
            CREATE INDEX IF NOT EXISTS by_chunk ON pending(chunk,seq);")
            .execute(&mut *init).await.map_err(io::Error::other)?;
        let namespace = remote.fetcher.chunks.as_ref();
        sqlx::query("INSERT OR IGNORE INTO volume VALUES (1,?)")
            .bind(namespace)
            .execute(&mut *init)
            .await
            .map_err(io::Error::other)?;
        let previous: String = sqlx::query_scalar("SELECT namespace FROM volume WHERE id=1")
            .fetch_one(&mut *init)
            .await
            .map_err(io::Error::other)?;
        if previous != namespace {
            return Err(io::Error::other("journal belongs to another volume"));
        }
        init.commit().await.map_err(io::Error::other)?;
        let remote = Arc::new(remote);
        let (wake, mut rx) = mpsc::channel(1);
        let (progress_tx, progress) = watch::channel(None);
        let disk = remote.clone();
        let pool = db.clone();
        let dirty_epoch = Arc::new(AtomicU64::new(1));
        let epoch = dirty_epoch.clone();
        let uploader_lock = lock.clone();
        tokio::spawn(async move {
            let _lock = uploader_lock;
            let mut delay = 1;
            while !rx.is_closed() {
                let observed = epoch.load(Ordering::Acquire);
                match upload_batch(&disk, &pool).await {
                    Ok(uploaded) => {
                        progress_tx.send_replace(None);
                        delay = 1;
                        if !uploaded {
                            // A new transaction can commit just after the empty query.
                            let _ = epoch.compare_exchange(
                                observed,
                                0,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            );
                            if rx.recv().await.is_none() {
                                break;
                            }
                        }
                    }
                    Err(error) => {
                        progress_tx.send_replace(Some(error.to_string()));
                        tokio::time::sleep(Duration::from_secs(delay)).await;
                        delay = (delay * 2).min(30);
                    }
                }
            }
        });
        Ok(Self {
            _lock: lock,
            remote,
            db,
            wake,
            progress,
            barrier: RwLock::new(()),
            dirty_epoch,
        })
    }
}

async fn upload_batch(remote: &S3Backend, db: &SqlitePool) -> io::Result<bool> {
    let batch: Vec<Patch> =
        sqlx::query_as("SELECT seq,chunk,start,data FROM pending ORDER BY seq LIMIT ?")
            .bind(BATCH)
            .fetch_all(db)
            .await
            .map_err(io::Error::other)?;
    let Some(last) = batch.last().map(|row| row.0) else {
        return Ok(false);
    };
    let mut chunks = BTreeMap::<u64, Vec<(usize, Vec<u8>)>>::new();
    for (_, chunk, start, data) in batch {
        if chunk < 0 || start < 0 || (start as usize).saturating_add(data.len()) > CHUNK {
            return Err(io::ErrorKind::InvalidData.into());
        }
        chunks
            .entry(chunk as u64)
            .or_default()
            .push((start as usize, data));
    }
    let mut uploads = stream::iter(chunks)
        .map(|(index, edits)| async move {
            let slices: Vec<_> = edits
                .iter()
                .map(|(start, data)| (*start, data.as_slice()))
                .collect();
            remote.write_patches(index, &slices).await
        })
        .buffer_unordered(32);
    // Let every submitted PUT finish before retrying this batch.
    let mut first_error = None;
    while let Some(result) = uploads.next().await {
        if let Err(error) = result {
            first_error.get_or_insert(error);
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    sqlx::query("DELETE FROM pending WHERE seq<=?")
        .bind(last)
        .execute(db)
        .await
        .map_err(io::Error::other)?;
    Ok(true)
}

impl Backend for JournalBackend {
    fn size(&self) -> u64 {
        self.remote.size
    }
    fn writable(&self) -> bool {
        true
    }
    async fn write(&self, offset: u64, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.remote.check_range(offset, buf.len())?;
        if buf.is_empty() {
            return Ok(buf);
        }
        let _guard = self.barrier.read().await;
        let mut tx = self.db.begin().await.map_err(io::Error::other)?;
        let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM pending")
            .fetch_one(&mut *tx)
            .await
            .map_err(io::Error::other)?;
        let mut pos = offset;
        let mut remaining = buf.as_slice();
        let records = ((pos % CHUNK as u64) as usize + buf.len()).div_ceil(CHUNK);
        if count + records as i64 > RECORD_LIMIT {
            return Err(io::Error::other("S3 journal is full"));
        }
        while !remaining.is_empty() {
            let start = (pos % CHUNK as u64) as usize;
            let n = remaining.len().min(CHUNK - start);
            sqlx::query("INSERT INTO pending(chunk,start,data) VALUES(?,?,?)")
                .bind((pos / CHUNK as u64) as i64)
                .bind(start as i64)
                .bind(&remaining[..n])
                .execute(&mut *tx)
                .await
                .map_err(io::Error::other)?;
            remaining = &remaining[n..];
            pos += n as u64;
        }
        self.dirty_epoch.fetch_add(1, Ordering::Release);
        // Wake before commit so a cancelled caller cannot strand a committed batch.
        if let Err(mpsc::error::TrySendError::Closed(_)) = self.wake.try_send(()) {
            return Err(io::Error::other("S3 uploader stopped"));
        }
        tx.commit().await.map_err(io::Error::other)?;
        Ok(buf)
    }

    async fn read(&self, offset: u64, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.remote.check_range(offset, buf.len())?;
        if buf.is_empty() {
            return Ok(buf);
        }
        if self.dirty_epoch.load(Ordering::Acquire) == 0 {
            return self.remote.read(offset, buf).await;
        }
        let end = offset + buf.len() as u64;
        let first = (offset / CHUNK as u64) as i64;
        let last = ((end - 1) / CHUNK as u64) as i64;
        let mut edits = sqlx::query_as::<_,Patch>("SELECT seq,chunk,start,data FROM pending WHERE chunk BETWEEN ? AND ? AND (chunk>? OR start+length(data)>?) AND (chunk<? OR start<=?) ORDER BY seq")
            .bind(first).bind(last).bind(first).bind((offset%CHUNK as u64) as i64).bind(last).bind(((end-1)%CHUNK as u64) as i64)
            .fetch(&self.db);
        let mut covered = Vec::new();
        while let Some((_, chunk, start, data)) =
            edits.try_next().await.map_err(io::Error::other)?
        {
            if start < 0 || (start as usize).saturating_add(data.len()) > CHUNK {
                return Err(io::ErrorKind::InvalidData.into());
            }
            let addr = chunk as u64 * CHUNK as u64 + start as u64;
            let lo = addr.max(offset);
            let hi = addr.saturating_add(data.len() as u64).min(end);
            let range = (lo - offset) as usize..(hi - offset) as usize;
            let src = (lo - addr) as usize;
            buf[range.clone()].copy_from_slice(&data[src..src + range.len()]);
            if covered.is_empty() {
                covered.resize(buf.len(), false);
            }
            covered[range].fill(true);
        }
        drop(edits);
        if covered.is_empty() {
            return self.remote.read(offset, buf).await;
        }
        if covered.contains(&false) {
            let base = self.remote.read(offset, vec![0; buf.len()]).await?;
            for ((byte, dirty), original) in buf.iter_mut().zip(covered).zip(base) {
                if !dirty {
                    *byte = original;
                }
            }
        }
        Ok(buf)
    }
    async fn flush(&self) -> io::Result<()> {
        let _guard = self.barrier.write().await;
        let mut progress = self.progress.clone();
        let _ = self.wake.try_send(());
        loop {
            let empty: bool = sqlx::query_scalar("SELECT NOT EXISTS(SELECT 1 FROM pending)")
                .fetch_one(&self.db)
                .await
                .map_err(io::Error::other)?;
            if empty {
                return Ok(());
            }
            if let Some(error) = progress.borrow().as_ref() {
                return Err(io::Error::other(error.clone()));
            }
            progress.changed().await.map_err(io::Error::other)?;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::{ObjectStore, memory::InMemory, path::Path as Key};

    #[tokio::test]
    async fn read_your_writes_while_upload_is_blocked_then_flush() {
        let store = Arc::new(InMemory::new());
        let key = Key::from("disk");
        let remote =
            S3Backend::open_store(store.clone(), key.clone(), true, Some(2 * CHUNK as u64))
                .await
                .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let disk = JournalBackend::open(remote, dir.path()).await.unwrap();
        let guard = disk.remote.fetcher.cache[0].lock().await;
        disk.write(3, vec![1; 32]).await.unwrap();
        disk.write(4, vec![2; 2]).await.unwrap();
        assert_eq!(disk.read(3, vec![0; 4]).await.unwrap(), [1, 2, 2, 1]);
        assert!(
            tokio::time::timeout(Duration::from_millis(30), disk.flush())
                .await
                .is_err()
        );
        drop(guard);
        disk.flush().await.unwrap();
        let reader = S3Backend::open_store(store, key, false, None)
            .await
            .unwrap();
        assert_eq!(reader.read(2, vec![0; 5]).await.unwrap(), [0, 1, 2, 2, 1]);
    }

    #[tokio::test]
    async fn replays_after_failed_upload_and_rejects_wrong_volume() {
        let store = Arc::new(InMemory::new());
        let key = Key::from("disk");
        let remote = S3Backend::open_store(store.clone(), key.clone(), true, Some(CHUNK as u64))
            .await
            .unwrap();
        let chunk = remote.key(0);
        store.put(&chunk, vec![0; 7].into()).await.unwrap();
        let dir = tempfile::tempdir().unwrap();
        let disk = JournalBackend::open(remote, dir.path()).await.unwrap();
        disk.write(4, vec![3; 4]).await.unwrap();
        assert!(disk.flush().await.is_err());
        assert_eq!(disk.read(4, vec![0; 4]).await.unwrap(), [3; 4]);
        drop(disk);
        let lock = fs::File::open(dir.path().join("writer.lock")).unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while lock.try_lock().is_err() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        drop(lock);
        let other = S3Backend::open_store(store.clone(), Key::from("other"), true, Some(512))
            .await
            .unwrap();
        assert!(JournalBackend::open(other, dir.path()).await.is_err());
        store.delete(&chunk).await.unwrap();
        let remote = S3Backend::open_store(store.clone(), key.clone(), true, None)
            .await
            .unwrap();
        let disk = JournalBackend::open(remote, dir.path()).await.unwrap();
        disk.flush().await.unwrap();
        let reader = S3Backend::open_store(store, key, false, None)
            .await
            .unwrap();
        assert_eq!(
            reader.read(3, vec![0; 6]).await.unwrap(),
            [0, 3, 3, 3, 3, 0]
        );
    }
}
