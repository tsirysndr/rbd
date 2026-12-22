// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use super::{CHUNK, Chunk};
use bytes::Bytes;
use futures_util::TryStreamExt;
use object_store::{ObjectStore, UpdateVersion, path::Path as ObjectPath};
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{
    collections::HashMap,
    fs, io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};

/// Clean, disposable payloads. Only the existing single writable provider may use them.
pub(super) struct DiskCache {
    db: SqlitePool,
    slots: i64,
    _lock: fs::File,
    trace: bool,
    enabled: AtomicBool,
}

impl DiskCache {
    pub(super) async fn open(
        dir: &Path,
        bytes: u64,
        store: &dyn ObjectStore,
        prefix: &ObjectPath,
    ) -> io::Result<(Self, bool)> {
        let slots = (bytes / CHUNK as u64) as i64;
        if slots == 0 {
            return Err(io::Error::other(
                "S3 cache must hold at least one 64 KiB chunk",
            ));
        }
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)?;
        let lock = fs::File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(dir.join("cache.lock"))?;
        crate::lock_file(&lock).await?;
        // Disposable and checksummed: WAL with NORMAL syncing keeps a saved
        // chunk off the critical path, and readers do not queue behind it.
        let db = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(dir.join("chunks.sqlite"))
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal),
            )
            .await
            .map_err(io::Error::other)?;
        sqlx::query("CREATE TABLE IF NOT EXISTS chunks(slot INTEGER PRIMARY KEY, volume TEXT NOT NULL, idx INTEGER NOT NULL, etag TEXT NOT NULL, version TEXT, crc INTEGER NOT NULL, data BLOB NOT NULL)")
            .execute(&db).await.map_err(io::Error::other)?;
        let mut tx = db.begin().await.map_err(io::Error::other)?;
        sqlx::query("DELETE FROM chunks WHERE volume != ? OR slot != idx % ?")
            .bind(prefix.as_ref())
            .bind(slots)
            .execute(&mut *tx)
            .await
            .map_err(io::Error::other)?;
        let rows: Vec<(i64, String, Option<String>)> =
            sqlx::query_as("SELECT idx,etag,version FROM chunks")
                .fetch_all(&mut *tx)
                .await
                .map_err(io::Error::other)?;
        let mut unchecked: HashMap<_, _> =
            rows.into_iter().map(|(idx, e, v)| (idx, (e, v))).collect();
        // A writable provider may have run elsewhere while this one was offline.
        // Validate many objects in each LIST page, before serving any saved bytes.
        let empty = unchecked.is_empty();
        if !empty {
            let mut objects = store.list(Some(prefix));
            while let Some(meta) = objects.try_next().await? {
                let Some(name) = meta.location.filename() else {
                    continue;
                };
                let Ok(idx) = i64::from_str_radix(name, 16) else {
                    continue;
                };
                if meta.location != prefix.child(format!("{idx:016x}")) {
                    continue;
                }
                if unchecked.get(&idx).is_some_and(|(etag, version)| {
                    meta.size == CHUNK as u64
                        && Some(etag) == meta.e_tag.as_ref()
                        && (version.is_none() || *version == meta.version)
                }) {
                    unchecked.remove(&idx);
                    if unchecked.is_empty() {
                        break;
                    }
                }
            }
            for idx in unchecked.keys() {
                sqlx::query("DELETE FROM chunks WHERE slot=?")
                    .bind(idx % slots)
                    .execute(&mut *tx)
                    .await
                    .map_err(io::Error::other)?;
            }
        }
        tx.commit().await.map_err(io::Error::other)?;
        Ok((
            Self {
                db,
                slots,
                _lock: lock,
                enabled: AtomicBool::new(true),
                trace: crate::env_var("S3_CACHE_TRACE").is_some(),
            },
            empty,
        ))
    }

    pub(super) fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }
    pub(super) fn bypass(&self, error: io::Error) {
        if self.enabled.swap(false, Ordering::AcqRel) {
            eprintln!("Bypassing S3 read cache after local I/O error: {error}");
        }
    }

    pub(super) async fn get(&self, index: u64) -> io::Result<Option<Chunk>> {
        let row: Option<(String, Option<String>, i64, Vec<u8>)> =
            sqlx::query_as("SELECT etag,version,crc,data FROM chunks WHERE slot=? AND idx=?")
                .bind(index as i64 % self.slots)
                .bind(index as i64)
                .fetch_optional(&self.db)
                .await
                .map_err(io::Error::other)?;
        let result = row.and_then(|(tag, version, crc, data)| {
            (data.len() == CHUNK && crc32fast::hash(&data) as i64 == crc).then(|| {
                Chunk::Data(
                    Bytes::from(data),
                    UpdateVersion {
                        e_tag: Some(tag),
                        version,
                    },
                )
            })
        });
        if self.trace {
            eprintln!(
                "s3-cache {} {index}",
                if result.is_some() { "hit" } else { "miss" }
            );
        }
        Ok(result)
    }

    pub(super) async fn forget(&self, index: u64) -> io::Result<()> {
        sqlx::query("DELETE FROM chunks WHERE slot=? AND idx=?")
            .bind(index as i64 % self.slots)
            .bind(index as i64)
            .execute(&self.db)
            .await
            .map_err(io::Error::other)?;
        Ok(())
    }

    pub(super) async fn remember(
        &self,
        prefix: &ObjectPath,
        index: u64,
        chunk: &Chunk,
    ) -> io::Result<()> {
        if let Chunk::Data(bytes, version) = chunk
            && let Some(tag) = &version.e_tag
        {
            sqlx::query("INSERT OR REPLACE INTO chunks VALUES(?,?,?,?,?,?,?)")
                .bind(index as i64 % self.slots)
                .bind(prefix.as_ref())
                .bind(index as i64)
                .bind(tag)
                .bind(&version.version)
                .bind(crc32fast::hash(bytes) as i64)
                .bind(bytes.as_ref())
                .execute(&self.db)
                .await
                .map_err(io::Error::other)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Backend, S3Backend};
    use object_store::memory::InMemory;
    use std::sync::Arc;

    #[tokio::test]
    async fn validates_saved_chunks_after_another_writer_changes_the_volume() {
        let store = Arc::new(InMemory::new());
        let prefix = ObjectPath::from("bench");
        let dir = tempfile::tempdir().unwrap();
        let remote =
            S3Backend::open_store(store.clone(), prefix.clone(), true, Some(4 * CHUNK as u64))
                .await
                .unwrap();
        let disk = remote
            .with_read_cache(dir.path(), (3 * CHUNK) as u64)
            .await
            .unwrap();
        for i in 0..4 {
            disk.write(i * CHUNK as u64, vec![i as u8 + 1; CHUNK])
                .await
                .unwrap();
        }
        let cache = disk.fetcher.persistent.as_ref().unwrap();
        assert!(cache.get(0).await.unwrap().is_none()); // slot reused by chunk 3
        assert!(cache.get(1).await.unwrap().is_some());
        drop(disk);
        let direct = S3Backend::open_store(store.clone(), prefix.clone(), true, None)
            .await
            .unwrap();
        direct.write(CHUNK as u64, vec![9; CHUNK]).await.unwrap();
        store.delete(&direct.key(2)).await.unwrap();
        drop(direct);
        let remote = S3Backend::open_store(store, prefix, true, None)
            .await
            .unwrap();
        let disk = remote
            .with_read_cache(dir.path(), (3 * CHUNK) as u64)
            .await
            .unwrap();
        let cache = disk.fetcher.persistent.as_ref().unwrap();
        assert!(cache.get(1).await.unwrap().is_none());
        assert!(cache.get(2).await.unwrap().is_none());
        assert!(cache.get(3).await.unwrap().is_some());
        // Damaged local bytes must also be fetched again.
        sqlx::query("UPDATE chunks SET crc=-1 WHERE idx=3")
            .execute(&cache.db)
            .await
            .unwrap();
        assert!(cache.get(3).await.unwrap().is_none());
        for (i, b) in [(1, 9), (2, 0), (3, 4)] {
            assert_eq!(
                disk.read(i * CHUNK as u64, vec![255; 6]).await.unwrap(),
                [b; 6]
            );
        }
    }
}
