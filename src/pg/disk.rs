// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! A persistent cache of clean blocks in SQLite, direct-mapped by block
//! index. It is only as valid as the volume's generation: every commit bumps
//! `ukdisk_volumes.generation`, so blocks saved at generation N are still the
//! database's as long as the volume is still at N. A provider reopened on the
//! same directory then serves reads from the SSD instead of the network.
//!
//! All changes go through one queue, so a stale block fetched before a commit
//! can never land after the commit's own blocks or after a clear.

use super::{BLOCK, Block};
use bytes::Bytes;
use sqlx::{
    SqlitePool,
    sqlite::{SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteSynchronous},
};
use std::{
    fs, io,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::Path,
    sync::atomic::{AtomicBool, Ordering},
};
use tokio::sync::mpsc;

enum Op {
    Put(u64, Block),
    /// The volume moved to this generation; with `clear`, nothing saved is trusted.
    Generation(i64, bool),
}

pub struct DiskCache {
    db: SqlitePool,
    slots: i64,
    _lock: fs::File,
    enabled: AtomicBool,
    queue: mpsc::Sender<Op>,
}

fn other(error: sqlx::Error) -> io::Error {
    io::Error::other(error)
}

impl DiskCache {
    /// Open the cache in `dir` for `volume`, dropping its blocks unless they
    /// were saved at `generation`.
    pub async fn open(dir: &Path, bytes: u64, volume: &str, generation: i64) -> io::Result<Self> {
        let slots = (bytes / BLOCK as u64) as i64;
        if slots == 0 {
            return Err(io::Error::other(
                "the block cache must hold at least one 4 KiB block",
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
        // WAL with NORMAL syncing: committed transactions survive a process
        // crash, and a power loss keeps a prefix of them, so a generation
        // record never outlives the blocks written before it.
        let db = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(dir.join("blocks.sqlite"))
                    .create_if_missing(true)
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal),
            )
            .await
            .map_err(other)?;
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS blocks(slot INTEGER PRIMARY KEY, idx INTEGER NOT NULL, crc INTEGER NOT NULL, data BLOB); \
             CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
        )
        .execute(&db)
        .await
        .map_err(other)?;
        let saved: Vec<(String, String)> = sqlx::query_as("SELECT key, value FROM meta")
            .fetch_all(&db)
            .await
            .map_err(other)?;
        let get = |key: &str| {
            saved
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
        };
        let valid = get("volume") == Some(volume)
            && get("generation") == Some(generation.to_string().as_str())
            && get("slots") == Some(slots.to_string().as_str());
        let mut tx = db.begin().await.map_err(other)?;
        if !valid {
            sqlx::raw_sql("DELETE FROM blocks")
                .execute(&mut *tx)
                .await
                .map_err(other)?;
        }
        for (key, value) in [
            ("volume", volume.to_string()),
            ("generation", generation.to_string()),
            ("slots", slots.to_string()),
        ] {
            sqlx::query("INSERT OR REPLACE INTO meta VALUES(?,?)")
                .bind(key)
                .bind(value)
                .execute(&mut *tx)
                .await
                .map_err(other)?;
        }
        tx.commit().await.map_err(other)?;
        let writer = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(dir.join("blocks.sqlite"))
                    .journal_mode(SqliteJournalMode::Wal)
                    .synchronous(SqliteSynchronous::Normal),
            )
            .await
            .map_err(other)?;
        let (queue, receiver) = mpsc::channel(8192);
        tokio::spawn(apply(writer, slots, receiver));
        Ok(Self {
            db,
            slots,
            _lock: lock,
            enabled: AtomicBool::new(true),
            queue,
        })
    }

    pub fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Acquire)
    }

    fn bypass(&self, error: io::Error) {
        if self.enabled.swap(false, Ordering::AcqRel) {
            eprintln!("Bypassing the PostgreSQL block cache after local I/O error: {error}");
        }
    }

    /// The cached blocks among `indexes`, verified by checksum.
    pub async fn get_many(&self, indexes: &[u64]) -> Vec<(u64, Block)> {
        if !self.enabled() || indexes.is_empty() {
            return Vec::new();
        }
        let mut found = Vec::new();
        // Two parameters per index, under SQLite's limit.
        for indexes in indexes.chunks(1024) {
            let marks = vec!["?"; indexes.len()].join(",");
            let sql = format!(
                "SELECT idx, crc, data FROM blocks WHERE slot IN ({marks}) AND idx IN ({marks})"
            );
            let mut query = sqlx::query_as::<_, (i64, i64, Option<Vec<u8>>)>(&sql);
            for index in indexes {
                query = query.bind(*index as i64 % self.slots);
            }
            for index in indexes {
                query = query.bind(*index as i64);
            }
            match query.fetch_all(&self.db).await {
                Ok(rows) => found.extend(rows.into_iter().filter_map(|(index, crc, data)| {
                    let block = match data {
                        None if crc == 0 => None,
                        Some(d) if d.len() == BLOCK && crc32fast::hash(&d) as i64 == crc => {
                            Some(Bytes::from(d))
                        }
                        _ => return None,
                    };
                    Some((index as u64, block))
                })),
                Err(e) => {
                    self.bypass(other(e));
                    return Vec::new();
                }
            }
        }
        found
    }

    /// Save a clean block. Dropped if the queue is full.
    pub fn put(&self, index: u64, block: Block) {
        if self.enabled() {
            let _ = self.queue.try_send(Op::Put(index, block));
        }
    }

    /// The volume reached `generation` through blocks this cache has been
    /// given (the committer's), or through another provider (`clear`).
    pub async fn moved(&self, generation: i64, clear: bool) {
        if self.enabled()
            && self
                .queue
                .send(Op::Generation(generation, clear))
                .await
                .is_err()
        {
            self.bypass(io::Error::other("cache writer stopped"));
        }
    }
}

/// One statement at a time on the writer's own connection: each is its
/// own WAL commit, and they land in queue order.
async fn apply_op(db: &SqlitePool, slots: i64, op: Op) -> sqlx::Result<()> {
    match op {
        Op::Put(index, block) => {
            let crc = block.as_ref().map_or(0, |b| crc32fast::hash(b) as i64);
            sqlx::query("INSERT OR REPLACE INTO blocks VALUES(?,?,?,?)")
                .bind(index as i64 % slots)
                .bind(index as i64)
                .bind(crc)
                .bind(block.map(|b| b.to_vec()))
                .execute(db)
                .await?;
        }
        Op::Generation(generation, clear) => {
            if clear {
                sqlx::raw_sql("DELETE FROM blocks").execute(db).await?;
            }
            sqlx::query("INSERT OR REPLACE INTO meta VALUES('generation',?)")
                .bind(generation.to_string())
                .execute(db)
                .await?;
        }
    }
    Ok(())
}

async fn apply(db: SqlitePool, slots: i64, mut queue: mpsc::Receiver<Op>) {
    while let Some(op) = queue.recv().await {
        if let Err(e) = apply_op(&db, slots, op).await {
            eprintln!("PostgreSQL block cache: {e}");
        }
    }
}
