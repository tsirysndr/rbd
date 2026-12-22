// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! Write-back for one PostgreSQL volume. Writes land in memory and are
//! acknowledged at once. A committer task moves each epoch of dirty blocks to
//! the database in one transaction: with `synchronous_commit` off when the
//! epoch closed on its own, and with the server's durability when a flush
//! asked for it. The WAL is flushed in order, so a durable commit also makes
//! every earlier asynchronous commit durable: that is the flush barrier.

use super::{BLOCK, Block, NAMESPACE, cache::BlockCache, disk::DiskCache};
use sqlx::{Connection, PgConnection, postgres::PgConnectOptions};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};
use tokio::{
    sync::{Notify, watch},
    task::AbortHandle,
    time::{sleep, timeout},
};

/// An epoch closes this long after its first write, unless a flush or the
/// pending limit closes it earlier.
const COMMIT_INTERVAL: Duration = Duration::from_secs(1);
/// Rows per upsert statement (2 MiB of payload).
const UPSERT_ROWS: usize = 512;
const DELETE_ROWS: usize = 4096;
/// How long a flush or a blocked write waits for the database to come back.
const ERROR_GRACE: Duration = Duration::from_secs(10);

#[derive(Clone, Default)]
struct Progress {
    /// Every write with a sequence number up to here is in the database.
    committed: u64,
    /// Every write with a sequence number up to here survives a crash.
    durable: u64,
    /// The committer's current failure, cleared by the next successful commit.
    error: Option<String>,
}

#[derive(Default)]
struct State {
    dirty: HashMap<u64, Block>,
    last_seq: u64,
    flush_wanted: bool,
    since: Option<Instant>,
}

struct Shared {
    state: Mutex<State>,
    /// The epoch being committed. Reads see it until the cache has the blocks.
    committing: Mutex<HashMap<u64, Block>>,
    wake: Notify,
    progress: watch::Sender<Progress>,
    limit: usize,
}

/// The single writer of a volume: holds its advisory lock for as long as the
/// committer's connection lives.
pub struct Writer {
    shared: Arc<Shared>,
    task: AbortHandle,
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Target {
    options: PgConnectOptions,
    volume: i64,
    table: String,
    channel: String,
}

fn other(error: sqlx::Error) -> io::Error {
    io::Error::other(error)
}

async fn connect(target: &Target) -> io::Result<PgConnection> {
    let mut conn = PgConnection::connect_with(&target.options)
        .await
        .map_err(other)?;
    let id = i32::try_from(target.volume)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "volume id out of range"))?;
    let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1, $2)")
        .bind(NAMESPACE)
        .bind(id)
        .fetch_one(&mut conn)
        .await
        .map_err(other)?;
    if !locked {
        return Err(io::Error::new(
            io::ErrorKind::ResourceBusy,
            "another provider holds the volume's write lease",
        ));
    }
    Ok(conn)
}

impl Writer {
    pub async fn start(
        options: PgConnectOptions,
        volume: i64,
        table: String,
        channel: String,
        cache: Arc<BlockCache>,
        disk: Option<Arc<DiskCache>>,
        limit: u64,
    ) -> io::Result<Self> {
        let target = Target {
            options,
            volume,
            table,
            channel,
        };
        let conn = connect(&target).await?;
        let shared = Arc::new(Shared {
            state: Default::default(),
            committing: Default::default(),
            wake: Notify::new(),
            progress: watch::Sender::new(Progress::default()),
            limit: (limit as usize / BLOCK).max(2) * BLOCK,
        });
        let task = tokio::spawn(run(conn, target, shared.clone(), cache, disk)).abort_handle();
        Ok(Self { shared, task })
    }

    /// A block written but not yet visible through the database.
    pub fn pending(&self, index: u64) -> Option<Block> {
        if let Some(block) = self.shared.state.lock().unwrap().dirty.get(&index) {
            return Some(block.clone());
        }
        self.shared.committing.lock().unwrap().get(&index).cloned()
    }

    pub fn last_seq(&self) -> u64 {
        self.shared.state.lock().unwrap().last_seq
    }

    /// Accept one write request's blocks and return its sequence number. Waits
    /// while the pending limit is reached, and fails if the database is down.
    pub async fn submit(&self, blocks: Vec<(u64, Block)>) -> io::Result<u64> {
        let mut progress = self.shared.progress.subscribe();
        loop {
            {
                let mut state = self.shared.state.lock().unwrap();
                let fresh = blocks
                    .iter()
                    .filter(|(index, _)| !state.dirty.contains_key(index))
                    .count();
                let held = state.dirty.len() + self.shared.committing.lock().unwrap().len();
                if (held + fresh) * BLOCK <= self.shared.limit || fresh == 0 {
                    for (index, block) in blocks {
                        state.dirty.insert(index, block);
                    }
                    state.last_seq += 1;
                    state.since.get_or_insert_with(Instant::now);
                    self.shared.wake.notify_one();
                    return Ok(state.last_seq);
                }
            }
            self.shared.wake.notify_one();
            let waited = {
                let current = progress.borrow_and_update().clone();
                match current.error {
                    Some(error) => timeout(ERROR_GRACE, progress.changed())
                        .await
                        .map_err(|_| io::Error::other(error))?,
                    None => progress.changed().await,
                }
            };
            waited.map_err(|_| io::Error::other("committer stopped"))?;
        }
    }

    /// Resolve once every write up to `seq` is durable in the database.
    pub async fn flush_to(&self, seq: u64) -> io::Result<()> {
        let mut progress = self.shared.progress.subscribe();
        if progress.borrow_and_update().durable >= seq {
            return Ok(());
        }
        self.shared.state.lock().unwrap().flush_wanted = true;
        self.shared.wake.notify_one();
        loop {
            let current = progress.borrow_and_update().clone();
            if current.durable >= seq {
                return Ok(());
            }
            let waited = match current.error {
                Some(error) => timeout(ERROR_GRACE, progress.changed())
                    .await
                    .map_err(|_| io::Error::other(error))?,
                None => progress.changed().await,
            };
            waited.map_err(|_| io::Error::other("committer stopped"))?;
        }
    }
}

async fn run(
    mut conn: PgConnection,
    target: Target,
    shared: Arc<Shared>,
    cache: Arc<BlockCache>,
    disk: Option<Arc<DiskCache>>,
) {
    loop {
        let sync = loop {
            let deadline = {
                let state = shared.state.lock().unwrap();
                if state.flush_wanted {
                    break true;
                }
                match state.since {
                    Some(_) if state.dirty.len() * BLOCK >= shared.limit / 2 => break false,
                    Some(since) => Some(since + COMMIT_INTERVAL),
                    None => None,
                }
            };
            match deadline {
                Some(deadline) => {
                    let now = Instant::now();
                    if now >= deadline {
                        break false;
                    }
                    let _ = timeout(deadline - now, shared.wake.notified()).await;
                }
                None => shared.wake.notified().await,
            }
        };
        let watermark = {
            let mut state = shared.state.lock().unwrap();
            let epoch = std::mem::take(&mut state.dirty);
            state.since = None;
            state.flush_wanted = false;
            *shared.committing.lock().unwrap() = epoch;
            state.last_seq
        };
        let mut blocks: Vec<(u64, Block)> = shared
            .committing
            .lock()
            .unwrap()
            .iter()
            .map(|(index, block)| (*index, block.clone()))
            .collect();
        blocks.sort_unstable_by_key(|(index, _)| *index);
        let settled = shared.progress.borrow().clone();
        if blocks.is_empty() && settled.committed == settled.durable {
            // Nothing new since the last durable commit: the barrier is free.
            shared.progress.send_modify(|p| {
                p.committed = watermark;
                p.durable = watermark;
            });
            continue;
        }
        let mut delay = Duration::from_millis(100);
        let generation = loop {
            match commit(&mut conn, &target, &blocks, sync).await {
                Ok(generation) => break generation,
                Err(error) => {
                    eprintln!("postgres commit of {} blocks failed: {error}", blocks.len());
                    shared
                        .progress
                        .send_modify(|p| p.error = Some(error.to_string()));
                    sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(5));
                    if conn.ping().await.is_err() {
                        match connect(&target).await {
                            Ok(fresh) => conn = fresh,
                            Err(error) => {
                                eprintln!("postgres reconnect failed: {error}");
                                shared
                                    .progress
                                    .send_modify(|p| p.error = Some(error.to_string()));
                            }
                        }
                    }
                }
            }
        };
        {
            let mut committing = shared.committing.lock().unwrap();
            cache.commit(committing.iter());
            if let Some(disk) = &disk {
                for (index, block) in committing.iter() {
                    disk.put(*index, block.clone());
                }
            }
            committing.clear();
        }
        if let Some(disk) = &disk {
            disk.moved(generation, false).await;
        }
        shared.progress.send_modify(|p| {
            p.committed = watermark;
            if sync {
                p.durable = watermark;
            }
            p.error = None;
        });
    }
}

async fn commit(
    conn: &mut PgConnection,
    target: &Target,
    blocks: &[(u64, Block)],
    sync: bool,
) -> sqlx::Result<i64> {
    let mut tx = conn.begin().await?;
    if !sync {
        sqlx::query("SET LOCAL synchronous_commit TO off")
            .execute(&mut *tx)
            .await?;
    }
    let upsert = format!(
        "INSERT INTO {t} (idx, data) SELECT * FROM unnest($1::int8[], $2::bytea[]) \
         ON CONFLICT (idx) DO UPDATE SET data = EXCLUDED.data \
         WHERE {t}.data IS DISTINCT FROM EXCLUDED.data",
        t = target.table
    );
    let live: Vec<(i64, &[u8])> = blocks
        .iter()
        .filter_map(|(index, block)| block.as_ref().map(|b| (*index as i64, b.as_ref())))
        .collect();
    for chunk in live.chunks(UPSERT_ROWS) {
        let (indexes, data): (Vec<i64>, Vec<&[u8]>) = chunk.iter().copied().unzip();
        sqlx::query(&upsert)
            .bind(indexes)
            .bind(data)
            .execute(&mut *tx)
            .await?;
    }
    let holes: Vec<i64> = blocks
        .iter()
        .filter(|(_, block)| block.is_none())
        .map(|(index, _)| *index as i64)
        .collect();
    let delete = format!("DELETE FROM {} WHERE idx = ANY($1)", target.table);
    for chunk in holes.chunks(DELETE_ROWS) {
        sqlx::query(&delete).bind(chunk).execute(&mut *tx).await?;
    }
    // Always write something, so a flush commit has a WAL record to make durable.
    let generation: i64 = sqlx::query_scalar(
        "UPDATE ukdisk_volumes SET generation = generation + 1 WHERE id = $1 RETURNING generation",
    )
    .bind(target.volume)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(&target.channel)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(generation)
}
