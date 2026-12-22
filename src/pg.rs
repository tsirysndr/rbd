// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! A sparse volume in PostgreSQL. `ukdisk_volumes` names each volume and
//! records its size; `ukdisk_blocks_<id>` holds one row per written 4 KiB
//! block, keyed by block index, with the payload inline in the heap page.
//! Zero blocks have no row. Writes are acknowledged from memory and committed
//! in transactions (writeback.rs); reads come from the pending blocks, a
//! clean block cache, then the pool.

mod cache;
mod disk;
mod writeback;

use crate::{Backend, readahead::Readahead};
use bytes::Bytes;
use cache::BlockCache;
use futures_util::{StreamExt, stream::FuturesUnordered};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgListener, PgPoolOptions},
};
use std::{io, ops::Range, path::PathBuf, str::FromStr, sync::Arc};
use tokio::sync::watch;

/// Part of the stored format: the row size. Changing it means a new format.
pub const BLOCK: usize = 4096;
const FORMAT: i32 = 1;
/// Blocks per query: 256 KiB. A read of 1 MiB runs four queries concurrently.
const FETCH_BLOCKS: usize = 64;
const FETCH_WINDOW: usize = 8;
/// First key of the advisory locks: "UKDI". The second is 0 for the schema
/// and the volume id for its write lease.
const NAMESPACE: i32 = 0x554B_4449;

/// A block's contents. `None` is a hole: all zero, with no row.
pub type Block = Option<Bytes>;

const SCHEMA: &str = "CREATE TABLE IF NOT EXISTS ukdisk_volumes (\
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, \
    name text NOT NULL UNIQUE, \
    size bigint NOT NULL CHECK (size > 0 AND size % 512 = 0), \
    block integer NOT NULL, \
    format integer NOT NULL, \
    generation bigint NOT NULL DEFAULT 0, \
    created_at timestamptz NOT NULL DEFAULT now())";

#[derive(Clone, Debug)]
pub struct PgOptions {
    /// Pool size for reads. The writer and a reader's listener hold one more each.
    pub connections: u32,
    /// Clean block cache, in bytes.
    pub cache_bytes: u64,
    /// Commit each write request durably before acknowledging it.
    pub write_through: bool,
    /// Acknowledged writes kept in memory before further writes wait for a commit.
    pub pending_bytes: u64,
    /// A directory for a persistent cache of clean blocks, and its size in
    /// bytes. One provider per directory; it survives restarts as long as no
    /// commit happens in between.
    pub disk_cache: Option<(PathBuf, u64)>,
    /// Fetch ahead of sequential reads, up to `READAHEAD_MAX` blocks.
    pub readahead: bool,
}

/// Readahead starts at this many blocks (256 KiB) and doubles while reads stay sequential.
const READAHEAD_INITIAL: u64 = 64;
/// Up to 8 MiB ahead of the reader.
const READAHEAD_MAX: u64 = 2048;

impl Default for PgOptions {
    fn default() -> Self {
        Self {
            connections: 16,
            cache_bytes: 128 << 20,
            write_through: false,
            pending_bytes: 64 << 20,
            disk_cache: None,
            readahead: true,
        }
    }
}

struct Queries {
    range: String,
    set: String,
}

/// A readahead task: the blocks it fetches, its completion, its handle.
type Inflight = (Range<u64>, watch::Receiver<bool>, tokio::task::AbortHandle);

/// What a fetch needs, shared with readahead tasks.
struct Core {
    pool: PgPool,
    queries: Queries,
    cache: Arc<BlockCache>,
    disk: Option<Arc<disk::DiskCache>>,
    /// Ranges a readahead task is fetching: a read of one of their blocks
    /// waits for it rather than querying the same blocks again.
    inflight: std::sync::Mutex<Vec<Inflight>>,
}

pub struct PgBackend {
    core: Arc<Core>,
    size: u64,
    writer: Option<writeback::Writer>,
    write_through: bool,
    listener: Option<tokio::task::AbortHandle>,
    readahead: Option<Readahead>,
}

impl Drop for PgBackend {
    fn drop(&mut self) {
        if let Some(task) = &self.listener {
            task.abort();
        }
        // Readahead tasks would otherwise keep the cache directory locked.
        for (_, _, task) in self.core.inflight.lock().unwrap().drain(..) {
            task.abort();
        }
    }
}

fn other(error: sqlx::Error) -> io::Error {
    io::Error::other(error)
}

fn copy_block(block: &Block, start: usize, dst: &mut [u8]) {
    match block {
        Some(data) => dst.copy_from_slice(&data[start..start + dst.len()]),
        None => dst.fill(0),
    }
}

fn from_row(index: i64, data: Vec<u8>) -> io::Result<(u64, Block)> {
    if data.len() != BLOCK || index < 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "corrupt block row",
        ));
    }
    Ok((index as u64, Some(Bytes::from(data))))
}

/// Create the volume table and open it, or look an existing volume up.
async fn open_volume(
    pool: &PgPool,
    name: &str,
    writable: bool,
    create_size: Option<u64>,
) -> io::Result<(i64, u64, i64)> {
    let mut conn = pool.acquire().await.map_err(other)?;
    sqlx::query("SELECT pg_advisory_lock($1, 0)")
        .bind(NAMESPACE)
        .execute(&mut *conn)
        .await
        .map_err(other)?;
    let schema = sqlx::raw_sql(SCHEMA).execute(&mut *conn).await;
    sqlx::query("SELECT pg_advisory_unlock($1, 0)")
        .bind(NAMESPACE)
        .execute(&mut *conn)
        .await
        .map_err(other)?;
    drop(conn);
    if writable {
        // A read-only role may lack CREATE: its SELECT below reports a missing table.
        schema.map_err(other)?;
    }
    let mut tx = pool.begin().await.map_err(other)?;
    if let Some(size) = create_size {
        if !writable || size == 0 || size % 512 != 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "creation requires --write and a positive size divisible by 512",
            ));
        }
        let id: Option<i64> = sqlx::query_scalar(
            "INSERT INTO ukdisk_volumes (name, size, block, format) VALUES ($1, $2, $3, $4) \
             ON CONFLICT (name) DO NOTHING RETURNING id",
        )
        .bind(name)
        .bind(size as i64)
        .bind(BLOCK as i32)
        .bind(FORMAT)
        .fetch_optional(&mut *tx)
        .await
        .map_err(other)?;
        let Some(id) = id else {
            return Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "volume already exists",
            ));
        };
        // One table per volume: the index key is the bare block number.
        // STORAGE MAIN keeps a block in its heap page, so a read is one index
        // probe and one page, and never a TOAST lookup. The fill factor leaves
        // room for HOT updates of compressed blocks. Overwrites create dead
        // rows quickly, so the table vacuums early.
        let table = format!("ukdisk_blocks_{id}");
        sqlx::raw_sql(&format!(
            "CREATE TABLE {table} (idx bigint PRIMARY KEY, data bytea NOT NULL) \
             WITH (fillfactor = 85, autovacuum_vacuum_scale_factor = 0.02, \
             autovacuum_analyze_scale_factor = 0.05, autovacuum_vacuum_cost_delay = 0); \
             ALTER TABLE {table} ALTER COLUMN data SET STORAGE MAIN"
        ))
        .execute(&mut *tx)
        .await
        .map_err(other)?;
        // lz4 needs a server built with it; pglz stays otherwise.
        sqlx::raw_sql("SAVEPOINT compression")
            .execute(&mut *tx)
            .await
            .map_err(other)?;
        let lz4 = sqlx::raw_sql(&format!(
            "ALTER TABLE {table} ALTER COLUMN data SET COMPRESSION lz4"
        ))
        .execute(&mut *tx)
        .await;
        sqlx::raw_sql(if lz4.is_ok() {
            "RELEASE SAVEPOINT compression"
        } else {
            "ROLLBACK TO SAVEPOINT compression"
        })
        .execute(&mut *tx)
        .await
        .map_err(other)?;
        tx.commit().await.map_err(other)?;
        return Ok((id, size, 0));
    }
    let row: Option<(i64, i64, i32, i32, i64)> = sqlx::query_as(
        "SELECT id, size, block, format, generation FROM ukdisk_volumes WHERE name = $1",
    )
    .bind(name)
    .fetch_optional(&mut *tx)
    .await
    .map_err(other)?;
    let Some((id, size, block, format, generation)) = row else {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            "volume does not exist (create it with --create)",
        ));
    };
    if block != BLOCK as i32 || format != FORMAT || size <= 0 || size % 512 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            format!("volume format {format} with {block}-byte blocks is not supported"),
        ));
    }
    Ok((id, size as u64, generation))
}

impl PgBackend {
    /// Open `postgres://user:password@host/database#volume`, or create the
    /// volume with the given byte size. Creation and writing need `writable`.
    pub async fn open(uri: &str, writable: bool, create_size: Option<u64>) -> io::Result<Self> {
        Self::open_with(uri, writable, create_size, PgOptions::default()).await
    }

    pub async fn open_with(
        uri: &str,
        writable: bool,
        create_size: Option<u64>,
        options: PgOptions,
    ) -> io::Result<Self> {
        let (url, name) = uri
            .rsplit_once('#')
            .filter(|(url, name)| {
                (url.starts_with("postgres://") || url.starts_with("postgresql://"))
                    && !name.is_empty()
            })
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected postgres://user:password@host/database#volume",
                )
            })?;
        let connect = PgConnectOptions::from_str(url)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        // A reader's notification listener holds one pool connection for good.
        let pool = PgPoolOptions::new()
            .max_connections(options.connections.max(1) + u32::from(!writable))
            .connect_with(connect.clone())
            .await
            .map_err(other)?;
        let (id, size, generation) = open_volume(&pool, name, writable, create_size).await?;
        let table = format!("ukdisk_blocks_{id}");
        let channel = format!("ukdisk_{id}");
        let cache = Arc::new(BlockCache::new(options.cache_bytes));
        let disk = match &options.disk_cache {
            Some((dir, bytes)) => {
                let volume = format!(
                    "{}:{}/{}#{id}",
                    connect.get_host(),
                    connect.get_port(),
                    connect.get_database().unwrap_or_default()
                );
                Some(Arc::new(
                    disk::DiskCache::open(dir, *bytes, &volume, generation).await?,
                ))
            }
            None => None,
        };
        let queries = Queries {
            range: format!("SELECT idx, data FROM {table} WHERE idx BETWEEN $1 AND $2"),
            set: format!("SELECT idx, data FROM {table} WHERE idx = ANY($1)"),
        };
        let (writer, listener) = if writable {
            let writer = writeback::Writer::start(
                connect,
                id,
                table,
                channel,
                cache.clone(),
                disk.clone(),
                options.pending_bytes,
            )
            .await?;
            (Some(writer), None)
        } else {
            // Listen before serving any read, so no commit goes unnoticed.
            let mut listener = PgListener::connect_with(&pool).await.map_err(other)?;
            listener.listen(&channel).await.map_err(other)?;
            let cache = cache.clone();
            let disk = disk.clone();
            let pool = pool.clone();
            let task = tokio::spawn(async move {
                loop {
                    match listener.try_recv().await {
                        // None: the listener reconnected and may have missed a commit.
                        Ok(_) => {
                            cache.clear();
                            if let Some(disk) = &disk {
                                let generation: Result<i64, _> = sqlx::query_scalar(
                                    "SELECT generation FROM ukdisk_volumes WHERE id = $1",
                                )
                                .bind(id)
                                .fetch_one(&pool)
                                .await;
                                match generation {
                                    Ok(generation) => disk.moved(generation, true).await,
                                    Err(_) => disk.moved(-1, true).await,
                                }
                            }
                        }
                        Err(_) => return cache.disable(),
                    }
                }
            });
            (None, Some(task.abort_handle()))
        };
        Ok(Self {
            core: Arc::new(Core {
                pool,
                queries,
                cache,
                disk,
                inflight: Default::default(),
            }),
            size,
            writer,
            write_through: options.write_through,
            listener,
            readahead: options
                .readahead
                .then(|| Readahead::new(READAHEAD_INITIAL, READAHEAD_MAX)),
        })
    }

    fn check_range(&self, offset: u64, len: usize) -> io::Result<()> {
        if offset > self.size || len as u64 > self.size - offset {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn local(&self, index: u64) -> Option<Block> {
        self.writer
            .as_ref()
            .and_then(|writer| writer.pending(index))
            .or_else(|| self.core.cache.get(index))
    }

    /// One block, for a partial overwrite.
    async fn block(&self, index: u64) -> io::Result<Block> {
        if let Some(block) = self.local(index) {
            return Ok(block);
        }
        let generation = self.core.cache.generation();
        let blocks = self.core.fetch_blocks(&[index], generation).await?;
        Ok(blocks
            .into_iter()
            .next()
            .map(|(_, block)| block)
            .unwrap_or(None))
    }

    /// Fill a sorted group of missing pieces.
    async fn fetch(
        &self,
        group: &mut [(u64, usize, &mut [u8])],
        generation: u64,
    ) -> io::Result<()> {
        let indexes: Vec<u64> = group.iter().map(|(index, _, _)| *index).collect();
        let blocks = self.core.fetch_blocks(&indexes, generation).await?;
        let mut found = blocks.into_iter().peekable();
        for (index, start, dst) in group.iter_mut() {
            while found.peek().is_some_and(|(i, _)| i < index) {
                found.next();
            }
            let block = match found.peek() {
                Some((i, _)) if i == index => found.next().unwrap().1,
                _ => None,
            };
            copy_block(&block, *start, dst);
        }
        Ok(())
    }

    /// Wait for readahead tasks that are fetching blocks of `first..=last`.
    async fn await_inflight(&self, first: u64, last: u64) {
        let waits: Vec<_> = {
            let mut inflight = self.core.inflight.lock().unwrap();
            inflight.retain(|(_, rx, _)| !*rx.borrow());
            inflight
                .iter()
                .filter(|(range, _, _)| range.start <= last && first < range.end)
                .map(|(_, rx, _)| rx.clone())
                .collect()
        };
        for mut rx in waits {
            let _ = rx.wait_for(|done| *done).await;
        }
    }
}

impl Core {
    /// The blocks `indexes` (sorted) hold, from the SSD cache or the
    /// database, as (index, block) pairs; holes are present as `None`. Each
    /// is installed in the caches unless a commit intervened.
    async fn fetch_blocks(
        &self,
        indexes: &[u64],
        generation: u64,
    ) -> io::Result<Vec<(u64, Block)>> {
        let mut blocks = Vec::with_capacity(indexes.len());
        let mut wanted: Vec<u64> = indexes.to_vec();
        if let Some(disk) = self.disk.as_ref().filter(|d| d.enabled()) {
            let hits = disk.get_many(indexes).await;
            if !hits.is_empty() {
                wanted.retain(|index| !hits.iter().any(|(i, _)| i == index));
                for (index, block) in &hits {
                    self.cache.insert_fetched(*index, block.clone(), generation);
                }
                blocks.extend(hits);
            }
        }
        if !wanted.is_empty() {
            let (first, last) = (wanted[0], wanted[wanted.len() - 1]);
            let rows: Vec<(i64, Vec<u8>)> = if last - first + 1 == wanted.len() as u64 {
                sqlx::query_as(&self.queries.range)
                    .bind(first as i64)
                    .bind(last as i64)
                    .fetch_all(&self.pool)
                    .await
            } else {
                let set: Vec<i64> = wanted.iter().map(|index| *index as i64).collect();
                sqlx::query_as(&self.queries.set)
                    .bind(set)
                    .fetch_all(&self.pool)
                    .await
            }
            .map_err(other)?;
            let mut found = rows
                .into_iter()
                .map(|(index, data)| from_row(index, data))
                .collect::<io::Result<Vec<_>>>()?;
            found.sort_unstable_by_key(|(index, _)| *index);
            let mut found = found.into_iter().peekable();
            // The generation check also keeps a block fetched before a commit
            // out of the SSD cache: the committer's own blocks follow the bump.
            let fresh = self.cache.generation() == generation;
            for index in wanted {
                while found.peek().is_some_and(|(i, _)| *i < index) {
                    found.next();
                }
                let block = match found.peek() {
                    Some((i, _)) if *i == index => found.next().unwrap().1,
                    _ => None,
                };
                self.cache.insert_fetched(index, block.clone(), generation);
                if fresh && let Some(disk) = &self.disk {
                    disk.put(index, block.clone());
                }
                blocks.push((index, block));
            }
            blocks.sort_unstable_by_key(|(index, _)| *index);
        }
        Ok(blocks)
    }

    /// Fetch `range` into the caches in the background.
    fn spawn_readahead(self: &Arc<Self>, range: Range<u64>) {
        let (tx, rx) = watch::channel(false);
        let core = self.clone();
        let blocks = range.clone();
        let task = tokio::spawn(async move {
            let generation = core.cache.generation();
            let mut pending = FuturesUnordered::new();
            let mut group = Vec::with_capacity(FETCH_BLOCKS);
            let mut groups = Vec::new();
            for index in blocks {
                if core.cache.get(index).is_none() {
                    group.push(index);
                    if group.len() == FETCH_BLOCKS {
                        groups.push(std::mem::take(&mut group));
                    }
                }
            }
            if !group.is_empty() {
                groups.push(group);
            }
            for group in groups {
                let core = core.clone();
                pending.push(async move { core.fetch_blocks(&group, generation).await });
                if pending.len() == FETCH_WINDOW / 2 {
                    pending.next().await;
                }
            }
            while pending.next().await.is_some() {}
            let _ = tx.send(true);
        });
        self.inflight
            .lock()
            .unwrap()
            .push((range, rx, task.abort_handle()));
    }
}

impl Backend for PgBackend {
    fn size(&self) -> u64 {
        self.size
    }
    fn writable(&self) -> bool {
        self.writer.is_some()
    }

    async fn read(&self, offset: u64, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
        self.check_range(offset, buf.len())?;
        if buf.is_empty() {
            return Ok(buf);
        }
        let (first, last) = (
            offset / BLOCK as u64,
            (offset + buf.len() as u64 - 1) / BLOCK as u64,
        );
        self.await_inflight(first, last).await;
        if let Some(readahead) = &self.readahead
            && let Some(range) = readahead.observe(first, last, self.size.div_ceil(BLOCK as u64))
        {
            self.core.spawn_readahead(range);
        }
        let mut missing = Vec::new();
        let mut rest = buf.as_mut_slice();
        let mut pos = offset;
        while !rest.is_empty() {
            let start = (pos % BLOCK as u64) as usize;
            let n = rest.len().min(BLOCK - start);
            let (piece, tail) = rest.split_at_mut(n);
            let index = pos / BLOCK as u64;
            match self.local(index) {
                Some(block) => copy_block(&block, start, piece),
                None => missing.push((index, start, piece)),
            }
            pos += n as u64;
            rest = tail;
        }
        if !missing.is_empty() {
            let generation = self.core.cache.generation();
            let mut pending = FuturesUnordered::new();
            for group in missing.chunks_mut(FETCH_BLOCKS) {
                pending.push(self.fetch(group, generation));
                if pending.len() == FETCH_WINDOW {
                    pending.next().await.unwrap()?;
                }
            }
            while let Some(result) = pending.next().await {
                result?;
            }
        }
        drop(missing);
        Ok(buf)
    }

    async fn write(&self, offset: u64, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        let writer = self
            .writer
            .as_ref()
            .ok_or(io::ErrorKind::PermissionDenied)?;
        self.check_range(offset, buf.len())?;
        if buf.is_empty() {
            return Ok(buf);
        }
        let mut blocks = Vec::with_capacity(buf.len() / BLOCK + 2);
        let mut src = buf.as_slice();
        let mut pos = offset;
        while !src.is_empty() {
            let index = pos / BLOCK as u64;
            let start = (pos % BLOCK as u64) as usize;
            let n = src.len().min(BLOCK - start);
            let data = if n == BLOCK {
                Bytes::copy_from_slice(&src[..n])
            } else {
                let mut base = match self.block(index).await? {
                    Some(block) => block.to_vec(),
                    None => vec![0; BLOCK],
                };
                base[start..start + n].copy_from_slice(&src[..n]);
                Bytes::from(base)
            };
            let block = data.iter().any(|&b| b != 0).then_some(data);
            blocks.push((index, block));
            pos += n as u64;
            src = &src[n..];
        }
        let seq = writer.submit(blocks).await?;
        if self.write_through {
            writer.flush_to(seq).await?;
        }
        Ok(buf)
    }

    async fn flush(&self) -> io::Result<()> {
        match &self.writer {
            Some(writer) => writer.flush_to(writer.last_seq()).await,
            None => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// `RBD_PG_TEST_URL=postgres://user@host/db` enables these tests.
    fn database() -> Option<String> {
        let url = crate::env_var("PG_TEST_URL");
        if url.is_none() {
            eprintln!("skipped: set RBD_PG_TEST_URL to run the PostgreSQL tests");
        }
        url
    }

    fn volume_uri(url: &str) -> String {
        let mut nonce = [0; 8];
        getrandom::fill(&mut nonce).unwrap();
        format!("{url}#test-{:016x}", u64::from_be_bytes(nonce))
    }

    async fn remove(url: &str, uri: &str) {
        let name = uri.rsplit_once('#').unwrap().1;
        let pool = PgPool::connect(url).await.unwrap();
        let id: i64 = sqlx::query_scalar("DELETE FROM ukdisk_volumes WHERE name = $1 RETURNING id")
            .bind(name)
            .fetch_one(&pool)
            .await
            .unwrap();
        sqlx::raw_sql(&format!("DROP TABLE ukdisk_blocks_{id}"))
            .execute(&pool)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn sparse_volume_reopens_without_losing_untouched_bytes() {
        let Some(url) = database() else { return };
        let uri = volume_uri(&url);
        let size = 2 * BLOCK as u64 + 512;
        let volume = PgBackend::open(&uri, true, Some(size)).await.unwrap();
        let mut expected = vec![0; size as usize];
        for (offset, data) in [
            (0, vec![7; BLOCK]),
            (BLOCK - 3, vec![2; 7]),
            (BLOCK + 1, vec![4; 2]),
            (size as usize - 1, vec![6]),
        ] {
            volume.write(offset as u64, data.clone()).await.unwrap();
            expected[offset..offset + data.len()].copy_from_slice(&data);
        }
        // Read-your-writes before any commit.
        assert_eq!(
            volume.read(0, vec![1; size as usize]).await.unwrap(),
            expected
        );
        volume.flush().await.unwrap();
        assert!(volume.write(size, vec![2]).await.is_err());
        assert!(volume.read(u64::MAX, vec![0]).await.is_err());
        drop(volume);
        assert!(PgBackend::open(&uri, true, Some(size)).await.is_err());
        let reader = PgBackend::open(&uri, false, None).await.unwrap();
        assert_eq!(reader.size(), size);
        assert_eq!(
            reader.read(0, vec![99; size as usize]).await.unwrap(),
            expected
        );
        assert!(reader.write(0, vec![3]).await.is_err());
        reader.flush().await.unwrap();
        // Zero blocks are holes: no row.
        let writer = PgBackend::open(&uri, true, None).await.unwrap();
        writer.write(0, vec![0; BLOCK]).await.unwrap();
        writer.flush().await.unwrap();
        let id: i64 = sqlx::query_scalar("SELECT id FROM ukdisk_volumes WHERE name = $1")
            .bind(uri.rsplit_once('#').unwrap().1)
            .fetch_one(&writer.core.pool)
            .await
            .unwrap();
        let rows: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM ukdisk_blocks_{id}"))
            .fetch_one(&writer.core.pool)
            .await
            .unwrap();
        assert_eq!(rows, 2);
        drop(writer);
        remove(&url, &uri).await;
    }

    #[tokio::test]
    async fn second_writer_is_refused_and_reader_sees_commits() {
        let Some(url) = database() else { return };
        let uri = volume_uri(&url);
        let writer = PgBackend::open(&uri, true, Some(BLOCK as u64 * 4))
            .await
            .unwrap();
        let busy = PgBackend::open(&uri, true, None).await.err().unwrap();
        assert_eq!(busy.kind(), io::ErrorKind::ResourceBusy);
        let reader = PgBackend::open(&uri, false, None).await.unwrap();
        assert_eq!(reader.read(BLOCK as u64, vec![1; 8]).await.unwrap(), [0; 8]);
        writer.write(BLOCK as u64, vec![5; BLOCK]).await.unwrap();
        writer.flush().await.unwrap();
        // The commit's notification empties the reader's cache.
        let mut seen = false;
        for _ in 0..100 {
            if reader.read(BLOCK as u64, vec![1; 8]).await.unwrap() == [5; 8] {
                seen = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(seen, "reader kept stale cached data after a commit");
        drop(reader);
        drop(writer);
        let writer = PgBackend::open_with(
            &uri,
            true,
            None,
            PgOptions {
                write_through: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        writer.write(0, vec![9; 100]).await.unwrap();
        drop(writer);
        let reader = PgBackend::open(&uri, false, None).await.unwrap();
        let mut expected = vec![0; BLOCK];
        expected[..100].fill(9);
        assert_eq!(reader.read(0, vec![1; BLOCK]).await.unwrap(), expected);
        drop(reader);
        remove(&url, &uri).await;
    }

    #[tokio::test]
    async fn ssd_cache_survives_a_restart_until_another_provider_commits() {
        let Some(url) = database() else { return };
        let uri = volume_uri(&url);
        let dir = tempfile::tempdir().unwrap();
        let cached = || PgOptions {
            disk_cache: Some((dir.path().to_path_buf(), 1 << 20)),
            cache_bytes: 1 << 20,
            ..Default::default()
        };
        let disk = PgBackend::open_with(&uri, true, Some(1 << 20), cached())
            .await
            .unwrap();
        for i in 0..16u64 {
            disk.write(i * BLOCK as u64, vec![i as u8 + 1; BLOCK])
                .await
                .unwrap();
        }
        disk.flush().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        drop(disk);
        // Reopened: the committed blocks come from the SSD.
        let disk = PgBackend::open_with(&uri, true, None, cached())
            .await
            .unwrap();
        let hits = disk
            .core
            .disk
            .as_ref()
            .unwrap()
            .get_many(&[0, 5, 15, 40])
            .await;
        assert_eq!(hits.len(), 3);
        assert_eq!(
            disk.read(5 * BLOCK as u64, vec![0; 4]).await.unwrap(),
            [6; 4]
        );
        drop(disk);
        // Another provider commits: the cache is dropped on the next open.
        let other = PgBackend::open(&uri, true, None).await.unwrap();
        other.write(5 * BLOCK as u64, vec![9; BLOCK]).await.unwrap();
        other.flush().await.unwrap();
        drop(other);
        let disk = PgBackend::open_with(&uri, true, None, cached())
            .await
            .unwrap();
        assert!(
            disk.core
                .disk
                .as_ref()
                .unwrap()
                .get_many(&[0, 5])
                .await
                .is_empty()
        );
        assert_eq!(
            disk.read(5 * BLOCK as u64, vec![0; 4]).await.unwrap(),
            [9; 4]
        );
        // Readahead after sequential reads lands in the RAM cache too.
        disk.read(0, vec![0; BLOCK]).await.unwrap();
        disk.read(BLOCK as u64, vec![0; BLOCK]).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(disk.core.cache.get(3).is_some(), "block 3 fetched ahead");
        drop(disk);
        remove(&url, &uri).await;
    }

    #[tokio::test]
    async fn large_reads_and_writes_span_many_blocks() {
        let Some(url) = database() else { return };
        let uri = volume_uri(&url);
        let size = 4 << 20;
        let volume = PgBackend::open_with(
            &uri,
            true,
            Some(size),
            PgOptions {
                cache_bytes: BLOCK as u64 * 4,
                pending_bytes: 1 << 20,
                ..Default::default()
            },
        )
        .await
        .unwrap();
        let pattern: Vec<u8> = (0..size as usize).map(|i| (i / 7) as u8).collect();
        for chunk in 0..4 {
            let offset = chunk * (1 << 20);
            volume
                .write(offset as u64, pattern[offset..offset + (1 << 20)].to_vec())
                .await
                .unwrap();
        }
        // Every other block to zero, 1 MiB at a time, straddling the limit.
        let mut zeroed = pattern.clone();
        for block in (1..size as usize / BLOCK).step_by(2) {
            zeroed[block * BLOCK..(block + 1) * BLOCK].fill(0);
            volume
                .write((block * BLOCK) as u64, vec![0; BLOCK])
                .await
                .unwrap();
        }
        volume.flush().await.unwrap();
        drop(volume);
        let reader = PgBackend::open(&uri, false, None).await.unwrap();
        assert_eq!(
            reader.read(0, vec![1; size as usize]).await.unwrap(),
            zeroed
        );
        assert_eq!(
            reader
                .read(BLOCK as u64 * 3 - 100, vec![1; 300])
                .await
                .unwrap(),
            zeroed[BLOCK * 3 - 100..BLOCK * 3 + 200]
        );
        drop(reader);
        remove(&url, &uri).await;
    }
}
