// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! Compare a local file with PostgreSQL volumes in write-back and
//! write-through mode: 4 KiB operations at queue depth one and eight, and
//! sequential 1 MiB transfers. Pass `postgres://user:password@host/database`.
//! `RBD_BENCH_STORAGE=extended` moves the created volume's blocks to TOAST
//! for comparison with the inline default.

use futures_util::{StreamExt, stream::FuturesUnordered};
use rbd::{Backend, FileBackend, PgBackend, PgOptions};
use std::{
    io,
    time::{Duration, Instant},
};

const BLOCK: usize = 4096;
const MIB: usize = 1 << 20;
const SIZE: usize = 32 * MIB;
const SMALL: usize = 64;
const PARALLEL: usize = 256;
const DEPTH: usize = 8;

fn stats(label: &str, mut times: Vec<Duration>, total: Duration) {
    times.sort();
    let ms = |t: Duration| t.as_secs_f64() * 1000.;
    println!(
        "{label}: p50 {:.3} ms, p95 {:.3} ms, {:.1} IOPS",
        ms(times[(times.len() - 1) / 2]),
        ms(times[(times.len() * 95).div_ceil(100) - 1]),
        times.len() as f64 / total.as_secs_f64()
    );
}

// Queue depth one: distinct 4 KiB blocks at the start of every 128 KiB.
fn small(i: usize) -> u64 {
    ((i * 13 % SMALL) * 32 * BLOCK) as u64
}
// Queue depth eight: the block in the middle of each 128 KiB.
fn parallel(i: usize) -> u64 {
    ((i * 37 % PARALLEL) * 32 * BLOCK + 16 * BLOCK) as u64
}

async fn measure(disk: &impl Backend, marker: u8, previous: u8) -> io::Result<()> {
    for phase in ["first read", "warm read", "write"] {
        let mut times = vec![];
        let begin = Instant::now();
        for i in 0..SMALL {
            let start = Instant::now();
            if phase == "write" {
                disk.write(small(i), vec![marker; BLOCK]).await?;
            } else {
                let data = disk.read(small(i), vec![0; BLOCK]).await?;
                if data.iter().any(|&b| b != previous) {
                    return Err(io::Error::other("read verification failed"));
                }
            }
            times.push(start.elapsed());
        }
        let total = begin.elapsed();
        stats(&format!("4 KiB {phase}, depth 1"), times, total);
        if phase == "write" {
            let start = Instant::now();
            disk.flush().await?;
            let flush = start.elapsed();
            println!(
                "final flush {:.3} ms, writes including flush {:.1} IOPS",
                flush.as_secs_f64() * 1000.,
                SMALL as f64 / (total + flush).as_secs_f64()
            );
        }
    }
    for phase in ["read", "write"] {
        let begin = Instant::now();
        let mut pending = FuturesUnordered::new();
        let mut times = vec![];
        for i in 0..PARALLEL {
            pending.push(async move {
                let start = Instant::now();
                if phase == "write" {
                    disk.write(parallel(i), vec![marker; BLOCK]).await?;
                } else {
                    let data = disk.read(parallel(i), vec![0; BLOCK]).await?;
                    if data.iter().any(|&b| b != previous) {
                        return Err(io::Error::other("parallel read verification failed"));
                    }
                }
                Ok::<_, io::Error>(start.elapsed())
            });
            if pending.len() == DEPTH {
                times.push(pending.next().await.unwrap()?);
            }
        }
        while let Some(t) = pending.next().await {
            times.push(t?);
        }
        let mut total = begin.elapsed();
        if phase == "write" {
            disk.flush().await?;
            total = begin.elapsed();
        }
        stats(
            &format!("4 KiB {phase}, depth {DEPTH}, incl. flush"),
            times,
            total,
        );
    }
    let begin = Instant::now();
    for i in 0..SIZE / MIB {
        let data = disk.read((i * MIB) as u64, vec![0; MIB]).await?;
        if data[BLOCK..BLOCK * 2].iter().any(|&b| b != previous) {
            return Err(io::Error::other("sequential verification failed"));
        }
    }
    println!(
        "1 MiB sequential read: {:.1} MiB/s",
        (SIZE / MIB) as f64 / begin.elapsed().as_secs_f64()
    );
    let begin = Instant::now();
    for i in 0..SIZE / MIB {
        disk.write((i * MIB) as u64, vec![marker; MIB]).await?;
    }
    disk.flush().await?;
    println!(
        "1 MiB sequential write including flush: {:.1} MiB/s",
        (SIZE / MIB) as f64 / begin.elapsed().as_secs_f64()
    );
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::args()
        .nth(1)
        .ok_or("pass postgres://user:password@host/database")?;
    let mut nonce = [0; 8];
    getrandom::fill(&mut nonce).map_err(io::Error::other)?;
    let name = format!("bench-{:016x}", u64::from_be_bytes(nonce));
    let uri = format!("{url}#{name}");
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("local.img");
    std::fs::write(&file, vec![1; SIZE])?;
    println!("local file");
    measure(&FileBackend::open(file, true)?, 2, 1).await?;
    let seed = PgBackend::open(&uri, true, Some(SIZE as u64)).await?;
    let pool = sqlx::PgPool::connect(&url).await?;
    let id: i64 = sqlx::query_scalar("SELECT id FROM ukdisk_volumes WHERE name = $1")
        .bind(&name)
        .fetch_one(&pool)
        .await?;
    if rbd::env_var("BENCH_STORAGE").as_deref() == Some("extended") {
        sqlx::raw_sql(&format!(
            "ALTER TABLE ukdisk_blocks_{id} ALTER COLUMN data SET STORAGE EXTENDED"
        ))
        .execute(&pool)
        .await?;
        println!("(blocks stored out of line, TOAST)");
    }
    let result = async {
        let begin = Instant::now();
        for i in 0..SIZE / MIB {
            seed.write((i * MIB) as u64, vec![1; MIB]).await?;
        }
        seed.flush().await?;
        println!(
            "initial 1 MiB sequential write including flush: {:.1} MiB/s",
            (SIZE / MIB) as f64 / begin.elapsed().as_secs_f64()
        );
        drop(seed);
        println!("PostgreSQL write-back");
        measure(&PgBackend::open(&uri, true, None).await?, 2, 1).await?;
        println!("PostgreSQL write-through");
        let through = PgOptions {
            write_through: true,
            ..Default::default()
        };
        measure(
            &PgBackend::open_with(&uri, true, None, through).await?,
            3,
            2,
        )
        .await?;
        // A guest reading a file: 4 KiB at a time, sequentially, cold caches.
        let cold = |readahead: bool, disk_cache: Option<std::path::PathBuf>| PgOptions {
            readahead,
            disk_cache: disk_cache.map(|dir| (dir, 64 << 20)),
            ..Default::default()
        };
        let cache_dir = dir.path().join("pg-cache");
        for (label, options) in [
            ("readahead off", cold(false, None)),
            ("readahead on", cold(true, None)),
            (
                "readahead on, filling the SSD cache",
                cold(true, Some(cache_dir.clone())),
            ),
            ("from the SSD cache", cold(true, Some(cache_dir.clone()))),
        ] {
            let disk = PgBackend::open_with(&uri, true, None, options).await?;
            let begin = Instant::now();
            for i in 0..(8 * MIB) / BLOCK {
                disk.read((i * BLOCK) as u64, vec![0; BLOCK]).await?;
            }
            let elapsed = begin.elapsed();
            println!(
                "cold sequential 4 KiB reads over 8 MiB, {label}: {:.1} MiB/s, {:.0} IOPS",
                8. / elapsed.as_secs_f64(),
                (8 * MIB / BLOCK) as f64 / elapsed.as_secs_f64()
            );
            // Let the cache writer drain before the next open takes the directory.
            tokio::time::sleep(Duration::from_millis(300)).await;
            drop(disk);
        }
        let reader = PgBackend::open(&uri, false, None).await?;
        for i in 0..SIZE / MIB {
            let data = reader.read((i * MIB) as u64, vec![0; MIB]).await?;
            if data.iter().any(|&b| b != 3) {
                return Err(io::Error::other("cold verification failed"));
            }
        }
        println!("Independent PostgreSQL reader verified all {SIZE} bytes");
        Ok::<_, io::Error>(())
    }
    .await;
    sqlx::query("DELETE FROM ukdisk_volumes WHERE id = $1")
        .bind(id)
        .execute(&pool)
        .await?;
    sqlx::raw_sql(&format!("DROP TABLE ukdisk_blocks_{id}"))
        .execute(&pool)
        .await?;
    result?;
    Ok(())
}
