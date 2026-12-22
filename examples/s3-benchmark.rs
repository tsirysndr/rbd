// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use futures_util::TryStreamExt;
use object_store::{ObjectStore, aws::AmazonS3Builder, path::Path};
use rbd::{Backend, FileBackend, JournalBackend, S3Backend};
use std::{
    io,
    time::{Duration, Instant},
};

const CHUNK: usize = 65536;
const N: usize = 32;
const SIZE: usize = CHUNK * N;

fn stats(label: &str, mut times: Vec<Duration>) {
    times.sort();
    let ms = |t: Duration| t.as_secs_f64() * 1000.;
    println!(
        "{label}: p50 {:.3} ms, p95 {:.3} ms, {:.1} IOPS",
        ms(times[(times.len() - 1) / 2]),
        ms(times[(times.len() * 95).div_ceil(100) - 1]),
        times.len() as f64 / times.iter().sum::<Duration>().as_secs_f64()
    );
}
async fn measure(disk: &impl Backend, marker: u8, previous: u8) -> io::Result<()> {
    for phase in ["first read", "warm read", "write"] {
        let mut times = vec![];
        for i in 0..N {
            let offset = ((i * 13 % N) * CHUNK) as u64;
            let start = Instant::now();
            if phase == "write" {
                disk.write(offset, vec![marker; 4096]).await?;
            } else {
                let data = disk.read(offset, vec![0; 4096]).await?;
                if data.iter().any(|&b| b != previous) {
                    return Err(io::Error::other("read verification failed"));
                }
            }
            times.push(start.elapsed());
        }
        let sum: Duration = times.iter().sum();
        stats(phase, times);
        if phase == "write" {
            let start = Instant::now();
            disk.flush().await?;
            let flush = start.elapsed();
            println!(
                "final flush {:.3} ms, writes including flush {:.1} IOPS",
                flush.as_secs_f64() * 1000.,
                N as f64 / (sum + flush).as_secs_f64()
            );
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let base = std::env::args()
        .nth(1)
        .ok_or("pass s3://bucket/benchmark-prefix")?;
    let (bucket, prefix) = base
        .strip_prefix("s3://")
        .and_then(|s| s.split_once('/'))
        .filter(|(_, p)| !p.is_empty())
        .ok_or("invalid prefix")?;
    let mut nonce = [0; 16];
    getrandom::fill(&mut nonce).map_err(io::Error::other)?;
    let prefix = format!("{prefix}/bench-{:032x}", u128::from_be_bytes(nonce));
    let uri = format!("s3://{bucket}/{prefix}");
    let dir = tempfile::tempdir()?;
    let file = dir.path().join("local.img");
    std::fs::write(&file, vec![1; SIZE])?;
    println!("local file");
    measure(&FileBackend::open(file, true)?, 2, 1).await?;
    let seed = S3Backend::open(&uri, true, Some(SIZE as u64)).await?;
    let result = async {
        for i in 0..N {
            seed.write((i * CHUNK) as u64, vec![1; CHUNK]).await?;
        }
        drop(seed);
        println!("S3 write-through");
        measure(&S3Backend::open(&uri, true, None).await?, 2, 1).await?;
        println!("S3 journal");
        let disk =
            JournalBackend::open(S3Backend::open(&uri, true, None).await?, dir.path()).await?;
        measure(&disk, 3, 2).await?;
        // A guest reading a file: 4 KiB at a time, sequentially, cold caches.
        let cache_dir = dir.path().join("s3-cache");
        for (label, readahead, cache) in [
            ("readahead off", false, false),
            ("readahead on", true, false),
            ("readahead on, filling the SSD cache", true, true),
            ("from the SSD cache", true, true),
        ] {
            let disk = S3Backend::open(&uri, true, None).await?;
            let disk = if readahead {
                disk
            } else {
                disk.without_readahead()
            };
            let disk = if cache {
                disk.with_read_cache_options(&cache_dir, 64 << 20, false)
                    .await?
            } else {
                disk
            };
            let begin = Instant::now();
            for i in 0..SIZE / 4096 {
                disk.read((i * 4096) as u64, vec![0; 4096]).await?;
            }
            let elapsed = begin.elapsed();
            println!(
                "cold sequential 4 KiB reads over {} MiB, {label}: {:.1} MiB/s, {:.0} IOPS",
                SIZE >> 20,
                (SIZE >> 20) as f64 / elapsed.as_secs_f64(),
                (SIZE / 4096) as f64 / elapsed.as_secs_f64()
            );
            drop(disk);
        }
        let reader = S3Backend::open(&uri, false, None).await?;
        for i in 0..N {
            let data = reader.read((i * CHUNK) as u64, vec![0; CHUNK]).await?;
            if data[..4096].iter().any(|&b| b != 3) || data[4096..].iter().any(|&b| b != 1) {
                return Err(io::Error::other("cold verification failed"));
            }
        }
        println!("Independent S3 reader verified all {} bytes", SIZE);
        Ok::<_, io::Error>(())
    }
    .await;
    let store = AmazonS3Builder::from_env()
        .with_bucket_name(bucket)
        .build()?;
    let keys = store
        .list(Some(&Path::from(prefix)))
        .try_collect::<Vec<_>>()
        .await?;
    for key in keys {
        store.delete(&key.location).await?;
    }
    result?;
    Ok(())
}
