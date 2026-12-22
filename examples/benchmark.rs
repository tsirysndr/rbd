// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use rbd::{Client, FileBackend, serve};
use std::{
    fs::File,
    io,
    os::unix::fs::FileExt,
    time::{Duration, Instant},
};
use tokio::net::TcpListener;
const SIZE: usize = 16 << 20;

enum Disk {
    Local(File),
    Remote(Client),
}

fn sample(disk: &Disk, op: &str, n: usize, count: usize) -> io::Result<()> {
    let mut buf = vec![0x33; n];
    let mut elapsed = Vec::with_capacity(count);
    let mut seed = 1607u64;
    let mut timed = Duration::ZERO;
    for i in 0..count + 32 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let block = if n == 4096 { (seed >> 32) as usize } else { i };
        let offset = (block % (SIZE / n) * n) as u64;
        let start = Instant::now();
        match (disk, op) {
            (Disk::Local(f), "read") => f.read_exact_at(&mut buf, offset)?,
            (Disk::Local(f), "write") => f.write_all_at(&buf, offset)?,
            (Disk::Local(f), _) => {
                f.write_all_at(&buf, offset)?;
                f.sync_data()?;
            }
            (Disk::Remote(c), "read") => c.read(offset, &mut buf)?,
            (Disk::Remote(c), "write") => c.write(offset, &buf)?,
            (Disk::Remote(c), _) => {
                c.write(offset, &buf)?;
                c.flush()?;
            }
        }
        let dt = start.elapsed();
        if i >= 32 {
            elapsed.push(dt);
            timed += dt;
        }
    }
    elapsed.sort_unstable();
    let us = |percent: usize| elapsed[(count * percent).div_ceil(100) - 1].as_secs_f64() * 1e6;
    let iops = count as f64 / timed.as_secs_f64();
    println!(
        "{op:12} {n:7} B {iops:9.0} IOPS {:8.1} MiB/s p50 {:7.1} p95 {:7.1} p99 {:7.1} us",
        iops * n as f64 / 1048576.0,
        us(50),
        us(95),
        us(99)
    );
    Ok(())
}

fn suite(label: &str, disk: Disk) -> io::Result<()> {
    println!("{label}");
    for (n, count) in [(4096, 2000), (128 << 10, 512)] {
        for op in ["read", "write"] {
            sample(&disk, op, n, count)?;
        }
    }
    sample(&disk, "write+flush", 4096, 128)
}

#[tokio::main(worker_threads = 2)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let image = tempfile::NamedTempFile::new()?;
    let block = vec![0x55; 1 << 20];
    for i in 0..16 {
        image.as_file().write_all_at(&block, i << 20)?;
    }
    image.as_file().sync_data()?;
    suite("local", Disk::Local(image.reopen()?))?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?.to_string();
    tokio::spawn(serve(listener, FileBackend::open(image.path(), true)?));
    tokio::task::spawn_blocking(move || suite("tcp", Disk::Remote(Client::connect(&addr, true)?)))
        .await??;
    #[cfg(feature = "webtransport")]
    {
        use rbd::webtransport;
        use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig};
        let id = Identity::self_signed(["localhost", "127.0.0.1"])?;
        let digest = id.certificate_chain().as_slice()[0].hash();
        let config = ServerConfig::builder()
            .with_bind_address("127.0.0.1:0".parse()?)
            .with_identity(id)
            .build();
        let endpoint = Endpoint::server(config)?;
        let url = format!("https://{}/disk", endpoint.local_addr()?);
        let token = "benchmark-only-ephemeral-local-token";
        tokio::spawn(webtransport::serve(
            endpoint,
            FileBackend::open(image.path(), true)?,
            token,
        ));
        let config = ClientConfig::builder()
            .with_bind_default()
            .with_server_certificate_hashes([digest])
            .build();
        let bridge = TcpListener::bind("127.0.0.1:0").await?;
        let addr = bridge.local_addr()?.to_string();
        tokio::spawn(webtransport::bridge(bridge, config, url, token));
        tokio::task::spawn_blocking(move || {
            suite(
                "webtransport via bridge",
                Disk::Remote(Client::connect(&addr, true)?),
            )
        })
        .await??;
    }
    Ok(())
}
