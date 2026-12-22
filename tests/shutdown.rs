// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! SIGTERM makes a write-back provider's acknowledged writes durable.
#![cfg(feature = "postgres")]

use rbd::{Backend, Client, PgBackend};
use std::{
    io::{BufRead, BufReader},
    process::{Command, Stdio},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sigterm_flushes_acknowledged_writes() -> Result<(), Box<dyn std::error::Error>> {
    let Ok(url) = rbd::env_var("PG_TEST_URL").ok_or(()) else {
        eprintln!("skipped: set RBD_PG_TEST_URL to run the PostgreSQL tests");
        return Ok(());
    };
    let mut nonce = [0; 8];
    getrandom::fill(&mut nonce)?;
    let name = format!("shutdown-{:016x}", u64::from_be_bytes(nonce));
    let uri = format!("{url}#{name}");
    let port = std::net::TcpListener::bind("127.0.0.1:0")?
        .local_addr()?
        .port();
    let mut provider = Command::new(env!("CARGO_BIN_EXE_rbd"))
        .args([&uri, "--write", "--create-size", "1MiB", "--listen"])
        .arg(format!("127.0.0.1:{port}"))
        .stderr(Stdio::piped())
        .spawn()?;
    let mut lines = BufReader::new(provider.stderr.take().unwrap()).lines();
    assert!(
        lines
            .next()
            .transpose()?
            .unwrap_or_default()
            .starts_with("Serving")
    );
    let addr = format!("127.0.0.1:{port}");
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let client = Client::connect(&addr, true)?;
        // Acknowledged from memory; the committer waits up to a second.
        client.write(8192, &[0x5a; 4096])?;
        Ok(())
    })
    .await??;
    Command::new("kill")
        .args(["-TERM", &provider.id().to_string()])
        .status()?;
    let status = tokio::task::spawn_blocking(move || provider.wait()).await??;
    assert!(status.success(), "provider exited with {status}");
    let disk = PgBackend::open(&uri, false, None).await?;
    let data = disk.read(8192, vec![0; 4096]).await?;
    drop(disk);
    let pool = sqlx::PgPool::connect(&url).await?;
    let id: i64 = sqlx::query_scalar("DELETE FROM ukdisk_volumes WHERE name = $1 RETURNING id")
        .bind(&name)
        .fetch_one(&pool)
        .await?;
    sqlx::raw_sql(&format!("DROP TABLE ukdisk_blocks_{id}"))
        .execute(&pool)
        .await?;
    assert!(data.iter().all(|&b| b == 0x5a), "the write was lost");
    Ok(())
}
