// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! The NBD listener against a raw image: a client written to the protocol,
//! then QEMU's own client when qemu-io is installed.

use rbd::{FileBackend, serve_nbd};
use std::{io, process::Command, sync::Arc};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
};

const IHAVEOPT: u64 = 0x4948_4156_454f_5054;
const REPLY_MAGIC: u64 = 0x0003_e889_0455_65a9;
const REQUEST_MAGIC: u32 = 0x2560_9513;
const SIMPLE_REPLY_MAGIC: u32 = 0x6744_6698;

async fn start(size: usize, writable: bool) -> io::Result<(String, tempfile::TempDir)> {
    let dir = tempfile::tempdir()?;
    let image = dir.path().join("disk.img");
    std::fs::write(&image, vec![0x11; size])?;
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?.to_string();
    let backend = Arc::new(FileBackend::open(&image, writable)?);
    tokio::spawn(serve_nbd(listener, backend, Arc::new(Semaphore::new(1))));
    Ok((addr, dir))
}

struct Nbd {
    s: TcpStream,
    size: u64,
    flags: u16,
}

async fn option(s: &mut TcpStream, option: u32, data: &[u8]) -> io::Result<()> {
    s.write_u64(IHAVEOPT).await?;
    s.write_u32(option).await?;
    s.write_u32(data.len() as u32).await?;
    s.write_all(data).await
}

async fn option_reply(s: &mut TcpStream, option: u32) -> io::Result<(u32, Vec<u8>)> {
    assert_eq!(s.read_u64().await?, REPLY_MAGIC);
    assert_eq!(s.read_u32().await?, option);
    let kind = s.read_u32().await?;
    let mut data = vec![0; s.read_u32().await? as usize];
    s.read_exact(&mut data).await?;
    Ok((kind, data))
}

/// Handshake with NBD_OPT_GO, asking for the block sizes.
async fn connect(addr: &str) -> io::Result<Nbd> {
    let mut s = TcpStream::connect(addr).await?;
    assert_eq!(s.read_u64().await?, 0x4e42_444d_4147_4943);
    assert_eq!(s.read_u64().await?, IHAVEOPT);
    let handshake = s.read_u16().await?;
    assert_eq!(handshake & 3, 3, "fixed newstyle and no zeroes");
    s.write_u32(3).await?;
    // LIST: one export, the default name.
    option(&mut s, 3, &[]).await?;
    let (kind, data) = option_reply(&mut s, 3).await?;
    assert_eq!((kind, data.as_slice()), (2, &[0, 0, 0, 0][..]));
    assert_eq!(option_reply(&mut s, 3).await?.0, 1);
    // An unknown option is unsupported, not fatal.
    option(&mut s, 8, &[]).await?;
    assert_eq!(option_reply(&mut s, 8).await?.0, 0x8000_0001);
    let mut go = Vec::new();
    go.extend_from_slice(&0u32.to_be_bytes());
    go.extend_from_slice(&1u16.to_be_bytes());
    go.extend_from_slice(&3u16.to_be_bytes());
    option(&mut s, 7, &go).await?;
    let (mut size, mut flags, mut sizes) = (0, 0, None);
    loop {
        let (kind, data) = option_reply(&mut s, 7).await?;
        match kind {
            1 => break,
            3 => match u16::from_be_bytes([data[0], data[1]]) {
                0 => {
                    size = u64::from_be_bytes(data[2..10].try_into().unwrap());
                    flags = u16::from_be_bytes([data[10], data[11]]);
                }
                3 => {
                    sizes = Some((
                        u32::from_be_bytes(data[2..6].try_into().unwrap()),
                        u32::from_be_bytes(data[6..10].try_into().unwrap()),
                        u32::from_be_bytes(data[10..14].try_into().unwrap()),
                    ))
                }
                _ => {}
            },
            other => panic!("unexpected GO reply {other}"),
        }
    }
    assert_eq!(sizes, Some((1, 4096, 1 << 20)));
    Ok(Nbd { s, size, flags })
}

impl Nbd {
    async fn request(
        &mut self,
        flags: u16,
        kind: u16,
        handle: u64,
        offset: u64,
        len: u32,
        data: &[u8],
    ) -> io::Result<(u32, Vec<u8>)> {
        self.s.write_u32(REQUEST_MAGIC).await?;
        self.s.write_u16(flags).await?;
        self.s.write_u16(kind).await?;
        self.s.write_u64(handle).await?;
        self.s.write_u64(offset).await?;
        self.s.write_u32(len).await?;
        self.s.write_all(data).await?;
        assert_eq!(self.s.read_u32().await?, SIMPLE_REPLY_MAGIC);
        let error = self.s.read_u32().await?;
        assert_eq!(self.s.read_u64().await?, handle);
        let mut body = Vec::new();
        if kind == 0 && error == 0 {
            body.resize(len as usize, 0);
            self.s.read_exact(&mut body).await?;
        }
        Ok((error, body))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn read_write_flush_trim_and_read_only() -> io::Result<()> {
    let (addr, _dir) = start(1 << 20, true).await?;
    let mut c = connect(&addr).await?;
    assert_eq!(c.size, 1 << 20);
    assert_eq!(c.flags & 2, 0, "writable export");
    assert_eq!(
        c.flags & (4 | 8 | 32 | 64),
        4 | 8 | 32 | 64,
        "flush, FUA, trim, write zeroes"
    );
    // Write with FUA, read back, flush.
    let pattern = vec![0xab; 4096];
    assert_eq!(c.request(1, 1, 7, 8192, 4096, &pattern).await?.0, 0);
    assert_eq!(c.request(0, 0, 8, 8192, 4096, &[]).await?, (0, pattern));
    assert_eq!(c.request(0, 0, 9, 0, 16, &[]).await?, (0, vec![0x11; 16]));
    assert_eq!(c.request(0, 3, 10, 0, 0, &[]).await?.0, 0);
    // Trim zeroes; write zeroes too; cache is a no-op.
    assert_eq!(c.request(0, 4, 11, 8192, 4096, &[]).await?.0, 0);
    assert_eq!(c.request(0, 0, 12, 8192, 8, &[]).await?, (0, vec![0; 8]));
    assert_eq!(c.request(0, 6, 13, 0, 512, &[]).await?.0, 0);
    assert_eq!(c.request(0, 0, 14, 0, 4, &[]).await?, (0, vec![0; 4]));
    assert_eq!(c.request(0, 5, 15, 0, 4096, &[]).await?.0, 0);
    // Out of range and unknown commands fail without closing the connection.
    assert_eq!(c.request(0, 0, 16, 1 << 20, 1, &[]).await?.0, 22);
    assert_eq!(c.request(0, 7, 17, 0, 0, &[]).await?.0, 95);
    // A second client gets a read-only export while the lease is held.
    let mut r = connect(&addr).await?;
    assert_eq!(r.flags & 2, 2, "read-only export");
    assert_eq!(r.request(0, 1, 1, 0, 512, &[0; 512]).await?.0, 1);
    assert_eq!(r.request(0, 0, 2, 0, 4, &[]).await?, (0, vec![0; 4]));
    assert_eq!(r.request(0, 3, 3, 0, 0, &[]).await?.0, 0);
    // Disconnect frees the lease for the next client.
    c.request(0, 2, 18, 0, 0, &[]).await.ok();
    drop(c);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    let w = connect(&addr).await?;
    assert_eq!(w.flags & 2, 0, "lease released on disconnect");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn export_name_handshake_and_read_only_image() -> io::Result<()> {
    let (addr, _dir) = start(65536, false).await?;
    let mut s = TcpStream::connect(&addr).await?;
    s.read_u64().await?;
    s.read_u64().await?;
    s.read_u16().await?;
    s.write_u32(1).await?; // fixed newstyle, zero padding wanted
    option(&mut s, 1, b"").await?;
    assert_eq!(s.read_u64().await?, 65536);
    let flags = s.read_u16().await?;
    assert_eq!(flags & 2, 2, "an unwritable image is read-only");
    let mut pad = [1; 124];
    s.read_exact(&mut pad).await?;
    assert_eq!(pad, [0; 124]);
    let mut c = Nbd {
        s,
        size: 65536,
        flags,
    };
    assert_eq!(
        c.request(0, 0, 1, 65536 - 8, 8, &[]).await?,
        (0, vec![0x11; 8])
    );
    assert_eq!(c.request(0, 1, 2, 0, 8, &[0; 8]).await?.0, 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn qemu_io_writes_and_reads_through_nbd() -> io::Result<()> {
    if Command::new("qemu-io").arg("--version").output().is_err() {
        eprintln!("skipped: qemu-io is not installed");
        return Ok(());
    }
    let (addr, dir) = start(4 << 20, true).await?;
    let url = format!("nbd://{addr}");
    let out = tokio::task::spawn_blocking(move || {
        Command::new("qemu-io")
            .args([
                "-f",
                "raw",
                "-c",
                "write -P 0xcd 1M 64k",
                "-c",
                "flush",
                "-c",
                "read -P 0xcd 1M 64k",
                "-c",
                "read -P 0x11 0 4k",
                "-c",
                "discard 1M 64k",
                "-c",
                "read -P 0 1M 4k",
                &url,
            ])
            .output()
    })
    .await??;
    let text = String::from_utf8_lossy(&out.stdout) + String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "qemu-io failed:\n{text}");
    assert!(!text.contains("Pattern verification failed"), "{text}");
    // The bytes reached the image.
    let image = std::fs::read(dir.path().join("disk.img"))?;
    assert!(image[1 << 20..(1 << 20) + 4096].iter().all(|&b| b == 0));
    let info = tokio::task::spawn_blocking(move || {
        Command::new("qemu-img")
            .args(["info", &format!("nbd://{addr}")])
            .output()
    })
    .await??;
    assert!(
        String::from_utf8_lossy(&info.stdout).contains("4 MiB"),
        "{}",
        String::from_utf8_lossy(&info.stdout)
    );
    Ok(())
}
