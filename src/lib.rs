// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

mod backend;
mod client;
mod nbd;
#[cfg(feature = "postgres")]
mod pg;
#[cfg(any(feature = "s3", feature = "postgres"))]
mod readahead;
#[cfg(feature = "s3")]
mod s3;
mod server;
pub use backend::{Backend, FileBackend};
pub use client::Client;
pub use nbd::serve_nbd;
#[cfg(feature = "postgres")]
pub use pg::{PgBackend, PgOptions};
#[cfg(feature = "s3")]
pub use s3::{JournalBackend, S3Backend};
pub use server::{serve, serve_attachment, serve_shared};

use std::io;

/// The value of `RBD_<name>`, else of `UKDISK_<name>`, the names unkernel's
/// provider used, so rbd can take its place without a configuration change.
pub fn env_var(name: &str) -> Option<String> {
    std::env::var(format!("RBD_{name}"))
        .or_else(|_| std::env::var(format!("UKDISK_{name}")))
        .ok()
}

const MAGIC: &[u8; 8] = b"UKDISK01";
const READ: u8 = 1;
const WRITE: u8 = 2;
const FLUSH: u8 = 3;
const MAX: usize = 1024 * 1024;
const OK: u8 = 0;
const DENIED: u8 = 1;
const INVALID: u8 = 2;
const FAILED: u8 = 3;
const BUSY: u8 = 4;

fn check(status: u8) -> io::Result<()> {
    match status {
        OK => Ok(()),
        DENIED => Err(io::ErrorKind::PermissionDenied.into()),
        INVALID => Err(io::ErrorKind::InvalidInput.into()),
        BUSY => Err(io::ErrorKind::ResourceBusy.into()),
        FAILED => Err(io::Error::other("remote backend I/O failed")),
        _ => Err(io::ErrorKind::InvalidData.into()),
    }
}

#[cfg(feature = "webtransport")]
pub mod webtransport;

/// Lock a cache directory's lock file. A provider shutting down in the same
/// process may still hold it for a moment while its background tasks stop.
#[cfg(any(feature = "s3", feature = "postgres"))]
pub(crate) async fn lock_file(file: &std::fs::File) -> std::io::Result<()> {
    for _ in 0..100 {
        match file.try_lock() {
            Ok(()) => return Ok(()),
            Err(std::fs::TryLockError::WouldBlock) => {
                tokio::time::sleep(std::time::Duration::from_millis(10)).await
            }
            Err(std::fs::TryLockError::Error(e)) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::WouldBlock,
        "the cache directory is in use by another provider",
    ))
}
