// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

#[path = "bin/common/mod.rs"]
mod common;
use clap::Parser;
use rbd::{Backend, serve_nbd, serve_shared};
use std::{io, net::SocketAddr, sync::Arc};
use tokio::{net::TcpListener, sync::Semaphore};

#[derive(Parser)]
struct Args {
    #[command(flatten)]
    export: common::Export,
    #[arg(long, default_value = "127.0.0.1:10809")]
    listen: SocketAddr,
    /// Also serve the export over NBD here, for QEMU, nbd-client and the Linux kernel.
    #[arg(long, value_name = "ADDR")]
    nbd: Option<SocketAddr>,
    /// Serve one connection that first sends the 64-hex RBD_ATTACHMENT_TOKEN, then exit.
    #[arg(long)]
    attachment: bool,
}

/// Serve one backend on the native listener and, when asked, over NBD too,
/// with one write lease between them.
async fn run(
    listener: TcpListener,
    nbd: Option<SocketAddr>,
    backend: impl Backend,
) -> io::Result<()> {
    eprintln!("Serving rbd://{}", listener.local_addr()?);
    let backend = Arc::new(backend);
    let writer = Arc::new(Semaphore::new(1));
    match nbd {
        Some(addr) => {
            let nbd = TcpListener::bind(addr).await?;
            eprintln!("Serving nbd://{}", nbd.local_addr()?);
            tokio::try_join!(
                serve_shared(listener, backend.clone(), writer.clone()),
                serve_nbd(nbd, backend, writer)
            )
            .map(|_| ())
        }
        None => serve_shared(listener, backend, writer).await,
    }
}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind(args.listen).await?;
    if args.attachment {
        let token = rbd::env_var("ATTACHMENT_TOKEN").unwrap_or_default();
        if !args.listen.ip().is_loopback()
            || token.len() != 64
            || !token.bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Err(io::Error::other(
                "attachment requires loopback and a 64-digit hex token",
            ));
        }
        let port = listener.local_addr()?.port();
        #[cfg(feature = "postgres")]
        if let Some(disk) = args.export.postgres().await? {
            println!("{port}");
            return rbd::serve_attachment(listener, disk, token.as_bytes()).await;
        }
        #[cfg(feature = "s3")]
        if let Some(disk) = args.export.s3().await? {
            println!("{port}");
            return rbd::serve_attachment(listener, disk, token.as_bytes()).await;
        }
        let disk = args.export.file()?;
        println!("{port}");
        return rbd::serve_attachment(listener, disk, token.as_bytes()).await;
    }
    #[cfg(feature = "postgres")]
    if let Some(disk) = args.export.postgres().await? {
        return run(listener, args.nbd, disk).await;
    }
    #[cfg(feature = "s3")]
    if let Some(disk) = args.export.s3().await? {
        if let Some(dir) = &args.export.s3_journal {
            let buffered = rbd::JournalBackend::open(disk, dir).await?;
            return run(listener, args.nbd, buffered).await;
        }
        return run(listener, args.nbd, disk).await;
    }
    let disk = args.export.file()?;
    run(listener, args.nbd, disk).await
}
