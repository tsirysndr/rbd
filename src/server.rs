// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use super::*;
use futures_util::{StreamExt, stream::FuturesOrdered};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::Semaphore,
    task::JoinSet,
    time::timeout,
};

/// Resolves on SIGTERM or SIGINT.
pub(crate) async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    match signal(SignalKind::terminate()) {
        Ok(mut term) => {
            tokio::select! {
                _ = term.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
        }
        Err(_) => {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

/// Stop serving, then make every acknowledged write durable. Aborting the
/// sessions first means nothing is acknowledged after the flush begins.
pub(crate) async fn drain(sessions: &mut JoinSet<()>, backend: &impl Backend) -> io::Result<()> {
    sessions.abort_all();
    while sessions.join_next().await.is_some() {}
    backend.flush().await
}

async fn send_reply(
    writer: &mut (impl tokio::io::AsyncWrite + Unpin),
    status: u8,
    bytes: &[u8],
) -> io::Result<()> {
    timeout(Duration::from_secs(30), async {
        writer.write_all(&[status]).await?;
        writer.write_all(bytes).await?;
        writer.flush().await
    })
    .await?
}

// A failed accept belongs to this attempt. Keep established disk sessions alive,
// and give the OS time to recover resources (for example after EMFILE).
pub(crate) async fn accept_client(listener: &TcpListener) -> TcpStream {
    let mut delay = Duration::from_millis(25);
    let mut failures = 0u64;
    loop {
        match listener.accept().await {
            Ok((stream, _)) => return stream,
            Err(error) => {
                failures = failures.saturating_add(1);
                if failures.is_power_of_two() {
                    eprintln!("disk listener accept failed ({failures} attempts): {error}");
                }
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(1));
            }
        }
    }
}

/// Serve one backend with ordered replies and a bounded window of concurrent reads.
pub async fn serve(listener: TcpListener, backend: impl Backend) -> io::Result<()> {
    serve_shared(listener, Arc::new(backend), Arc::new(Semaphore::new(1))).await
}

/// `serve` for a backend and write lease that another listener shares,
/// such as the NBD one (`serve_nbd`).
pub async fn serve_shared(
    listener: TcpListener,
    backend: Arc<impl Backend>,
    writer: Arc<Semaphore>,
) -> io::Result<()> {
    let connections = Arc::new(Semaphore::new(64));
    let mut sessions = JoinSet::new();
    let stop = shutdown_signal();
    tokio::pin!(stop);
    loop {
        while sessions.try_join_next().is_some() {}
        let accepted = tokio::select! {
            _ = &mut stop => None,
            accepted = async {
                let slot = connections.clone().acquire_owned().await.unwrap();
                (slot, accept_client(&listener).await)
            } => Some(accepted),
        };
        let Some((slot, stream)) = accepted else {
            eprintln!("Stopping: flushing acknowledged writes");
            return drain(&mut sessions, backend.as_ref()).await;
        };
        let backend = backend.clone();
        let writer = writer.clone();
        sessions.spawn(async move {
            let _slot = slot;
            if stream.set_nodelay(true).is_ok() {
                let (read, write) = stream.into_split();
                let _ = session(read, write, backend, writer).await;
            }
        });
    }
}

pub(crate) async fn session(
    mut read: impl tokio::io::AsyncRead + Unpin,
    mut write: impl tokio::io::AsyncWrite + Unpin,
    backend: Arc<impl Backend>,
    writer: Arc<Semaphore>,
) -> io::Result<()> {
    let mut hello = [0; 9];
    timeout(Duration::from_secs(10), read.read_exact(&mut hello)).await??;
    if &hello[..8] != MAGIC || hello[8] > 1 {
        return Err(io::ErrorKind::InvalidData.into());
    }
    let writable = hello[8] == 1;
    let lease = if writable && backend.writable() {
        writer.try_acquire().ok()
    } else {
        None
    };
    let status = if writable && !backend.writable() {
        DENIED
    } else if writable && lease.is_none() {
        BUSY
    } else {
        OK
    };
    let size = backend.size();
    let mut greeting = [0; 17];
    greeting[..8].copy_from_slice(MAGIC);
    greeting[8] = status;
    greeting[9..].copy_from_slice(&size.to_be_bytes());
    write.write_all(&greeting).await?;
    check(status)?;
    let mut buf = Vec::new();
    let mut reply = tokio::io::BufWriter::with_capacity(16 * 1024, write);
    let mut reads = FuturesOrdered::new();
    loop {
        let mut header = [0; 13];
        // Poll outstanding reads while waiting for the next frame. A client
        // issuing only one request must receive its reply immediately.
        let filled = tokio::select! {
            biased;
            Some((status, bytes)) = reads.next(), if !reads.is_empty() => {
                let bytes: Vec<u8> = bytes;
                send_reply(&mut reply,status,&bytes).await?;
                buf=bytes;
                continue;
            }
            result = read.read(&mut header), if reads.len()<4 => result?,
        };
        if filled == 0 {
            while let Some((status, bytes)) = reads.next().await {
                send_reply(&mut reply, status, &bytes).await?;
            }
            return Ok(());
        }
        if filled < header.len() {
            timeout(
                Duration::from_secs(30),
                read.read_exact(&mut header[filled..]),
            )
            .await??;
        }
        let op = header[0];
        let offset = u64::from_be_bytes(header[1..9].try_into().unwrap());
        let len = u32::from_be_bytes(header[9..].try_into().unwrap()) as usize;
        if len > MAX || !matches!(op, READ | WRITE | FLUSH) {
            return Err(io::ErrorKind::InvalidData.into());
        }
        if op == READ {
            let backend = backend.clone();
            let mut buffer = std::mem::take(&mut buf);
            reads.push_back(async move {
                if offset.checked_add(len as u64).is_none_or(|end| end > size) {
                    return (INVALID, Vec::new());
                }
                buffer.resize(len, 0);
                match backend.read(offset, buffer).await {
                    Ok(data) if data.len() == len => (OK, data),
                    _ => (FAILED, Vec::new()),
                }
            });
            continue;
        }
        while let Some((status, bytes)) = reads.next().await {
            send_reply(&mut reply, status, &bytes).await?;
            buf = bytes;
        }
        buf.resize(len, 0);
        if op == WRITE {
            timeout(Duration::from_secs(30), read.read_exact(&mut buf)).await??;
        }
        let status = if offset.checked_add(len as u64).is_none_or(|end| end > size)
            || (op == FLUSH && (offset != 0 || len != 0))
        {
            INVALID
        } else if op == FLUSH && !writable {
            OK
        } else if op == WRITE && !writable {
            DENIED
        } else {
            let result = match op {
                WRITE => backend.write(offset, std::mem::take(&mut buf)).await,
                _ => backend.flush().await.map(|()| std::mem::take(&mut buf)),
            };
            match result {
                Ok(returned) => {
                    buf = returned;
                    OK
                }
                _ => FAILED,
            }
        };
        send_reply(&mut reply, status, &[]).await?;
    }
}

/// Accept one capability-authenticated attachment, then release the file on EOF.
/// The deadline also reaps an unused listener if the worker dies during boot.
pub async fn serve_attachment(
    listener: TcpListener,
    backend: impl Backend,
    token: &[u8],
) -> io::Result<()> {
    let stop = shutdown_signal();
    tokio::pin!(stop);
    let waiting = timeout(Duration::from_secs(30), async {
        loop {
            let mut stream = accept_client(&listener).await;
            let mut supplied = [0; 64];
            if matches!(
                timeout(Duration::from_secs(2), stream.read_exact(&mut supplied)).await,
                Ok(Ok(_))
            ) && supplied.as_slice() == token
            {
                return Ok::<_, io::Error>(stream);
            }
        }
    });
    let stream = tokio::select! {
        _ = &mut stop => return Ok(()),
        stream = waiting => stream??,
    };
    drop(listener);
    stream.set_nodelay(true)?;
    let (read, write) = stream.into_split();
    let backend = Arc::new(backend);
    // Whether the guest detached or the provider is stopping, its
    // acknowledged writes become durable before the process exits.
    let result = tokio::select! {
        result = session(read, write, backend.clone(), Arc::new(Semaphore::new(1))) => result,
        _ = &mut stop => Ok(()),
    };
    let flushed = backend.flush().await;
    result.and(flushed)
}
