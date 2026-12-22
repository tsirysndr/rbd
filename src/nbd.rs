// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! The same export over NBD (fixed newstyle handshake, simple replies), so
//! QEMU (`-drive file=nbd://host:port`), `qemu-nbd`/`nbd-client` and the
//! Linux kernel can attach it without the native client. One export, any
//! name; the write lease is shared with the native listener.

use crate::{Backend, MAX, server::accept_client};
use futures_util::{StreamExt, stream::FuturesUnordered};
use std::{io, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::Semaphore,
    time::timeout,
};

const NBDMAGIC: u64 = 0x4e42_444d_4147_4943;
const IHAVEOPT: u64 = 0x4948_4156_454f_5054;
const REPLY_MAGIC: u64 = 0x0003_e889_0455_65a9;
const REQUEST_MAGIC: u32 = 0x2560_9513;
const SIMPLE_REPLY_MAGIC: u32 = 0x6744_6698;

const FLAG_FIXED_NEWSTYLE: u16 = 1;
const FLAG_NO_ZEROES: u16 = 2;

const OPT_EXPORT_NAME: u32 = 1;
const OPT_ABORT: u32 = 2;
const OPT_LIST: u32 = 3;
const OPT_INFO: u32 = 6;
const OPT_GO: u32 = 7;

const REP_ACK: u32 = 1;
const REP_SERVER: u32 = 2;
const REP_INFO: u32 = 3;
const REP_ERR_UNSUP: u32 = 0x8000_0001;
const REP_ERR_INVALID: u32 = 0x8000_0003;

const INFO_EXPORT: u16 = 0;
const INFO_BLOCK_SIZE: u16 = 3;

const TFLAG_HAS_FLAGS: u16 = 1;
const TFLAG_READ_ONLY: u16 = 2;
const TFLAG_SEND_FLUSH: u16 = 4;
const TFLAG_SEND_FUA: u16 = 8;
const TFLAG_SEND_TRIM: u16 = 32;
const TFLAG_SEND_WRITE_ZEROES: u16 = 64;
const TFLAG_SEND_CACHE: u16 = 1024;

const CMD_READ: u16 = 0;
const CMD_WRITE: u16 = 1;
const CMD_DISC: u16 = 2;
const CMD_FLUSH: u16 = 3;
const CMD_TRIM: u16 = 4;
const CMD_CACHE: u16 = 5;
const CMD_WRITE_ZEROES: u16 = 6;
const CMD_FLAG_FUA: u16 = 1;

const EPERM: u32 = 1;
const EIO: u32 = 5;
const EINVAL: u32 = 22;
const ENOTSUP: u32 = 95;

const OPTION_DATA_LIMIT: usize = 64 * 1024;
const READ_WINDOW: usize = 8;

/// Serve `backend` to NBD clients on `listener`. `writer` is the export's
/// single write lease, shared with the native listener when both are on.
pub async fn serve_nbd(
    listener: TcpListener,
    backend: Arc<impl Backend>,
    writer: Arc<Semaphore>,
) -> io::Result<()> {
    let connections = Arc::new(Semaphore::new(64));
    let mut sessions = tokio::task::JoinSet::new();
    let stop = crate::server::shutdown_signal();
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
            return crate::server::drain(&mut sessions, backend.as_ref()).await;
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

async fn option_reply(
    w: &mut (impl AsyncWrite + Unpin),
    option: u32,
    reply: u32,
    data: &[u8],
) -> io::Result<()> {
    w.write_u64(REPLY_MAGIC).await?;
    w.write_u32(option).await?;
    w.write_u32(reply).await?;
    w.write_u32(data.len() as u32).await?;
    w.write_all(data).await?;
    w.flush().await
}

use tokio::io::AsyncWrite;

/// What the export looks like to this connection.
struct Export {
    size: u64,
    writable: bool,
}

impl Export {
    fn flags(&self) -> u16 {
        let mut f = TFLAG_HAS_FLAGS | TFLAG_SEND_FLUSH | TFLAG_SEND_FUA | TFLAG_SEND_CACHE;
        if self.writable {
            f |= TFLAG_SEND_TRIM | TFLAG_SEND_WRITE_ZEROES;
        } else {
            f |= TFLAG_READ_ONLY;
        }
        f
    }
}

pub(crate) async fn session(
    mut read: impl tokio::io::AsyncRead + Unpin,
    write: impl AsyncWrite + Unpin,
    backend: Arc<impl Backend>,
    writer: Arc<Semaphore>,
) -> io::Result<()> {
    let mut w = tokio::io::BufWriter::with_capacity(16 * 1024, write);
    // Handshake: fixed newstyle, no zero padding after the export name reply.
    w.write_u64(NBDMAGIC).await?;
    w.write_u64(IHAVEOPT).await?;
    w.write_u16(FLAG_FIXED_NEWSTYLE | FLAG_NO_ZEROES).await?;
    w.flush().await?;
    let client_flags = timeout(Duration::from_secs(10), read.read_u32()).await??;
    let no_zeroes = client_flags & u32::from(FLAG_NO_ZEROES) != 0;
    // The write lease is taken when the export is handed over, so that a
    // client that only lists or aborts never blocks a writer.
    let mut lease = None;
    let export = loop {
        let magic = timeout(Duration::from_secs(30), read.read_u64()).await??;
        if magic != IHAVEOPT {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let option = read.read_u32().await?;
        let len = read.read_u32().await? as usize;
        if len > OPTION_DATA_LIMIT {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let mut data = vec![0; len];
        timeout(Duration::from_secs(30), read.read_exact(&mut data)).await??;
        match option {
            OPT_EXPORT_NAME => {
                let export = open(&backend, &writer, &mut lease);
                w.write_u64(export.size).await?;
                w.write_u16(export.flags()).await?;
                if !no_zeroes {
                    w.write_all(&[0; 124]).await?;
                }
                w.flush().await?;
                break export;
            }
            OPT_ABORT => {
                option_reply(&mut w, option, REP_ACK, &[]).await?;
                return Ok(());
            }
            OPT_LIST => {
                // One export, the default one: an empty name.
                option_reply(&mut w, option, REP_SERVER, &0u32.to_be_bytes()).await?;
                option_reply(&mut w, option, REP_ACK, &[]).await?;
            }
            OPT_INFO | OPT_GO => {
                // u32 name length, name, u16 request count, u16 info types.
                let Some(name_len) = data
                    .get(..4)
                    .map(|b| u32::from_be_bytes(b.try_into().unwrap()) as usize)
                else {
                    option_reply(&mut w, option, REP_ERR_INVALID, &[]).await?;
                    continue;
                };
                let requests = data
                    .get(4 + name_len..4 + name_len + 2)
                    .map(|b| u16::from_be_bytes(b.try_into().unwrap()) as usize);
                let Some(requests) = requests.filter(|n| data.len() == 4 + name_len + 2 + 2 * n)
                else {
                    option_reply(&mut w, option, REP_ERR_INVALID, &[]).await?;
                    continue;
                };
                let wanted: Vec<u16> = data[4 + name_len + 2..]
                    .chunks(2)
                    .map(|b| u16::from_be_bytes([b[0], b[1]]))
                    .collect();
                let export = if option == OPT_GO {
                    open(&backend, &writer, &mut lease)
                } else {
                    Export {
                        size: backend.size(),
                        writable: backend.writable(),
                    }
                };
                let mut info = Vec::with_capacity(12);
                info.extend_from_slice(&INFO_EXPORT.to_be_bytes());
                info.extend_from_slice(&export.size.to_be_bytes());
                info.extend_from_slice(&export.flags().to_be_bytes());
                option_reply(&mut w, option, REP_INFO, &info).await?;
                if wanted.contains(&INFO_BLOCK_SIZE) {
                    let mut sizes = Vec::with_capacity(14);
                    sizes.extend_from_slice(&INFO_BLOCK_SIZE.to_be_bytes());
                    sizes.extend_from_slice(&1u32.to_be_bytes());
                    sizes.extend_from_slice(&4096u32.to_be_bytes());
                    sizes.extend_from_slice(&(MAX as u32).to_be_bytes());
                    option_reply(&mut w, option, REP_INFO, &sizes).await?;
                }
                option_reply(&mut w, option, REP_ACK, &[]).await?;
                let _ = requests;
                if option == OPT_GO {
                    break export;
                }
            }
            _ => option_reply(&mut w, option, REP_ERR_UNSUP, &[]).await?,
        }
    };
    transmission(read, w, backend, export).await
}

/// Hand the export to a client: with the write lease when the backend is
/// writable and no other connection holds it, else read-only.
fn open(
    backend: &Arc<impl Backend>,
    writer: &Arc<Semaphore>,
    lease: &mut Option<tokio::sync::OwnedSemaphorePermit>,
) -> Export {
    if lease.is_none() && backend.writable() {
        *lease = writer.clone().try_acquire_owned().ok();
    }
    Export {
        size: backend.size(),
        writable: lease.is_some(),
    }
}

async fn simple_reply(
    w: &mut (impl AsyncWrite + Unpin),
    handle: u64,
    error: u32,
    data: &[u8],
) -> io::Result<()> {
    timeout(Duration::from_secs(30), async {
        w.write_u32(SIMPLE_REPLY_MAGIC).await?;
        w.write_u32(error).await?;
        w.write_u64(handle).await?;
        w.write_all(data).await?;
        w.flush().await
    })
    .await?
}

fn status(result: io::Result<()>) -> u32 {
    match result {
        Ok(()) => 0,
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => EPERM,
        Err(e) if e.kind() == io::ErrorKind::InvalidInput => EINVAL,
        Err(_) => EIO,
    }
}

/// Write zeros over a range in pieces of at most MAX bytes.
async fn zero(backend: &impl Backend, mut offset: u64, mut len: u64) -> io::Result<()> {
    let mut buf = Vec::new();
    while len > 0 {
        let n = len.min(MAX as u64) as usize;
        buf.clear();
        buf.resize(n, 0);
        buf = backend.write(offset, buf).await?;
        offset += n as u64;
        len -= n as u64;
    }
    Ok(())
}

async fn transmission(
    mut read: impl tokio::io::AsyncRead + Unpin,
    mut w: tokio::io::BufWriter<impl AsyncWrite + Unpin>,
    backend: Arc<impl Backend>,
    export: Export,
) -> io::Result<()> {
    let size = export.size;
    let mut reads = FuturesUnordered::new();
    let mut header = [0; 28];
    loop {
        // Reads run concurrently (replies carry the handle); a write, flush or
        // trim waits for the reads before it, so it sees nothing reordered.
        let filled = tokio::select! {
            biased;
            Some((handle, error, data)) = reads.next(), if !reads.is_empty() => {
                let data: Vec<u8> = data;
                simple_reply(&mut w, handle, error, &data).await?;
                continue;
            }
            result = read.read(&mut header), if reads.len() < READ_WINDOW => result?,
        };
        if filled == 0 {
            while let Some((handle, error, data)) = reads.next().await {
                simple_reply(&mut w, handle, error, &data).await?;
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
        if u32::from_be_bytes(header[0..4].try_into().unwrap()) != REQUEST_MAGIC {
            return Err(io::ErrorKind::InvalidData.into());
        }
        let flags = u16::from_be_bytes(header[4..6].try_into().unwrap());
        let kind = u16::from_be_bytes(header[6..8].try_into().unwrap());
        let handle = u64::from_be_bytes(header[8..16].try_into().unwrap());
        let offset = u64::from_be_bytes(header[16..24].try_into().unwrap());
        let len = u32::from_be_bytes(header[24..28].try_into().unwrap()) as u64;
        let in_range = offset.checked_add(len).is_some_and(|end| end <= size);
        if kind == CMD_READ {
            let backend = backend.clone();
            reads.push(async move {
                if !in_range || len > MAX as u64 {
                    return (handle, EINVAL, Vec::new());
                }
                match backend.read(offset, vec![0; len as usize]).await {
                    Ok(data) if data.len() == len as usize => (handle, 0, data),
                    _ => (handle, EIO, Vec::new()),
                }
            });
            continue;
        }
        while let Some((handle, error, data)) = reads.next().await {
            simple_reply(&mut w, handle, error, &data).await?;
        }
        let fua = flags & CMD_FLAG_FUA != 0;
        let error = match kind {
            CMD_DISC => return Ok(()),
            CMD_WRITE => {
                if len > MAX as u64 {
                    return Err(io::ErrorKind::InvalidData.into());
                }
                let mut data = vec![0; len as usize];
                timeout(Duration::from_secs(30), read.read_exact(&mut data)).await??;
                if !export.writable {
                    EPERM
                } else if !in_range {
                    EINVAL
                } else {
                    let result = async {
                        backend.write(offset, data).await?;
                        if fua { backend.flush().await } else { Ok(()) }
                    };
                    status(result.await)
                }
            }
            CMD_FLUSH => {
                if export.writable {
                    status(backend.flush().await)
                } else {
                    0
                }
            }
            CMD_TRIM | CMD_WRITE_ZEROES => {
                if !export.writable {
                    EPERM
                } else if !in_range {
                    EINVAL
                } else {
                    let result = async {
                        zero(backend.as_ref(), offset, len).await?;
                        if fua { backend.flush().await } else { Ok(()) }
                    };
                    status(result.await)
                }
            }
            CMD_CACHE => 0,
            _ => ENOTSUP,
        };
        simple_reply(&mut w, handle, error, &[]).await?;
    }
}
