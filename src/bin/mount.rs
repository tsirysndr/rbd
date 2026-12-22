// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! Expose one fixed-size UKDISK export as a private seekable raw image.
//! stdout is the readiness channel; stdin EOF ends the VM's attachment.
use clap::Parser;
use fuser::{
    FileAttr, FileType, Filesystem, MountOption, ReplyAttr, ReplyData, ReplyEmpty, ReplyEntry,
    ReplyOpen, ReplyWrite, Request, consts::FOPEN_DIRECT_IO,
};
use rbd::Client;
use std::{
    ffi::OsStr,
    io::{self, Write},
    sync::{Arc, mpsc},
    time::{Duration, UNIX_EPOCH},
};

#[derive(Parser)]
struct Args {
    uri: String,
    #[arg(long)]
    read_only: bool,
    #[arg(long)]
    managed: bool,
}

const ROOT: u64 = 1;
const DISK: u64 = 2;
const TTL: Duration = Duration::from_secs(1);

// FUSE dispatches callbacks on one thread. Keep up to four read jobs active,
// then drain them before a mutation or unmount.
struct ReadJob {
    offset: u64,
    len: usize,
    reply: ReplyData,
}
struct Readers {
    workers: Vec<mpsc::SyncSender<ReadJob>>,
    done: mpsc::Receiver<usize>,
    idle: Vec<usize>,
}

impl Readers {
    fn new(client: Arc<Client>) -> io::Result<Self> {
        let (finished, done) = mpsc::channel();
        let mut workers = Vec::new();
        for index in 0..4 {
            let (submit, jobs) = mpsc::sync_channel::<ReadJob>(0);
            let client = client.clone();
            let finished = finished.clone();
            std::thread::Builder::new()
                .name(format!("ukdisk-read-{index}"))
                .spawn(move || {
                    for job in jobs {
                        let mut data = vec![0; job.len];
                        if client.read(job.offset, &mut data).is_err() {
                            job.reply.error(libc::EIO);
                        } else {
                            job.reply.data(&data);
                        }
                        if finished.send(index).is_err() {
                            break;
                        }
                    }
                })?;
            workers.push(submit);
        }
        Ok(Self {
            workers,
            done,
            idle: (0..4).collect(),
        })
    }
    fn submit(&mut self, job: ReadJob) {
        let Some(index) = self.idle.pop().or_else(|| self.done.recv().ok()) else {
            return job.reply.error(libc::EIO);
        };
        if let Err(err) = self.workers[index].send(job) {
            err.0.reply.error(libc::EIO);
        }
    }
    fn drain(&mut self) {
        while self.idle.len() < self.workers.len() {
            let Ok(index) = self.done.recv() else {
                break;
            };
            self.idle.push(index);
        }
    }
}

struct Image {
    readers: Readers,
    client: Arc<Client>,
    writable: bool,
}

impl Image {
    fn attr(&self, ino: u64) -> FileAttr {
        let dir = ino == ROOT;
        let size = if dir { 0 } else { self.client.size() };
        FileAttr {
            ino,
            size,
            blocks: size.div_ceil(512),
            atime: UNIX_EPOCH,
            mtime: UNIX_EPOCH,
            ctime: UNIX_EPOCH,
            crtime: UNIX_EPOCH,
            kind: if dir {
                FileType::Directory
            } else {
                FileType::RegularFile
            },
            perm: if dir {
                0o700
            } else if self.writable {
                0o600
            } else {
                0o400
            },
            nlink: if dir { 2 } else { 1 },
            uid: unsafe { libc::geteuid() },
            gid: unsafe { libc::getegid() },
            rdev: 0,
            blksize: 4096,
            flags: 0,
        }
    }
    fn sync(&mut self, reply: ReplyEmpty) {
        self.readers.drain();
        if self.writable && self.client.flush().is_err() {
            reply.error(libc::EIO);
        } else {
            reply.ok();
        }
    }
}

impl Filesystem for Image {
    fn destroy(&mut self) {
        self.readers.drain();
    }
    fn lookup(&mut self, _: &Request, parent: u64, name: &OsStr, reply: ReplyEntry) {
        if parent == ROOT && name == "disk.raw" {
            reply.entry(&TTL, &self.attr(DISK), 0);
        } else {
            reply.error(libc::ENOENT);
        }
    }
    fn getattr(&mut self, _: &Request, ino: u64, _: Option<u64>, reply: ReplyAttr) {
        if matches!(ino, ROOT | DISK) {
            reply.attr(&TTL, &self.attr(ino));
        } else {
            reply.error(libc::ENOENT);
        }
    }
    fn open(&mut self, _: &Request, ino: u64, flags: i32, reply: ReplyOpen) {
        if ino != DISK {
            reply.error(libc::EISDIR);
        } else if flags & libc::O_TRUNC != 0 {
            reply.error(libc::EINVAL);
        } else if !self.writable && flags & libc::O_ACCMODE != libc::O_RDONLY {
            reply.error(libc::EROFS);
        } else {
            reply.opened(0, FOPEN_DIRECT_IO);
        }
    }
    fn read(
        &mut self,
        _: &Request,
        _: u64,
        _: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        let Ok(offset) = u64::try_from(offset) else {
            return reply.error(libc::EINVAL);
        };
        let len = u64::from(size).min(self.client.size().saturating_sub(offset));
        self.readers.submit(ReadJob {
            offset,
            len: len as usize,
            reply,
        });
    }
    fn write(
        &mut self,
        _: &Request,
        _: u64,
        _: u64,
        offset: i64,
        data: &[u8],
        _: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyWrite,
    ) {
        if !self.writable {
            return reply.error(libc::EROFS);
        }
        let Ok(offset) = u64::try_from(offset) else {
            return reply.error(libc::EINVAL);
        };
        self.readers.drain();
        if self.client.write(offset, data).is_ok() {
            reply.written(data.len() as u32);
        } else {
            reply.error(libc::EIO);
        }
    }
    fn flush(&mut self, _: &Request, _: u64, _: u64, _: u64, reply: ReplyEmpty) {
        self.sync(reply);
    }
    fn fsync(&mut self, _: &Request, _: u64, _: u64, _: bool, reply: ReplyEmpty) {
        self.sync(reply);
    }
}

fn main() -> io::Result<()> {
    let args = Args::parse();
    let authority = args
        .uri
        .strip_prefix("rbd://")
        .or_else(|| args.uri.strip_prefix("ukdisk://"))
        .ok_or_else(|| io::Error::other("expected rbd://HOST:PORT"))?;
    let writable = !args.read_only;
    let token = if args.managed {
        Some(
            rbd::env_var("ATTACHMENT_TOKEN")
                .ok_or_else(|| io::Error::other("RBD_ATTACHMENT_TOKEN is not set"))?,
        )
    } else {
        None
    };
    let client = Arc::new(Client::connect_with_token(
        authority,
        writable,
        token.as_deref(),
    )?);
    if client.size() == 0 || client.size() > i64::MAX as u64 || client.size() % 512 != 0 {
        return Err(io::Error::other("invalid disk geometry"));
    }
    let directory = tempfile::Builder::new()
        .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
        .prefix("rbd-")
        .tempdir()?;
    let mut options = vec![
        MountOption::FSName("ukdisk".into()),
        MountOption::DefaultPermissions,
        MountOption::NoDev,
        MountOption::NoSuid,
        MountOption::NoExec,
    ];
    if args.read_only {
        options.push(MountOption::RO);
    }
    let image = Image {
        readers: Readers::new(client.clone())?,
        client: client.clone(),
        writable,
    };
    #[cfg(target_os = "macos")]
    options.extend([
        MountOption::CUSTOM("noalerts".into()),
        MountOption::CUSTOM("nobrowse".into()),
    ]);
    let session = fuser::spawn_mount2(image, directory.path(), &options).map_err(|error| {
        io::Error::other(format!("mounting the UKDISK image with FUSE: {error}"))
    })?;
    let path = directory.path().join("disk.raw");
    // getattr must traverse the mounted filesystem before signaling readiness.
    if path.metadata()?.len() != client.size() {
        return Err(io::Error::other("mounted disk size mismatch"));
    }
    writeln!(io::stdout().lock(), "{}", path.display())?;
    io::copy(&mut io::stdin().lock(), &mut io::sink())?;
    session.join();
    if writable {
        client.flush()?;
    }
    Ok(())
}
