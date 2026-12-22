// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use rbd::FileBackend;
use std::{io, path::PathBuf};

#[derive(clap::Args)]
pub struct Export {
    /// Raw image path, s3://bucket/volume-prefix, or postgres://user:password@host/database#volume.
    /// RBD_VOLUME supplies it instead, keeping a password out of the command line.
    #[arg(value_name = "IMAGE")]
    image_arg: Option<PathBuf>,
    #[arg(skip = rbd::env_var("VOLUME").map(PathBuf::from))]
    volume_env: Option<PathBuf>,
    #[arg(long)]
    write: bool,
    /// Persistent SSD cache directory for clean S3 chunks (one per writable volume).
    #[cfg(feature = "s3")]
    #[arg(long, requires = "write")]
    s3_cache: Option<PathBuf>,
    /// Disable speculative downloads when the S3 read cache is empty.
    #[cfg(feature = "s3")]
    #[arg(long, requires = "s3_cache")]
    no_s3_prefetch: bool,
    /// Maximum cached payload, in bytes, MiB, or GiB (default: 512MiB).
    #[cfg(feature = "s3")]
    #[arg(long,requires="s3_cache",value_parser=parse_size)]
    s3_cache_size: Option<u64>,
    /// Persistent local write-back journal directory for this S3 volume. Flush waits for upload.
    #[cfg(feature = "s3")]
    #[arg(long, requires = "write")]
    pub s3_journal: Option<PathBuf>,
    /// Commit each write to PostgreSQL before acknowledging it, instead of at flush.
    #[cfg(feature = "postgres")]
    #[arg(long, requires = "write")]
    pg_write_through: bool,
    /// Clean block cache for a PostgreSQL volume, in bytes, MiB, or GiB (default: 128MiB).
    #[cfg(feature = "postgres")]
    #[arg(long, value_parser = parse_size)]
    pg_cache_size: Option<u64>,
    /// PostgreSQL connections for reads (default: 16). The writer uses one more.
    #[cfg(feature = "postgres")]
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=256))]
    pg_connections: Option<u32>,
    /// Persistent SSD cache directory for clean PostgreSQL blocks (one per provider).
    #[cfg(feature = "postgres")]
    #[arg(long)]
    pg_cache_dir: Option<PathBuf>,
    /// Maximum cached payload in that directory, in bytes, MiB, or GiB (default: 1GiB).
    #[cfg(feature = "postgres")]
    #[arg(long, requires = "pg_cache_dir", value_parser = parse_size)]
    pg_cache_dir_size: Option<u64>,
    /// Do not fetch ahead of sequential reads from S3 or PostgreSQL.
    #[arg(long)]
    no_readahead: bool,
    /// Create a blank S3 or PostgreSQL volume using RBD_DEFAULT_SIZE (default: 500GiB).
    #[arg(long, requires = "write", conflicts_with = "create_size")]
    create: bool,
    /// Create a blank S3 or PostgreSQL volume of this size (bytes, MiB, or GiB).
    #[arg(long, requires = "write", value_parser = parse_size)]
    create_size: Option<u64>,
    /// Create an S3 or PostgreSQL volume from a raw image and copy it in before serving.
    #[arg(long, requires = "write", conflicts_with_all = ["create", "create_size"])]
    import: Option<PathBuf>,
}

fn parse_size(value: &str) -> Result<u64, String> {
    let (number, factor) = if let Some(n) = value.strip_suffix("GiB") {
        (n, 1 << 30)
    } else if let Some(n) = value.strip_suffix("MiB") {
        (n, 1 << 20)
    } else {
        (value, 1)
    };
    number
        .parse::<u64>()
        .ok()
        .and_then(|size| size.checked_mul(factor))
        .filter(|size| *size > 0 && size % 512 == 0)
        .ok_or_else(|| "expected a positive, sector-aligned size in bytes, MiB, or GiB".into())
}

impl Export {
    /// The export: the command line's, else RBD_VOLUME (or UKDISK_VOLUME).
    fn image(&self) -> io::Result<&PathBuf> {
        self.image_arg
            .as_ref()
            .or(self.volume_env.as_ref())
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "pass the export as IMAGE or in RBD_VOLUME",
                )
            })
    }

    #[cfg(any(feature = "s3", feature = "postgres"))]
    fn creation_size(&self) -> io::Result<Option<u64>> {
        if let Some(image) = &self.import {
            let size = std::fs::metadata(image)?.len();
            if size == 0 || size % 512 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "the imported image needs a positive, sector-aligned size",
                ));
            }
            return Ok(Some(size));
        }
        if !self.create {
            return Ok(self.create_size);
        }
        let value = rbd::env_var("DEFAULT_SIZE").unwrap_or_else(|| "500GiB".into());
        parse_size(&value).map(Some).map_err(|e| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("RBD_DEFAULT_SIZE: {e}"),
            )
        })
    }

    /// Copy the image behind `--import` into a newly created volume, 1 MiB at a
    /// time, skipping zero chunks, and make it durable before serving.
    #[cfg(any(feature = "s3", feature = "postgres"))]
    async fn populate(&self, disk: &impl rbd::Backend) -> io::Result<()> {
        use std::io::Read;
        let Some(image) = &self.import else {
            return Ok(());
        };
        let mut file = std::fs::File::open(image)?;
        let mut offset = 0;
        let mut buf = vec![0; 1 << 20];
        loop {
            let mut filled = 0;
            while filled < buf.len() {
                match file.read(&mut buf[filled..])? {
                    0 => break,
                    n => filled += n,
                }
            }
            if filled == 0 {
                break;
            }
            if buf[..filled].iter().any(|&b| b != 0) {
                buf.truncate(filled);
                buf = disk.write(offset, buf).await?;
                buf.resize(1 << 20, 0);
            }
            offset += filled as u64;
        }
        disk.flush().await?;
        eprintln!("Imported {offset} bytes from {}", image.display());
        Ok(())
    }

    #[cfg(feature = "s3")]
    pub async fn s3(&self) -> io::Result<Option<rbd::S3Backend>> {
        match self.image()?.to_str().filter(|s| s.starts_with("s3://")) {
            Some(uri) => {
                let disk = rbd::S3Backend::open(uri, self.write, self.creation_size()?).await?;
                let disk = if self.no_readahead {
                    disk.without_readahead()
                } else {
                    disk
                };
                let disk = if let Some(path) = &self.s3_cache {
                    disk.with_read_cache_options(
                        path,
                        self.s3_cache_size.unwrap_or(512 << 20),
                        !self.no_s3_prefetch,
                    )
                    .await?
                } else {
                    disk
                };
                self.populate(&disk).await?;
                Ok(Some(disk))
            }
            None => Ok(None),
        }
    }

    fn is_postgres(&self) -> bool {
        self.image()
            .ok()
            .and_then(|p| p.to_str())
            .is_some_and(|s| s.starts_with("postgres://") || s.starts_with("postgresql://"))
    }

    #[cfg(feature = "postgres")]
    pub async fn postgres(&self) -> io::Result<Option<rbd::PgBackend>> {
        if !self.is_postgres() {
            return Ok(None);
        }
        let uri = self.image()?.to_str().unwrap();
        let mut options = rbd::PgOptions {
            write_through: self.pg_write_through,
            ..Default::default()
        };
        if let Some(bytes) = self.pg_cache_size {
            options.cache_bytes = bytes;
        }
        if let Some(connections) = self.pg_connections {
            options.connections = connections;
        }
        if let Some(dir) = &self.pg_cache_dir {
            options.disk_cache = Some((dir.clone(), self.pg_cache_dir_size.unwrap_or(1 << 30)));
        }
        options.readahead = !self.no_readahead;
        let disk =
            rbd::PgBackend::open_with(uri, self.write, self.creation_size()?, options).await?;
        self.populate(&disk).await?;
        Ok(Some(disk))
    }

    pub fn file(&self) -> io::Result<FileBackend> {
        if self
            .image()?
            .to_str()
            .is_some_and(|s| s.starts_with("s3://"))
        {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rebuild the provider with --features s3",
            ));
        }
        if self.is_postgres() {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "rebuild the provider with --features postgres",
            ));
        }
        if self.create || self.create_size.is_some() || self.import.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "creation requires an S3 or PostgreSQL volume",
            ));
        }
        #[cfg(feature = "s3")]
        if self.s3_journal.is_some() || self.s3_cache.is_some() {
            return Err(io::Error::other(
                "S3 cache and journal options require an S3 volume",
            ));
        }
        #[cfg(feature = "postgres")]
        if self.pg_write_through
            || self.pg_cache_size.is_some()
            || self.pg_connections.is_some()
            || self.pg_cache_dir.is_some()
        {
            return Err(io::Error::other(
                "PostgreSQL options require a PostgreSQL volume",
            ));
        }
        FileBackend::open(self.image()?, self.write)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_capacity_and_rejects_overflow_and_partial_sectors() {
        assert_eq!(parse_size("500GiB"), Ok(536870912000));
        assert_eq!(parse_size("64MiB"), Ok(67108864));
        assert_eq!(parse_size("512"), Ok(512));
        for invalid in ["0", "513", "500GB", "18446744073709551615GiB", ""] {
            assert!(parse_size(invalid).is_err());
        }
    }
}
