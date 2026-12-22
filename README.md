# rbd: remote block device

[![CI](https://github.com/tsirysndr/rbd/actions/workflows/ci.yml/badge.svg)](https://github.com/tsirysndr/rbd/actions/workflows/ci.yml)
[![Nix build](https://github.com/tsirysndr/rbd/actions/workflows/nix.yml/badge.svg)](https://github.com/tsirysndr/rbd/actions/workflows/nix.yml)
[![Release](https://github.com/tsirysndr/rbd/actions/workflows/release.yml/badge.svg)](https://github.com/tsirysndr/rbd/actions/workflows/release.yml)

A fixed-size block device served over one tiny TCP protocol. The client sees a
disk; `rbd` reads and writes its bytes in a raw image, an S3 or R2 bucket, or a
PostgreSQL database. Only requested bytes cross the network.

## Features

- **Three backends**: a raw image file, a sparse volume of 64 KiB objects in S3
  or Cloudflare R2 (write-through, or write-back through a local SQLite journal,
  with an SSD read cache), and a sparse volume of 4 KiB rows in PostgreSQL
  (write-back, one transaction per flush, one writer per volume).
- **Disk semantics**: a write is acknowledged when the backend has it; a flush is
  the durability barrier. Reads pipeline four deep; a write or flush waits for
  the reads before it. Many readers, one writer.
- **Transports**: plain TCP (`rbd://HOST:PORT`), NBD (`--nbd`, for QEMU,
  Firecracker and the Linux kernel), and WebTransport over QUIC with TLS and a
  bearer token (`rbd-wt`), whose bridge exposes a remote disk as a local TCP
  socket.
- **Tools**: `--import` loads an existing image into a new volume; `rbd-mount`
  exposes an export as a file through FUSE; one `Backend` trait to add your own.

## Install

Prebuilt `rbd` and `rbd-wt` for Linux and macOS, x86_64 and arm64:

```sh
curl -fsSL https://raw.githubusercontent.com/tsirysndr/rbd/main/install.sh | sh
```

With Homebrew:

```sh
brew install tsirysndr/tap/rbd
```

With Nix (flakes). The `tsirysndr` Cachix cache holds the CI builds, so
`cachix use` first saves compiling:

```sh
nix profile install nixpkgs#cachix   # once, if you do not have cachix
cachix use tsirysndr
nix profile install github:tsirysndr/rbd
# or try it without installing
nix run github:tsirysndr/rbd -- --help
```

From source (Rust 1.85 or later):

```sh
git clone https://github.com/tsirysndr/rbd
cd rbd
cargo install --path . --features s3,postgres,webtransport
```

`install.sh` takes `RBD_VERSION` and `RBD_INSTALL_DIR`. Cargo features: `s3`,
`postgres`, `webtransport` (`rbd-wt`), `mount` (`rbd-mount`, needs FUSE).

## Usage

```sh
# a raw image, read-only (add --write for a writable one)
rbd disk.img --listen 127.0.0.1:10809

# a 20 GiB sparse volume in PostgreSQL, created on first use
rbd 'postgres://user:pw@db/disks#dev' --write --create-size 20GiB

# an S3 or R2 volume with a local write-back journal
rbd s3://bucket/volumes/dev --write --create --s3-journal /var/lib/rbd/dev

# load an existing image into a new volume, then serve it
rbd 'postgres://user:pw@db/disks#alpine' --write --import alpine.img

# QUIC: serve on the storage host, bridge to a local socket on the client host
rbd-wt serve 0.0.0.0:4433 disk.img cert.pem key.pem --write
rbd-wt bridge 127.0.0.1:10810 https://storage.example.org:4433/disk

# the same export over NBD as well, for QEMU, Firecracker and the Linux kernel
rbd disk.img --write --listen 127.0.0.1:10809 --nbd 127.0.0.1:10811
qemu-system-x86_64 -drive file=nbd://127.0.0.1:10811,format=raw,if=virtio …
sudo nbd-client 127.0.0.1 10811 /dev/nbd0      # then a Firecracker drive at /dev/nbd0
```

Attach `rbd://127.0.0.1:10809` to a guest, or mount it as a file with
`rbd-mount rbd://127.0.0.1:10809`. The NBD listener serves one export under
any name, with flush, FUA, trim and write-zeroes; many readers, one writer,
shared with the native listener. `RBD_VOLUME` can carry the export instead of
the command line, so a database password stays out of `ps`; `RBD_TOKEN` is the
shared secret of `rbd-wt`. `rbd --help` lists every option.

## How it works

```mermaid
flowchart LR
    G["guest / client"] -->|"rbd:// TCP, 4 reads in flight"| S["rbd session"]
    B["rbd-wt bridge"] -->|"WebTransport, bearer token"| S
    S --> F["FileBackend\nraw image"]
    S --> P["PgBackend\n4 KiB rows, write-back,\none transaction per flush"]
    S --> O["S3Backend\n64 KiB objects, SSD cache,\nSQLite journal"]
    P --> DB[(PostgreSQL)]
    O --> S3[(S3 / R2)]
```

The wire format is a `UKDISK01` greeting, then frames of `op(1) offset(8)
length(4)` with ops read 1, write 2 and flush 3; a reply is a status byte plus
the data. Backends implement one trait (`src/backend.rs`): size, writability
and async read, write and flush.

## Benchmarks

Measured December 22, 2026 on an Apple M4 (macOS 15.6), client and server on
the same machine over loopback, one run each. "Native" is the Rust client of
`examples/benchmark.rs` against a 16 MiB raw image with a warm page cache;
"NBD" is `qemu-img bench` against a 256 MiB raw image through `--nbd`;
"PostgreSQL" is `examples/pg-benchmark.rs` against a local PostgreSQL 18 with
default settings, and "S3" is `examples/s3-benchmark.rs` against a single-node
[Garage](https://garagehq.deuxfleurs.fr) 2.6 on loopback (4 KiB operations on a
2 MiB volume of 64 KiB objects); both are backend calls without any transport.

| Path | 4 KiB read, depth 1 | 4 KiB write, depth 1 | 4 KiB read, depth 8 | 1 MiB read | 4 KiB write + flush |
| --- | ---: | ---: | ---: | ---: | ---: |
| raw file, no network | 629k IOPS, 1.6 µs | 310k IOPS, 3.2 µs | | 9.6 GiB/s (128 KiB) | 187/s |
| native TCP | 38k IOPS, 18 µs | 46k IOPS, 20 µs | | 2.5 GiB/s (128 KiB) | 213/s |
| NBD (qemu-img) | 26k IOPS | 30k IOPS | 140k IOPS | 6.1 GiB/s | 197/s |
| PostgreSQL, write-back | 10k IOPS, 82 µs uncached; 1 µs cached | acknowledged from memory | 23k IOPS | 1.5 GiB/s | 64 writes then flush: 2.1 ms |
| PostgreSQL, write-through | 10k IOPS | 5.3k IOPS, 127 µs (durable) | 35k IOPS | 2.2 GiB/s | included |
| S3 (Garage), write-through | 3.5k IOPS, 258 µs uncached; 1 µs cached | 1.9k IOPS, 505 µs (a conditional PUT each) | | | included |
| S3 (Garage), journal | 4.7k IOPS, 201 µs uncached | 136 IOPS, 6.2 ms (SQLite commit with F_FULLFSYNC) | | | 32 writes then flush: 13 ms |

Write-plus-flush rows are bound by the disk's own `fsync`. A PostgreSQL volume
over a real network adds its round trip to uncached reads and to flushes, and
its throughput for fresh random data is the database's insert rate (about 40
to 160 MiB/s on the machines tried); zero blocks cost nothing. The S3 journal
pays a durable SQLite commit per write so that a slow bucket can be uploaded
to in the background; on a loopback Garage that commit is the whole cost, and
against real S3 or R2 (hundreds of milliseconds per PUT) it is what makes
writes fast. To reproduce:

```sh
cargo run --release --example benchmark
cargo run --release --features postgres --example pg-benchmark -- postgres://user:pw@localhost/db
rbd disk.img --write --nbd 127.0.0.1:10811 & qemu-img bench -f raw -t none -c 20000 -s 4k -S 4k -d 8 nbd://127.0.0.1:10811

# S3: a throwaway single-node Garage (brew install garage), then the example
garage -c garage.toml server &      # replication_factor = 1, s3_region = "garage", api_bind_addr = "127.0.0.1:3900"
garage -c garage.toml layout assign -z dc1 -c 10G "$(garage -c garage.toml node id -q | cut -d@ -f1)"
garage -c garage.toml layout apply --version 1
garage -c garage.toml bucket create rbd-bench && garage -c garage.toml key create rbd-bench-key
garage -c garage.toml bucket allow --read --write --owner rbd-bench --key rbd-bench-key
AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=… AWS_REGION=garage AWS_ENDPOINT=http://127.0.0.1:3900 AWS_ALLOW_HTTP=true \
  cargo run --release --features s3 --example s3-benchmark -- s3://rbd-bench/benchmarks
```

## Develop

```sh
cargo test --features s3,postgres                              # unit and protocol tests
RBD_PG_TEST_URL=postgres://user:pw@localhost/db cargo test --features postgres
cargo run --release --features postgres --example pg-benchmark -- postgres://user:pw@localhost/db
cargo run --release --example benchmark                        # local file against TCP
```

Releases are built with [FluentCI](https://fluentci.io). The pipeline is a
PureScript module, `.fluentci/release`: `fluentci run --workflow release` sets
up the toolchain, builds, tests and packs the host target; a tag `v*` runs
`fluentci run release ci` per target and publishes the tarballs with
`SHA256SUMS`; pushes to `main` build and test; `fluentci run --workflow nix`
builds the flake and pushes it to the `tsirysndr` Cachix cache, on demand in CI
(`.github/workflows/nix.yml`).

MIT, see [LICENSE](LICENSE).
