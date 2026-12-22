# rbd: remote block device
[![CI](https://github.com/tsirysndr/rbd/actions/workflows/ci.yml/badge.svg)](https://github.com/tsirysndr/rbd/actions/workflows/ci.yml)

A fixed-size block device served over one tiny TCP protocol. The client sees a
disk; `rbd` reads and writes its bytes in a raw image, an S3 or R2 bucket, or a
PostgreSQL database. Only requested bytes cross the network.

```sh
# prebuilt rbd and rbd-wt for Linux and macOS, x86_64 and arm64
curl -fsSL https://raw.githubusercontent.com/tsirysndr/rbd/main/install.sh | sh
# or from source
cargo build --release --features s3,postgres

# a raw image, read-only (add --write for a writable one)
target/release/rbd disk.img --listen 127.0.0.1:10809

# a 20 GiB sparse volume in PostgreSQL, created on first use
target/release/rbd 'postgres://user:pw@db/disks#dev' --write --create-size 20GiB

# an S3 or R2 volume with a local write-back journal
target/release/rbd s3://bucket/volumes/dev --write --create --s3-journal /var/lib/rbd/dev

# load an existing image into a new volume, then serve it
target/release/rbd 'postgres://user:pw@db/disks#alpine' --write --import alpine.img
```

Attach `rbd://127.0.0.1:10809` to a guest, or mount it as a file with the FUSE
helper (`--features mount`, binary `rbd-mount`). `--help` lists every option;
`RBD_VOLUME` can carry the export instead of the command line, so a database
password stays out of `ps`.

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

- **Protocol**: `UKDISK01` greeting, then frames of `op(1) offset(8) length(4)` with
  ops read 1, write 2, flush 3; replies are a status byte plus the data. Reads
  pipeline four deep; a write or flush waits for earlier reads. One writer per
  export, any number of readers.
- **Semantics**: a write is acknowledged when the backend has it; a flush is the
  durability barrier, like a disk's cache flush. PostgreSQL volumes commit each
  epoch of writes in one transaction and make a flush durable; S3 volumes upload
  64 KiB chunks, write-through or through a journal.
- **Backends** implement one trait (`src/backend.rs`): size, writability and
  async read, write, flush. Add yours and pass it to `serve`.

## Develop

```sh
cargo test --features s3,postgres                              # unit and protocol tests
RBD_PG_TEST_URL=postgres://user:pw@localhost/db cargo test --features postgres
cargo run --release --features postgres --example pg-benchmark -- postgres://user:pw@localhost/db
cargo run --release --example benchmark                        # local file against TCP
```

Features: `s3`, `postgres`, `webtransport` (`rbd-wt` server and bridge), `mount`
(`rbd-mount`, needs FUSE). Rust 1.85 or later, edition 2024.

Releases are built with [FluentCI](https://fluentci.io). The pipeline is a
PureScript module, `.fluentci/release`: `fluentci run --workflow release` sets
up the toolchain, builds, tests and packs the host target, and a tag `v*` runs
`fluentci run release ci` per target and publishes the tarballs with
`SHA256SUMS` (`.github/workflows/release.yml`). `install.sh` takes
`RBD_VERSION` and `RBD_INSTALL_DIR`.

MIT, see [LICENSE](LICENSE).
