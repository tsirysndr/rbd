// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

mod common;
use clap::{Parser, Subcommand};
use rbd::webtransport;
use std::{error::Error, net::SocketAddr, path::PathBuf, time::Duration};
use tokio::net::TcpListener;
use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig, tls};

async fn client_config() -> Result<ClientConfig, Box<dyn Error>> {
    let builder = ClientConfig::builder().with_bind_default();
    let transport = if let Some(path) = rbd::env_var("CA_PEM") {
        let cert = tls::Certificate::load_pemfile(path).await?;
        let mut roots = tls::rustls::RootCertStore::empty();
        roots.add(cert.der().into())?;
        builder.with_custom_tls(tls::client::build_default_tls_config(roots.into(), None))
    } else {
        builder.with_native_certs()
    };
    Ok(transport
        .keep_alive_interval(Some(Duration::from_secs(5)))
        .build())
}

#[derive(Parser)]
struct Args {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
#[allow(clippy::large_enum_variant)]
enum Command {
    Serve {
        addr: SocketAddr,
        #[command(flatten)]
        export: common::Export,
        cert: PathBuf,
        key: PathBuf,
    },
    Bridge {
        addr: SocketAddr,
        url: String,
    },
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let token = rbd::env_var("TOKEN").ok_or("set RBD_TOKEN to the shared secret")?;
    match args.command {
        Command::Bridge { addr, url } => {
            let listener = TcpListener::bind(addr).await?;
            webtransport::bridge(listener, client_config().await?, url, &token).await?;
        }
        Command::Serve {
            addr,
            export,
            cert,
            key,
        } => {
            let identity = Identity::load_pemfiles(cert, key).await?;
            let config = ServerConfig::builder()
                .with_bind_address(addr)
                .with_identity(identity)
                .build();
            let endpoint = Endpoint::server(config)?;
            #[cfg(feature = "postgres")]
            if let Some(disk) = export.postgres().await? {
                webtransport::serve(endpoint, disk, &token).await?;
                return Ok(());
            }
            #[cfg(feature = "s3")]
            if let Some(disk) = export.s3().await? {
                if let Some(dir) = &export.s3_journal {
                    let buffered = rbd::JournalBackend::open(disk, dir).await?;
                    webtransport::serve(endpoint, buffered, &token).await?;
                    return Ok(());
                }
                webtransport::serve(endpoint, disk, &token).await?;
                return Ok(());
            }
            webtransport::serve(endpoint, export.file()?, &token).await?;
        }
    }
    Ok(())
}
