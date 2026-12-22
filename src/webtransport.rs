// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use crate::{
    Backend,
    server::{accept_client, session},
};
use std::{io, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::Semaphore, time::timeout};
use wtransport::{
    ClientConfig, Endpoint,
    endpoint::{ConnectOptions, endpoint_side::Server},
};

fn authorization(token: &str) -> io::Result<String> {
    if token.len() < 32 || !token.bytes().all(|b| b.is_ascii_graphic()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "supply a disk token of at least 32 printable ASCII characters",
        ));
    }
    Ok(format!("Bearer {token}"))
}

pub async fn serve(
    endpoint: Endpoint<Server>,
    backend: impl Backend,
    token: &str,
) -> io::Result<()> {
    let auth = Arc::new(authorization(token)?);
    let backend = Arc::new(backend);
    let slots = Arc::new(Semaphore::new(64));
    let writer = Arc::new(Semaphore::new(1));
    let mut sessions = tokio::task::JoinSet::new();
    let stop = crate::server::shutdown_signal();
    tokio::pin!(stop);
    loop {
        while sessions.try_join_next().is_some() {}
        let accepted = tokio::select! {
            _ = &mut stop => None,
            accepted = async {
                let slot = slots.clone().acquire_owned().await.unwrap();
                (slot, endpoint.accept().await)
            } => Some(accepted),
        };
        let Some((slot, incoming)) = accepted else {
            eprintln!("Stopping: flushing acknowledged writes");
            return crate::server::drain(&mut sessions, backend.as_ref()).await;
        };
        let (auth, backend, writer) = (auth.clone(), backend.clone(), writer.clone());
        sessions.spawn(async move {
            let _slot = slot;
            let accepted = timeout(Duration::from_secs(10), async {
                let request = incoming.await.ok()?;
                if request.path() != "/disk" {
                    request.not_found().await;
                    return None;
                }
                if request.headers().get("authorization") != Some(&auth) {
                    request.forbidden().await;
                    return None;
                }
                let connection = request.accept().await.ok()?;
                let (write, read) = connection.accept_bi().await.ok()?;
                Some((connection, write, read))
            })
            .await;
            if let Ok(Some((_connection, mut write, read))) = accepted {
                let _ = session(read, &mut write, backend, writer).await;
                let _ = timeout(Duration::from_secs(10), write.finish()).await;
            }
        });
    }
}

/// Expose an authenticated WebTransport export to the synchronous native disk client.
pub async fn bridge(
    listener: TcpListener,
    config: ClientConfig,
    url: String,
    token: &str,
) -> io::Result<()> {
    if !listener.local_addr()?.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "disk bridge requires a loopback address",
        ));
    }
    let endpoint = Arc::new(Endpoint::client(config)?);
    let auth = authorization(token)?;
    let slots = Arc::new(Semaphore::new(64));
    loop {
        let slot = slots.clone().acquire_owned().await.unwrap();
        let mut local = accept_client(&listener).await;
        let endpoint = endpoint.clone();
        let request = ConnectOptions::builder(&url)
            .add_header("authorization", &auth)
            .build();
        tokio::spawn(async move {
            let _slot = slot;
            if local.set_nodelay(true).is_err() {
                return;
            }
            let opened = timeout(Duration::from_secs(10), async {
                let connection = endpoint.connect(request).await.map_err(io::Error::other)?;
                let (send, recv) = connection
                    .open_bi()
                    .await
                    .map_err(io::Error::other)?
                    .await
                    .map_err(io::Error::other)?;
                Ok::<_, io::Error>((connection, tokio::io::join(recv, send)))
            })
            .await;
            match opened {
                Ok(Ok((_connection, mut stream))) => {
                    let _ = tokio::io::copy_bidirectional_with_sizes(
                        &mut local,
                        &mut stream,
                        128 << 10,
                        128 << 10,
                    )
                    .await;
                }
                Ok(Err(e)) => eprintln!("disk bridge connection failed: {e}"),
                Err(_) => eprintln!("disk bridge connection timed out"),
            }
        });
    }
}
