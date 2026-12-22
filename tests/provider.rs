// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use rbd::{Backend, Client, serve};
use std::{
    io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokio::net::TcpListener;

struct Pattern(Arc<AtomicUsize>);
impl Backend for Pattern {
    fn size(&self) -> u64 {
        4096
    }
    fn writable(&self) -> bool {
        true
    }
    async fn read(&self, offset: u64, mut buf: Vec<u8>) -> io::Result<Vec<u8>> {
        for (i, b) in buf.iter_mut().enumerate() {
            *b = (offset + i as u64) as u8;
        }
        Ok(buf)
    }
    async fn write(&self, _: u64, _: Vec<u8>) -> io::Result<Vec<u8>> {
        Err(io::Error::other("test backend failure"))
    }
    async fn flush(&self) -> io::Result<()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn backend_failure_preserves_framing_and_flush_order() -> io::Result<()> {
    let listen = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listen.local_addr()?.to_string();
    let flushes = Arc::new(AtomicUsize::new(0));
    tokio::spawn(serve(listen, Pattern(flushes.clone())));
    tokio::task::spawn_blocking(move || {
        let client = Client::connect(&addr, true)?;
        assert!(client.write(0, &[1]).is_err());
        assert!(client.read(u64::MAX, &mut [0; 1]).is_err());
        let mut data = [0; 3];
        client.read(255, &mut data)?;
        assert_eq!(data, [255, 0, 1]);
        client.flush()?;
        assert_eq!(flushes.load(Ordering::SeqCst), 1);
        Ok(())
    })
    .await?
}

#[cfg(feature = "webtransport")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn authenticated_quic_attach() -> Result<(), Box<dyn std::error::Error>> {
    use rbd::webtransport;
    use wtransport::{ClientConfig, Endpoint, Identity, ServerConfig};
    let id = Identity::self_signed(["localhost", "127.0.0.1"])?;
    let hash = id.certificate_chain().as_slice()[0].hash();
    let endpoint = Endpoint::server(
        ServerConfig::builder()
            .with_bind_address("127.0.0.1:0".parse()?)
            .with_identity(id)
            .build(),
    )?;
    let url = format!("https://{}/disk", endpoint.local_addr()?);
    let token = "private-token-for-the-test-disk-only";
    tokio::spawn(webtransport::serve(
        endpoint,
        Pattern(Default::default()),
        token,
    ));
    for (key, accepted) in [
        ("incorrect-token-for-the-test-disk-only", false),
        (token, true),
    ] {
        let listen = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listen.local_addr()?.to_string();
        let config = ClientConfig::builder()
            .with_bind_default()
            .with_server_certificate_hashes([hash.clone()])
            .build();
        let relay = tokio::spawn(webtransport::bridge(listen, config, url.clone(), key));
        tokio::task::spawn_blocking(move || -> io::Result<()> {
            let result = Client::connect(&addr, false);
            if accepted {
                let mut data = [0; 3];
                result?.read(19, &mut data)?;
                assert_eq!(data, [19, 20, 21]);
            } else {
                assert!(result.is_err());
            }
            Ok(())
        })
        .await??;
        relay.abort();
    }
    Ok(())
}

#[test]
fn interrupted_read_detaches_the_client() -> io::Result<()> {
    use std::io::{Read, Write};
    let listen = std::net::TcpListener::bind("127.0.0.1:0")?;
    let addr = listen.local_addr()?.to_string();
    let peer = std::thread::spawn(move || -> io::Result<()> {
        let (mut stream, _) = listen.accept()?;
        stream.read_exact(&mut [0; 9])?;
        stream.write_all(b"UKDISK01")?;
        stream.write_all(&[0])?;
        stream.write_all(&4096u64.to_be_bytes())?;
        stream.read_exact(&mut [0; 13])?;
        stream.write_all(&[0, 42])
    });
    let client = Client::connect(&addr, false)?;
    assert!(client.read(0, &mut [0; 32]).is_err());
    assert_eq!(
        client.read(0, &mut [0; 1]).unwrap_err().kind(),
        io::ErrorKind::NotConnected
    );
    peer.join().unwrap()
}

#[tokio::test]
async fn pipelined_reads_overlap_and_flush_waits_for_their_replies() -> io::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    struct FourReads(tokio::sync::Barrier, AtomicUsize);
    impl Backend for FourReads {
        fn size(&self) -> u64 {
            4096
        }
        fn writable(&self) -> bool {
            true
        }
        async fn read(&self, offset: u64, mut bytes: Vec<u8>) -> io::Result<Vec<u8>> {
            self.0.wait().await;
            tokio::time::sleep(std::time::Duration::from_millis(10 - offset)).await;
            bytes.fill(offset as u8);
            self.1.fetch_add(1, Ordering::SeqCst);
            Ok(bytes)
        }
        async fn write(&self, _: u64, bytes: Vec<u8>) -> io::Result<Vec<u8>> {
            Ok(bytes)
        }
        async fn flush(&self) -> io::Result<()> {
            assert!(matches!(self.1.load(Ordering::SeqCst), 4 | 8));
            Ok(())
        }
    }
    let listen = TcpListener::bind("127.0.0.1:0").await?;
    let address = listen.local_addr()?;
    let server = tokio::spawn(serve(
        listen,
        FourReads(tokio::sync::Barrier::new(4), AtomicUsize::new(0)),
    ));
    let mut socket = tokio::net::TcpStream::connect(address).await?;
    socket.write_all(b"UKDISK01\x01").await?;
    let mut hello = [0; 17];
    socket.read_exact(&mut hello).await?;
    for offset in 0..4_u64 {
        socket.write_u8(1).await?;
        socket.write_u64(offset).await?;
        socket.write_u32(1).await?;
    }
    socket.write_u8(3).await?;
    socket.write_all(&[0; 12]).await?;
    let mut replies = [0; 9];
    tokio::time::timeout(
        std::time::Duration::from_secs(3),
        socket.read_exact(&mut replies),
    )
    .await??;
    assert_eq!(replies, [0, 0, 0, 1, 0, 2, 0, 3, 0]);
    drop(socket);
    tokio::task::spawn_blocking(move || -> io::Result<()> {
        // Releasing the first writer may finish just after the FIN reaches
        // the provider. The batch only reads, so a read-only client suffices.
        let client = Client::connect(&address.to_string(), false)?;
        std::thread::scope(|scope| {
            let client = &client;
            let reads: Vec<_> = (0..4u64)
                .map(|offset| {
                    scope.spawn(move || -> io::Result<()> {
                        let mut value = [0; 1];
                        client.read(offset, &mut value)?;
                        assert_eq!(value[0], offset as u8);
                        Ok(())
                    })
                })
                .collect();
            for read in reads {
                read.join().unwrap()?;
            }
            Ok(())
        })
    })
    .await??;
    server.abort();
    Ok(())
}
