// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use super::*;
use std::{
    io::{BufWriter, Read, Write},
    net::{Shutdown, TcpStream, ToSocketAddrs},
    sync::{Condvar, Mutex},
    time::Duration,
};

/// Synchronous adapter for the native guest's positional disk callbacks.
pub struct Client {
    queue: Mutex<Queue>,
    changed: Condvar,
    reader: Mutex<TcpStream>,
    size: u64,
}

// Requests and replies have no wire IDs. Tickets maintain their FIFO order
// even when callers on different guest threads are scheduled out of order.
struct Queue {
    stream: Option<BufWriter<TcpStream>>,
    next: u64,
    sent: u64,
    received: u64,
    barrier: bool,
}
impl Queue {
    fn disconnect(&mut self) {
        if let Some(writer) = self.stream.take() {
            let (socket, _) = writer.into_parts();
            let _ = socket.shutdown(Shutdown::Both);
        }
    }
}

impl Client {
    pub fn connect(authority: &str, writable: bool) -> io::Result<Self> {
        Self::connect_with_token(authority, writable, None)
    }
    pub fn connect_with_token(
        authority: &str,
        writable: bool,
        token: Option<&str>,
    ) -> io::Result<Self> {
        if token.is_some_and(|v| v.len() != 64 || !v.bytes().all(|c| c.is_ascii_hexdigit())) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let deadline = Duration::from_secs(10);
        let mut last = io::Error::new(io::ErrorKind::InvalidInput, "expected host:port");
        for addr in authority.to_socket_addrs()? {
            let mut stream = match TcpStream::connect_timeout(&addr, deadline) {
                Ok(stream) => stream,
                Err(e) => {
                    last = e;
                    continue;
                }
            };
            stream.set_nodelay(true)?;
            stream.set_read_timeout(Some(Duration::from_secs(30)))?;
            stream.set_write_timeout(Some(Duration::from_secs(30)))?;
            let mut request = [0; 9];
            request[..8].copy_from_slice(MAGIC);
            request[8] = u8::from(writable);
            if let Some(token) = token {
                stream.write_all(token.as_bytes())?;
            }
            stream.write_all(&request)?;
            let mut hello = [0; 17];
            stream.read_exact(&mut hello)?;
            if &hello[..8] != MAGIC {
                return Err(io::ErrorKind::InvalidData.into());
            }
            check(hello[8])?;
            return Ok(Self {
                size: u64::from_be_bytes(hello[9..].try_into().unwrap()),
                reader: Mutex::new(stream.try_clone()?),
                changed: Condvar::new(),
                queue: Mutex::new(Queue {
                    stream: Some(BufWriter::with_capacity(16 * 1024, stream)),
                    next: 0,
                    sent: 0,
                    received: 0,
                    barrier: false,
                }),
            });
        }
        Err(last)
    }

    pub fn size(&self) -> u64 {
        self.size
    }

    fn range(&self, offset: u64, len: usize) -> io::Result<()> {
        if offset
            .checked_add(len as u64)
            .is_none_or(|end| end > self.size)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn request(&self, op: u8, offset: u64, input: &[u8], output: &mut [u8]) -> io::Result<()> {
        let lock_error = |_| io::Error::other("disk queue poisoned");
        let mut queue = self.queue.lock().map_err(lock_error)?;
        let ticket = queue.next;
        queue.next += 1;
        queue = self
            .changed
            .wait_while(queue, |q| {
                q.stream.is_some()
                    && (ticket != q.sent
                        || q.barrier
                        || q.sent - q.received >= 4
                        || (op != READ && q.sent != q.received))
            })
            .map_err(lock_error)?;
        let stream = queue.stream.as_mut().ok_or(io::ErrorKind::NotConnected)?;
        let mut header = [0; 13];
        header[0] = op;
        header[1..9].copy_from_slice(&offset.to_be_bytes());
        header[9..].copy_from_slice(&(input.len().max(output.len()) as u32).to_be_bytes());
        if let Err(error) = stream
            .write_all(&header)
            .and_then(|_| stream.write_all(input))
            .and_then(|_| stream.flush())
        {
            queue.disconnect();
            self.changed.notify_all();
            return Err(error);
        }
        queue.sent += 1;
        queue.barrier = op != READ;
        self.changed.notify_all();
        queue = self
            .changed
            .wait_while(queue, |q| q.stream.is_some() && q.received != ticket)
            .map_err(lock_error)?;
        if queue.stream.is_none() {
            return Err(io::ErrorKind::NotConnected.into());
        }
        drop(queue);
        let exchange = (|| -> io::Result<u8> {
            let mut reader = self
                .reader
                .lock()
                .map_err(|_| io::Error::other("disk reader poisoned"))?;
            let mut status = [0];
            reader.read_exact(&mut status)?;
            if status[0] == OK {
                reader.read_exact(output)?;
            }
            Ok(status[0])
        })();
        let mut queue = self.queue.lock().map_err(lock_error)?;
        queue.received += 1;
        queue.barrier = false;
        if exchange.is_err() {
            queue.disconnect();
        }
        self.changed.notify_all();
        check(exchange?)
    }
    pub fn read(&self, mut offset: u64, data: &mut [u8]) -> io::Result<()> {
        self.range(offset, data.len())?;
        for chunk in data.chunks_mut(MAX) {
            self.request(READ, offset, &[], chunk)?;
            offset += chunk.len() as u64;
        }
        Ok(())
    }
    pub fn write(&self, mut offset: u64, data: &[u8]) -> io::Result<()> {
        self.range(offset, data.len())?;
        for chunk in data.chunks(MAX) {
            self.request(WRITE, offset, chunk, &mut [])?;
            offset += chunk.len() as u64;
        }
        Ok(())
    }
    pub fn flush(&self) -> io::Result<()> {
        self.request(FLUSH, 0, &[], &mut [])
    }
}
