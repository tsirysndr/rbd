// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use super::{CHUNK, Chunk, S3Backend};
use futures_util::TryStreamExt;
use object_store::{ObjectStore, path::Path};
use std::{
    collections::HashMap,
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::Semaphore, task::JoinHandle};

type Download = JoinHandle<io::Result<Chunk>>;

pub(super) struct StartupReads(Mutex<HashMap<u64, Download>>);

impl StartupReads {
    pub(super) async fn start(
        store: Arc<dyn ObjectStore>,
        prefix: &Path,
        chunks: u64,
        limit: usize,
    ) -> Self {
        let mut startup = Self(Mutex::new(HashMap::new()));
        let reads = startup.0.get_mut().unwrap();
        // Speculation has its own permits so demand reads never queue behind it.
        let window = Arc::new(Semaphore::new(16));
        let discover = async {
            let mut objects = store.list(Some(prefix));
            while let Ok(Some(meta)) = objects.try_next().await {
                let Some(index) = meta
                    .location
                    .filename()
                    .and_then(|name| u64::from_str_radix(name, 16).ok())
                else {
                    continue;
                };
                if index >= chunks
                    || meta.size != CHUNK as u64
                    || meta.location != prefix.child(format!("{index:016x}"))
                {
                    continue;
                }
                let store = store.clone();
                let window = window.clone();
                let key = meta.location;
                reads.insert(
                    index,
                    tokio::spawn(async move {
                        S3Backend::download(store.as_ref(), &key, &window).await
                    }),
                );
                if reads.len() == limit {
                    break;
                }
            }
        };
        // Existing cache validation happens separately. An empty cache can
        // serve demand reads even if speculative discovery fails or times out.
        let _ = tokio::time::timeout(Duration::from_secs(2), discover).await;
        startup
    }

    pub(super) fn take(&self, index: u64) -> Option<Download> {
        self.0.lock().unwrap().remove(&index)
    }

    #[cfg(test)]
    pub(super) fn queued(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

impl Drop for StartupReads {
    fn drop(&mut self) {
        for job in self.0.get_mut().unwrap().values() {
            job.abort();
        }
    }
}
