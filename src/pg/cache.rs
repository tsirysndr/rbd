// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

use super::Block;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

type Slot = Option<(u64, Block)>;

/// Direct-mapped cache of clean blocks. A hole is cached as `None` data.
///
/// The generation changes whenever committed data replaces cached blocks or
/// the cache is cleared. A reader that fetched from the database before such
/// an event must not install its (possibly stale) result afterwards.
pub struct BlockCache {
    slots: Box<[Mutex<Slot>]>,
    generation: AtomicU64,
    enabled: AtomicBool,
}

impl BlockCache {
    pub fn new(bytes: u64) -> Self {
        let count = (bytes / super::BLOCK as u64).clamp(1, 1 << 24) as usize;
        Self {
            slots: (0..count).map(|_| Mutex::new(None)).collect(),
            generation: AtomicU64::new(0),
            enabled: AtomicBool::new(true),
        }
    }

    fn slot(&self, index: u64) -> &Mutex<Slot> {
        &self.slots[index as usize % self.slots.len()]
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn get(&self, index: u64) -> Option<Block> {
        if !self.enabled.load(Ordering::Relaxed) {
            return None;
        }
        let slot = self.slot(index).lock().unwrap();
        match &*slot {
            Some((key, block)) if *key == index => Some(block.clone()),
            _ => None,
        }
    }

    /// Install a block the committer has just made visible in the database.
    pub fn insert(&self, index: u64, block: Block) {
        *self.slot(index).lock().unwrap() = Some((index, block));
    }

    /// Install a block fetched from the database while no commit or clear intervened.
    pub fn insert_fetched(&self, index: u64, block: Block, generation: u64) {
        if !self.enabled.load(Ordering::Relaxed) {
            return;
        }
        let mut slot = self.slot(index).lock().unwrap();
        if self.generation.load(Ordering::Acquire) == generation {
            *slot = Some((index, block));
        }
    }

    /// Publish a batch of committed blocks and invalidate concurrent fetches.
    pub fn commit<'a>(&self, blocks: impl IntoIterator<Item = (&'a u64, &'a Block)>) {
        // The data is committed already: a fetch that starts after this bump
        // sees it, and one that started earlier can no longer install itself.
        self.generation.fetch_add(1, Ordering::AcqRel);
        for (index, block) in blocks {
            self.insert(*index, block.clone());
        }
    }

    /// Forget everything: another provider has committed to this volume.
    pub fn clear(&self) {
        self.generation.fetch_add(1, Ordering::AcqRel);
        for slot in &self.slots {
            *slot.lock().unwrap() = None;
        }
    }

    /// Stop caching: used when a reader loses its invalidation channel.
    pub fn disable(&self) {
        self.enabled.store(false, Ordering::Relaxed);
        self.clear();
    }
}
