// SPDX-License-Identifier: MIT
// Copyright (C) 2026 Tsiry Sandratraina

//! Sequential readahead policy, in units of a backend's blocks or chunks. A
//! read that continues the previous one (or lands inside the window already
//! fetched ahead of it) grows the window, up to a limit; a jump resets it.

use std::{ops::Range, sync::Mutex};

pub struct Readahead {
    state: Mutex<State>,
    initial: u64,
    max: u64,
}

struct State {
    /// The unit after the last read.
    next: u64,
    /// The end of the region fetched ahead so far.
    ahead: u64,
    /// The window to fetch ahead next time.
    size: u64,
}

impl Readahead {
    pub fn new(initial: u64, max: u64) -> Self {
        Self {
            state: Mutex::new(State {
                next: 0,
                ahead: 0,
                size: initial,
            }),
            initial,
            max,
        }
    }

    /// Note a read of units `first..=last` of `total`; the range worth
    /// fetching ahead now, if the pattern is sequential and the window
    /// fetched so far is less than half ahead of the read.
    pub fn observe(&self, first: u64, last: u64, total: u64) -> Option<Range<u64>> {
        let mut st = self.state.lock().unwrap();
        let sequential = first == st.next || (first > st.next && first < st.ahead);
        st.next = last + 1;
        if !sequential {
            st.size = self.initial;
            st.ahead = 0;
            return None;
        }
        st.size = (st.size * 2).min(self.max);
        let end = st.next.saturating_add(st.size).min(total);
        let start = st.ahead.max(st.next);
        if start >= end || st.ahead >= st.next + st.size / 2 {
            return None;
        }
        st.ahead = end;
        Some(start..end)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grows_on_sequential_reads_and_resets_on_jumps() {
        let r = Readahead::new(4, 16);
        assert_eq!(r.observe(0, 1, 1000), Some(2..10)); // first read: window 8
        assert_eq!(r.observe(2, 3, 1000), Some(10..20)); // continues: window 16
        assert_eq!(r.observe(4, 5, 1000), None); // still far ahead
        assert_eq!(r.observe(6, 12, 1000), Some(20..29)); // past half the window: top up
        assert_eq!(r.observe(500, 501, 1000), None); // a jump resets
        assert_eq!(r.observe(502, 502, 1000), Some(503..511));
        assert_eq!(r.observe(998, 999, 1000), None); // the end of the device
    }
}
