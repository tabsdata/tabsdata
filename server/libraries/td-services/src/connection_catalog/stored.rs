//
// Copyright 2026 Tabsdata Inc.
//

//! Wakes the requests of this process waiting on a schema re-read whenever
//! one is stored here. A waiter subscribes before it reads its catalog and
//! reads it again on every wake: a store through another apiserver process
//! wakes nobody here, and the wait then ends at its deadline.

use tokio::sync::watch;

pub struct StoredReads(watch::Sender<u64>);

impl Default for StoredReads {
    fn default() -> Self {
        Self(watch::Sender::new(0))
    }
}

impl StoredReads {
    pub(crate) fn notify(&self) {
        self.0
            .send_modify(|stored| *stored = stored.wrapping_add(1));
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<u64> {
        self.0.subscribe()
    }
}
