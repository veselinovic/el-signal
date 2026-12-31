// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! A queue scan can happen at any time. Only the failed destination has to wait.
use presage::libsignal_service::protocol::ServiceId;
use std::{
    collections::{HashMap, HashSet},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
pub(super) enum RetryKey {
    Peer(ServiceId),
    ReadSync,
}

#[derive(Default)]
pub(super) struct RetrySchedule {
    pub(super) scan: Option<Instant>,
    pub(super) in_flight: HashSet<RetryKey>,
    failures: HashMap<RetryKey, (Duration, Instant)>,
}

impl RetrySchedule {
    fn wake_at(&mut self, at: Instant) {
        self.scan = Some(self.scan.map_or(at, |due| due.min(at)));
    }

    // Queue pressure and database scan errors aren't failed deliveries.
    pub(super) fn rescan_later(&mut self, now: Instant) {
        self.wake_at(now + Duration::from_secs(5));
    }

    pub(super) fn deadline(&self, key: RetryKey) -> Option<Instant> {
        self.failures.get(&key).map(|&(_, at)| at)
    }

    pub(super) fn ready(&mut self, key: RetryKey, now: Instant) -> bool {
        if self.in_flight.contains(&key) {
            return false;
        }
        if let Some(at) = self.deadline(key)
            && at > now
        {
            self.wake_at(at);
            return false;
        }
        true
    }

    pub(super) fn failed(&mut self, key: RetryKey, now: Instant) {
        let delay = self
            .failures
            .get(&key)
            .map_or(Duration::from_secs(5), |(previous, _)| *previous * 2)
            .min(Duration::from_secs(600));
        self.failures.insert(key, (delay, now + delay));
        self.wake_at(now + delay);
    }

    pub(super) fn clear(&mut self, key: RetryKey) {
        self.failures.remove(&key);
    }

    // The database can drop an exhausted batch even after a failed send.
    pub(super) fn retain_peers(&mut self, pending: &[(ServiceId, Vec<u64>)]) {
        if self.failures.is_empty() {
            return;
        }
        let peers: HashSet<_> = pending.iter().map(|(peer, _)| *peer).collect();
        self.failures.retain(|key, _| match key {
            RetryKey::Peer(peer) => peers.contains(peer),
            RetryKey::ReadSync => true,
        });
    }
}
