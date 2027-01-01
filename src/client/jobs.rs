// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::{
    Device,
    network::network,
    retry::{RetryKey, RetrySchedule},
};
use crate::{
    Command, Result,
    unread::{BatchState, Unread},
};
use futures::{StreamExt, future::LocalBoxFuture, stream::FuturesUnordered};
use presage::{
    libsignal_service::protocol::{Aci, ServiceId},
    store::Thread,
};
use serde_json::Value;
use std::sync::Arc;
use tokio::{sync::Semaphore, time::Instant};

#[derive(Clone, Copy, Debug)]
pub(super) enum JobError {
    Offline,
    Failed(&'static str),
}

impl JobError {
    pub(super) fn message(&self) -> &'static str {
        match self {
            Self::Offline => "Wait until synchronization finishes",
            Self::Failed(message) => message,
        }
    }
}

type JobResult = std::result::Result<Value, JobError>;

pub(super) enum JobKind {
    Search,
    Send,
    Transfer,
}

// Requests carry the frontend's id. Internal work, like read receipts,
// has none and is never answered; its outcome updates the receipt queue.
#[derive(Debug, PartialEq)]
pub(super) enum Reply {
    Request(Option<u64>),
    Group(u64),
    Receipts(ServiceId, Vec<u64>),
    Reads(Vec<(Aci, u64)>),
}
type Response = (Reply, JobResult);

// Keep Signal sends (including activity) serialized. File transfers have
// independent capacity and all work is dropped with the session.
pub(super) struct Jobs {
    pending: FuturesUnordered<LocalBoxFuture<'static, Response>>,
    sends: Arc<Semaphore>,
    outstanding_sends: std::rc::Rc<std::cell::Cell<usize>>,
    transfers: Arc<Semaphore>,
    searches: Arc<Semaphore>,
    // No persisted receipts go out before the frontend confirms its opt-in.
    receipts_enabled: std::rc::Rc<std::cell::Cell<bool>>,
    retry: RetrySchedule,
}

impl Default for Jobs {
    fn default() -> Self {
        Self {
            pending: FuturesUnordered::new(),
            sends: Arc::new(Semaphore::new(1)),
            outstanding_sends: Default::default(),
            transfers: Arc::new(Semaphore::new(3)),
            searches: Arc::new(Semaphore::new(1)),
            receipts_enabled: Default::default(),
            retry: RetrySchedule::default(),
        }
    }
}

impl Jobs {
    pub(super) async fn next(&mut self) -> Option<Response> {
        self.pending.next().await
    }

    pub(super) fn receipts_enabled(&self) -> bool {
        self.receipts_enabled.get()
    }

    pub(super) fn next_scan(&self) -> Option<Instant> {
        self.retry.scan
    }

    pub(super) async fn flush_due(
        &mut self,
        unread: &mut Unread,
        manager: &Device,
        online: &tokio::sync::watch::Receiver<bool>,
    ) {
        if *online.borrow() && self.receipts_due() {
            self.retry.scan = None;
            self.flush_receipts(unread, manager, online).await;
            self.flush_reads(unread, manager, online).await;
        }
    }

    pub(super) fn has_sends(&self) -> bool {
        self.outstanding_sends.get() != 0
    }

    pub(super) async fn receipt_policy(
        &mut self,
        unread: &mut Unread,
        enabled: bool,
    ) -> Result<()> {
        if enabled {
            self.receipts_enabled.set(true);
            self.receipts_now();
        } else {
            // Invalidate jobs still waiting for the send permit. A later opt-in
            // must not revive them, even if the semaphore is still occupied.
            self.receipts_enabled.set(false);
            self.receipts_enabled = Default::default();
            self.retry.retain_peers(&[]);
            unread.discard_receipts().await?;
        }
        Ok(())
    }

    pub(super) fn receipts_now(&mut self) {
        self.retry.scan = Some(Instant::now());
    }

    fn receipts_due(&self) -> bool {
        self.retry.scan.is_some_and(|at| at <= Instant::now())
    }

    // Reserve four slots for user sends.
    fn can_queue_internal(&self) -> bool {
        self.pending.len() < 28
    }

    fn can_send_batch(&mut self) -> bool {
        if !self.can_queue_internal() {
            self.retry.rescan_later(Instant::now());
            return false;
        }
        true
    }

    // Queue persisted receipts for every peer not already in flight.
    // Anything that does not fit is picked up on the next pass.
    async fn flush_receipts(
        &mut self,
        unread: &mut Unread,
        manager: &Device,
        online: &tokio::sync::watch::Receiver<bool>,
    ) {
        if !self.receipts_enabled.get() {
            return;
        }
        let pending = match unread.pending_receipts().await {
            Ok(pending) => pending,
            Err(_) => return self.retry.rescan_later(Instant::now()),
        };
        self.retry.retain_peers(&pending);
        for (peer, mut timestamps) in pending {
            let key = RetryKey::Peer(peer);
            if !self.retry.ready(key, Instant::now()) {
                continue;
            }
            if !self.can_send_batch() {
                return;
            }
            let mut device = manager.clone();
            let online = online.clone();
            let thread = Thread::Contact(peer);
            // Recheck both privacy settings between batches.
            timestamps.truncate(100);
            let enabled = self.receipts_enabled.clone();
            let command = Command::ReadReceipts {
                chat: peer.service_id_string(),
                timestamps: timestamps.clone(),
            };
            let job = async move {
                if !enabled.get() {
                    return Ok(Value::Null);
                }
                if !*online.borrow() {
                    return Err(JobError::Offline);
                }
                network(&mut device, &thread, command)
                    .await
                    .map_err(JobError::Failed)
            };
            if self
                .queue(Reply::Receipts(peer, timestamps), JobKind::Send, job)
                .is_ok()
            {
                self.retry.in_flight.insert(key);
            } else {
                return self.retry.rescan_later(Instant::now());
            }
        }
    }

    // Start the countdown of timed messages read here on our other devices.
    async fn flush_reads(
        &mut self,
        unread: &mut Unread,
        manager: &Device,
        online: &tokio::sync::watch::Receiver<bool>,
    ) {
        let key = RetryKey::ReadSync;
        if !self.retry.ready(key, Instant::now()) {
            return;
        }
        let reads = match unread.pending_reads().await {
            Ok(reads) if reads.is_empty() => return self.retry.clear(key),
            Ok(reads) => reads.into_iter().take(100).collect::<Vec<_>>(),
            Err(_) => return self.retry.rescan_later(Instant::now()),
        };
        if !self.can_send_batch() {
            return;
        }
        let mut device = manager.clone();
        let online = online.clone();
        let me = Thread::Contact(manager.registration_data().service_ids.aci().into());
        let command = Command::ReadSync {
            reads: reads.clone(),
        };
        let job = async move {
            if !*online.borrow() {
                return Err(JobError::Offline);
            }
            network(&mut device, &me, command)
                .await
                .map_err(JobError::Failed)
        };
        if self.queue(Reply::Reads(reads), JobKind::Send, job).is_ok() {
            self.retry.in_flight.insert(key);
        } else {
            self.retry.rescan_later(Instant::now());
        }
    }

    pub(super) async fn reads_done(
        &mut self,
        unread: &mut Unread,
        reads: Vec<(Aci, u64)>,
        result: JobResult,
    ) {
        let key = RetryKey::ReadSync;
        self.retry.in_flight.remove(&key);
        let stored = match result {
            Ok(_) => unread.clear_reads(&reads).await,
            Err(JobError::Offline) => return,
            Err(JobError::Failed(_)) => unread.fail_reads(&reads).await,
        };
        self.batch_done(key, stored);
    }

    pub(super) async fn receipts_done(
        &mut self,
        unread: &mut Unread,
        peer: ServiceId,
        timestamps: Vec<u64>,
        result: JobResult,
    ) {
        let key = RetryKey::Peer(peer);
        self.retry.in_flight.remove(&key);
        let stored = match result {
            Ok(_) => unread.clear_receipts(peer, &timestamps).await,
            Err(JobError::Offline) => return,
            Err(JobError::Failed(_)) => unread.fail_receipts(peer, &timestamps).await,
        };
        self.batch_done(key, stored);
    }

    fn batch_done(&mut self, key: RetryKey, stored: Result<BatchState>) {
        if matches!(stored, Ok(BatchState::Cleared)) {
            self.retry.clear(key);
            // More work may have arrived while this batch was in flight.
            self.receipts_now();
        } else {
            self.retry.failed(key, Instant::now());
        }
    }

    pub(super) fn queue(
        &mut self,
        reply: Reply,
        lane: JobKind,
        job: impl Future<Output = JobResult> + 'static,
    ) -> Result<()> {
        // Leave queue space for user sends even with many open image-heavy chats.
        let (gate, limit) = match lane {
            JobKind::Send => (self.sends.clone(), 32),
            JobKind::Transfer => (self.transfers.clone(), 24),
            JobKind::Search => (self.searches.clone(), 24),
        };
        if self.pending.len() >= limit {
            return Err("Too many pending requests. Try again shortly");
        }
        // Count accepted sends before the future is first polled.
        let sends = matches!(lane, JobKind::Send).then(|| self.outstanding_sends.clone());
        if let Some(count) = &sends {
            count.set(count.get() + 1);
        }
        self.pending.push(Box::pin(async move {
            let _permit = gate.acquire().await.expect("job semaphore stays open");
            let result = job.await;
            if let Some(count) = sends {
                count.set(count.get() - 1);
            }
            (reply, result)
        }));
        Ok(())
    }
}

#[cfg(test)]
mod tests;
