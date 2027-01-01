// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use crate::{client::tests::timed, unread::RECEIPT_ATTEMPTS};
use presage::{
    libsignal_service::prelude::Uuid,
    proto::DataMessage,
    store::{ContentsStore, Store},
};
use serde_json::json;
use std::time::Duration;
use tokio::time::timeout;

#[tokio::test]
async fn slow_transfers_do_not_hold_up_sends_or_other_replies() {
    let mut jobs = Jobs::default();
    let (release, blocked) = tokio::sync::oneshot::channel();
    jobs.queue(Reply::Request(Some(1)), JobKind::Transfer, async {
        blocked.await.unwrap();
        Ok(Value::Null)
    })
    .unwrap();
    jobs.queue(Reply::Request(Some(2)), JobKind::Send, async {
        Ok(json!("sent"))
    })
    .unwrap();
    let (id, result) = timeout(Duration::from_secs(1), jobs.next())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (id, result.unwrap()),
        (Reply::Request(Some(2)), json!("sent"))
    );
    release.send(()).unwrap();
    assert_eq!(jobs.next().await.unwrap().0, Reply::Request(Some(1)));
}

#[tokio::test]
async fn queued_previews_cannot_exhaust_send_capacity() {
    let mut jobs = Jobs::default();
    for id in 0..32 {
        if jobs
            .queue(
                Reply::Request(Some(id)),
                JobKind::Transfer,
                std::future::pending(),
            )
            .is_err()
        {
            break;
        }
    }
    jobs.queue(Reply::Request(Some(42)), JobKind::Send, async {
        Ok(Value::Null)
    })
    .unwrap();
}

#[tokio::test]
async fn overlapping_sends_stay_serialized() {
    let mut jobs = Jobs::default();
    let (release, blocked) = tokio::sync::oneshot::channel();
    jobs.queue(Reply::Request(Some(1)), JobKind::Send, async {
        blocked.await.unwrap();
        Ok(Value::Null)
    })
    .unwrap();
    jobs.queue(Reply::Request(Some(2)), JobKind::Send, async {
        Ok(Value::Null)
    })
    .unwrap();
    assert!(jobs.has_sends());
    assert!(futures::poll!(std::pin::pin!(jobs.next())).is_pending());
    release.send(()).unwrap();
    assert_eq!(jobs.next().await.unwrap().0, Reply::Request(Some(1)));
    assert!(jobs.has_sends());
    assert_eq!(jobs.next().await.unwrap().0, Reply::Request(Some(2)));
    assert!(!jobs.has_sends());
}

#[tokio::test]
async fn receipts_survive_restarts_and_retry_until_given_up() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("device.sqlite");
    let store = crate::tests::fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let msg = crate::tests::sample();
    let peer = msg.metadata.sender;
    let thread = Thread::Contact(peer);
    let mut unread = Unread::open(&path, "fixture", me).await.unwrap();
    store.save_message(&thread, msg).await.unwrap();
    let read = unread
        .read_with(&thread, i64::MAX, true)
        .await
        .unwrap()
        .receipts;
    assert_eq!(read.len(), 1);
    unread.close().await.unwrap();

    // A new helper process still owes the receipt.
    let mut unread = Unread::open(&path, "fixture", me).await.unwrap();
    assert_eq!(
        unread.pending_receipts().await.unwrap(),
        vec![(peer, read.clone())]
    );

    let mut jobs = Jobs::default();
    jobs.retry.scan = None;
    // Dropping the connection is not a delivery failure.
    jobs.retry.in_flight.insert(RetryKey::Peer(peer));
    jobs.receipts_done(&mut unread, peer, read.clone(), Err(JobError::Offline))
        .await;
    assert!(jobs.retry.in_flight.is_empty());
    for _ in 1..RECEIPT_ATTEMPTS {
        jobs.receipts_done(
            &mut unread,
            peer,
            read.clone(),
            Err(JobError::Failed("failed")),
        )
        .await;
        assert_eq!(unread.pending_receipts().await.unwrap().len(), 1);
    }
    // Failures back off instead of retrying in a hot loop.
    assert!(!jobs.receipts_due());
    jobs.receipts_done(
        &mut unread,
        peer,
        read.clone(),
        Err(JobError::Failed("failed")),
    )
    .await;
    assert!(unread.pending_receipts().await.unwrap().is_empty());

    // A plain read queues nothing; a successful send clears the queue.
    unread.read_with(&thread, i64::MAX, false).await.unwrap();
    assert!(unread.pending_receipts().await.unwrap().is_empty());
    sqlx::query("INSERT INTO el_signal_receipt(peer,ts) VALUES(?,7),(?,8)")
        .bind(peer.service_id_string())
        .bind(peer.service_id_string())
        .execute(unread.connection())
        .await
        .unwrap();
    // A second read arrived while the first batch was in flight.
    // The scheduler already checked the queue and skipped this peer.
    jobs.retry.scan = None;
    jobs.retry.in_flight.insert(RetryKey::Peer(peer));
    jobs.receipts_done(&mut unread, peer, vec![7], Ok(Value::Null))
        .await;
    assert!(jobs.receipts_due());
    assert_eq!(
        unread.pending_receipts().await.unwrap(),
        vec![(peer, vec![8])]
    );
    unread.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn unrelated_success_preserves_failed_peers_backoff() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::tests::fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let mut unread = crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
        .await
        .unwrap();
    let a = ServiceId::Aci(Aci::from(Uuid::from_u128(12)));
    let b = ServiceId::Aci(Aci::from(Uuid::from_u128(13)));
    sqlx::query("INSERT INTO el_signal_receipt(peer,ts) VALUES(?,7),(?,8)")
        .bind(a.service_id_string())
        .bind(b.service_id_string())
        .execute(unread.connection())
        .await
        .unwrap();
    let mut jobs = Jobs::default();
    jobs.retry
        .in_flight
        .extend([RetryKey::Peer(a), RetryKey::Peer(b)]);
    jobs.retry.scan = None;
    jobs.receipts_done(&mut unread, a, vec![7], Err(JobError::Failed("failed")))
        .await;
    assert!(!jobs.receipts_due());
    jobs.receipts_done(&mut unread, b, vec![8], Ok(Value::Null))
        .await;
    assert_eq!(unread.pending_receipts().await.unwrap(), vec![(a, vec![7])]);
    assert!(jobs.retry.in_flight.is_empty());
    let now = tokio::time::Instant::now();
    jobs.retry.scan = None;
    assert!(!jobs.retry.ready(RetryKey::Peer(a), now));
    assert!(jobs.retry.scan.is_some_and(|at| at > now));
    assert!(jobs.retry.ready(RetryKey::Peer(b), now));
    let c = ServiceId::Aci(Aci::from(Uuid::from_u128(14)));
    assert!(jobs.retry.ready(RetryKey::Peer(c), now));
    unread.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn opting_out_discards_old_receipts_but_keeps_timed_read_syncs() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::tests::fixture(dir.path()).await;
    let mut unread = crate::unread::Unread::open(
        &dir.path().join("device.sqlite"),
        "fixture",
        Uuid::from_u128(456).into(),
    )
    .await
    .unwrap();
    let mut msg = crate::tests::sample();
    let thread = Thread::Contact(msg.metadata.sender);
    msg.body = DataMessage {
        body: Some("timed".into()),
        expire_timer: Some(30),
        ..Default::default()
    }
    .into();
    store.save_message(&thread, msg).await.unwrap();
    unread.read_with(&thread, i64::MAX, true).await.unwrap();
    let mut jobs = Jobs::default();
    assert!(!jobs.receipts_enabled.get());
    jobs.receipt_policy(&mut unread, true).await.unwrap();
    assert_eq!(unread.pending_receipts().await.unwrap().len(), 1);
    let queued = jobs.receipts_enabled.clone();
    let peer = RetryKey::Peer(crate::tests::sample().metadata.sender);
    jobs.retry.failed(peer, Instant::now());
    jobs.retry.failed(RetryKey::ReadSync, Instant::now());
    jobs.receipt_policy(&mut unread, false).await.unwrap();
    assert!(jobs.retry.deadline(peer).is_none());
    assert!(jobs.retry.deadline(RetryKey::ReadSync).is_some());
    jobs.receipt_policy(&mut unread, true).await.unwrap();
    assert!(!queued.get());
    assert!(unread.pending_receipts().await.unwrap().is_empty());
    assert_eq!(unread.pending_reads().await.unwrap().len(), 1);
}

#[tokio::test]
async fn internal_jobs_carry_no_request_id() {
    let mut jobs = Jobs::default();
    jobs.queue(Reply::Request(None), JobKind::Send, async {
        Ok(Value::Null)
    })
    .unwrap();
    assert_eq!(jobs.next().await.unwrap().0, Reply::Request(None));
}

#[tokio::test]
async fn offline_is_classified_by_variant() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::tests::fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let mut unread = Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
        .await
        .unwrap();
    let msg = timed(1000);
    let peer = msg.metadata.sender;
    let thread = Thread::Contact(peer);
    store.save_message(&thread, msg).await.unwrap();
    unread.read_with(&thread, i64::MAX, true).await.unwrap();
    let reads = unread.pending_reads().await.unwrap();
    let mut jobs = Jobs::default();
    let offline = JobError::Offline;
    let failed = JobError::Failed("Wait until synchronization finishes");
    assert_eq!(offline.message(), failed.message());
    for (error, expected) in [(offline, 0), (failed, 1)] {
        jobs.receipts_done(&mut unread, peer, vec![1000], Err(error))
            .await;
        jobs.reads_done(&mut unread, reads.clone(), Err(error))
            .await;
        let attempts: (i64, i64) = sqlx::query_as(
            "SELECT r.attempts, s.attempts FROM el_signal_receipt r
             JOIN el_signal_read_sync s ON r.ts = s.ts WHERE r.ts = 1000",
        )
        .fetch_one(unread.connection())
        .await
        .unwrap();
        assert_eq!(attempts, (expected, expected));
    }
    store.close().await.unwrap();
    unread.close().await.unwrap();
}

#[tokio::test]
async fn exhausted_batches_do_not_delay_new_work() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::tests::fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let mut unread = Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
        .await
        .unwrap();
    let mut jobs = Jobs::default();
    let peer = timed(1000).metadata.sender;
    let thread = Thread::Contact(peer);
    store.save_message(&thread, timed(1000)).await.unwrap();
    unread.read_with(&thread, i64::MAX, true).await.unwrap();
    let reads = unread.pending_reads().await.unwrap();
    assert_eq!(reads.len(), 1);
    assert_eq!(
        unread.pending_receipts().await.unwrap(),
        vec![(peer, vec![1000])]
    );
    for _ in 0..RECEIPT_ATTEMPTS {
        jobs.receipts_done(
            &mut unread,
            peer,
            vec![1000],
            Err(JobError::Failed("failed")),
        )
        .await;
        jobs.reads_done(&mut unread, reads.clone(), Err(JobError::Failed("failed")))
            .await;
    }
    assert!(unread.pending_receipts().await.unwrap().is_empty());
    assert!(unread.pending_reads().await.unwrap().is_empty());

    // No scan of the empty queues intervenes before this next read.
    store.save_message(&thread, timed(2000)).await.unwrap();
    unread.read_with(&thread, i64::MAX, true).await.unwrap();
    let now = Instant::now();
    assert_eq!(
        (
            jobs.retry.ready(RetryKey::Peer(peer), now),
            jobs.retry.ready(RetryKey::ReadSync, now)
        ),
        (true, true)
    );
    store.close().await.unwrap();
    unread.close().await.unwrap();
}

#[tokio::test]
async fn read_syncs_retry_with_backoff_but_not_for_being_offline() {
    let dir = tempfile::tempdir().unwrap();
    let store = crate::tests::fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let mut unread = Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
        .await
        .unwrap();
    let msg = timed(1000);
    let thread = Thread::Contact(msg.metadata.sender);
    store.save_message(&thread, msg).await.unwrap();
    unread.read_with(&thread, i64::MAX, false).await.unwrap();
    let reads = unread.pending_reads().await.unwrap();
    assert_eq!(reads.len(), 1);
    let mut jobs = Jobs::default();
    for _ in 0..=RECEIPT_ATTEMPTS {
        jobs.reads_done(&mut unread, reads.clone(), Err(JobError::Offline))
            .await;
    }
    assert_eq!(unread.pending_reads().await.unwrap(), reads);
    jobs.retry.scan = None;
    jobs.reads_done(&mut unread, reads.clone(), Err(JobError::Failed("failed")))
        .await;
    assert_eq!(unread.pending_reads().await.unwrap(), reads);
    assert!(jobs.retry.scan.is_some() && !jobs.receipts_due());
    jobs.reads_done(&mut unread, reads, Ok(Value::Null)).await;
    assert!(unread.pending_reads().await.unwrap().is_empty());
    store.close().await.unwrap();
    unread.close().await.unwrap();
}

#[test]
fn full_queue_reschedules_without_a_delivery_failure() {
    let mut jobs = Jobs::default();
    for _ in 0..28 {
        jobs.queue(Reply::Request(None), JobKind::Send, std::future::pending())
            .unwrap();
    }
    jobs.retry.scan = None;
    assert!(!jobs.can_send_batch());
    assert!(jobs.retry.scan.is_some_and(|at| at > Instant::now()));
    assert!(jobs.retry.deadline(RetryKey::ReadSync).is_none());
}

#[test]
fn queue_limits_reserve_send_capacity() {
    let mut jobs = Jobs::default();
    for _ in 0..24 {
        jobs.queue(
            Reply::Request(None),
            JobKind::Transfer,
            std::future::pending(),
        )
        .unwrap();
    }
    for lane in [JobKind::Transfer, JobKind::Search] {
        assert!(
            jobs.queue(Reply::Request(None), lane, std::future::pending())
                .is_err()
        );
    }
    for _ in 24..28 {
        assert!(jobs.can_queue_internal());
        jobs.queue(Reply::Reads(vec![]), JobKind::Send, std::future::pending())
            .unwrap();
    }
    assert!(!jobs.can_queue_internal());
    for id in 28..32 {
        jobs.queue(
            Reply::Request(Some(id)),
            JobKind::Send,
            std::future::pending(),
        )
        .unwrap();
    }
    assert!(
        jobs.queue(
            Reply::Request(Some(32)),
            JobKind::Send,
            std::future::pending()
        )
        .is_err()
    );
}
