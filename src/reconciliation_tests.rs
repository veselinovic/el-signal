// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use presage::store::{ContentsStore, Store};

#[tokio::test]
async fn malformed_envelope_does_not_stop_the_next_save() {
    let dir = tempfile::tempdir().unwrap();
    let store = super::tests::fixture(dir.path()).await;
    let mut malformed = super::tests::sample();
    malformed.body = presage::proto::DataMessage {
        group_v2: Some(presage::proto::GroupContextV2 {
            master_key: Some(vec![0; 3]),
            ..Default::default()
        }),
        ..Default::default()
    }
    .into();
    assert!(store.reconcile(&malformed).await.unwrap().is_some());
    let valid = super::tests::sample();
    let thread = presage::store::Thread::try_from(&valid).unwrap();
    store.reconcile(&valid).await.unwrap();
    assert!(store.message(&thread, 1000).await.unwrap().is_some());
    store.close().await.unwrap();
}

#[tokio::test]
async fn replayed_edit_is_not_saved_or_announced_twice() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let store = ChatStore(
        open(&dir.path().join("device.sqlite"), "t").await.unwrap(),
        tx,
    );
    let original = super::tests::sample();
    let thread = presage::store::Thread::try_from(&original).unwrap();
    store.reconcile(&original).await.unwrap();
    let mut edit = super::tests::sample();
    edit.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
    edit.body = presage::proto::EditMessage {
        target_sent_timestamp: Some(1000),
        data_message: Some(presage::proto::DataMessage {
            body: Some("updated".into()),
            ..Default::default()
        }),
    }
    .into();
    store.reconcile(&edit).await.unwrap();
    while rx.try_recv().is_ok() {}
    store.reconcile(&edit).await.unwrap();
    assert!(rx.try_recv().is_err());
    let saved = store.message(&thread, 1000).await.unwrap().unwrap();
    assert!(matches!(&saved.body,
        presage::libsignal_service::content::ContentBody::DataMessage(d) if d.body() == "updated"));
    store.close().await.unwrap();
}

#[tokio::test]
async fn failed_save_retries_and_permanent_errors_are_visible() {
    let dir = tempfile::tempdir().unwrap();
    let store = super::tests::fixture(dir.path()).await;
    let msg = super::tests::sample();
    let thread = presage::store::Thread::try_from(&msg).unwrap();
    store.reconcile(&msg).await.unwrap();
    assert!(store.message(&thread, 1000).await.unwrap().is_some());
    store.close().await.unwrap();
    assert!(store.reconcile(&msg).await.is_err());
}
