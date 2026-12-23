// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Disappearing messages: storage, countdowns and removal.
use crate::{database::Database, store::ChatStore, tests::fixture, unread::Unread};
use presage::{
    libsignal_service::{
        content::{Content, ContentBody},
        prelude::Uuid,
        protocol::{Aci, ServiceId},
    },
    proto::{DataMessage, EditMessage, SyncMessage, sync_message},
    store::{ContentsStore, Store, Thread},
};
use sqlx::{ConnectOptions, Connection, SqliteConnection, sqlite::SqliteConnectOptions};
use std::path::Path;

const FAR: i64 = i64::MAX / 2;

fn me() -> Aci {
    Aci::from(Uuid::from_u128(456))
}

fn at(ts: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp_millis(ts).unwrap()
}

fn data(body: &str, secs: Option<u32>) -> DataMessage {
    DataMessage {
        body: Some(body.into()),
        expire_timer: secs,
        ..Default::default()
    }
}

fn incoming(ts: i64, body: &str, secs: Option<u32>) -> Content {
    let mut msg = crate::tests::sample();
    msg.metadata.client_timestamp = at(ts);
    msg.body = data(body, secs).into();
    msg
}

fn edit(ts: i64, target: u64, body: &str, secs: Option<u32>) -> Content {
    let mut msg = incoming(ts, body, secs);
    msg.body = EditMessage {
        target_sent_timestamp: Some(target),
        data_message: Some(data(body, secs)),
    }
    .into();
    msg
}

// A message sent from the phone, relayed to this device.
fn synced(ts: u64, start: Option<u64>, secs: u32) -> Content {
    let mut msg = crate::tests::sample();
    msg.metadata.sender = me().into();
    msg.body = SyncMessage {
        content: Some(sync_message::Content::Sent(sync_message::Sent {
            timestamp: Some(ts),
            expiration_start_timestamp: start,
            message: Some(data("from phone", Some(secs))),
            ..Default::default()
        })),
        ..Default::default()
    }
    .into();
    msg
}

fn peer() -> Thread {
    Thread::Contact(crate::tests::sample().metadata.sender)
}

async fn unread(dir: &Path) -> Unread {
    Unread::open(&dir.join("device.sqlite"), "fixture", me())
        .await
        .unwrap()
}

async fn raw(dir: &Path) -> SqliteConnection {
    SqliteConnectOptions::new()
        .filename(dir.join("device.sqlite"))
        .pragma("key", "'fixture'")
        .connect()
        .await
        .unwrap()
}

async fn body(store: &ChatStore, thread: &Thread, ts: u64) -> Option<String> {
    let ContentBody::DataMessage(data) = store.message(thread, ts).await.unwrap()?.body else {
        panic!("expected a data message");
    };
    Some(data.body().to_owned())
}

#[tokio::test]
async fn upgrade_adds_expiry_columns_and_keeps_messages() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    store
        .save_message(&peer(), incoming(1000, "kept", None))
        .await
        .unwrap();
    store.close().await.unwrap();
    let mut db = raw(dir.path()).await;
    // Recreate the layout written before disappearing messages were stored.
    sqlx::raw_sql(
        "DROP INDEX el_signal_deadline;
         ALTER TABLE thread_messages DROP COLUMN el_signal_expire_secs;
         ALTER TABLE thread_messages DROP COLUMN el_signal_expire_start;
         ALTER TABLE el_signal_pending_edit DROP COLUMN expire_secs;
         DROP TABLE el_signal_read_sync;",
    )
    .execute(&mut db)
    .await
    .unwrap();
    db.close().await.unwrap();
    for _ in 0..2 {
        let store = fixture(dir.path()).await;
        assert_eq!(body(&store, &peer(), 1000).await.as_deref(), Some("kept"));
        store.close().await.unwrap();
    }
    let mut db = raw(dir.path()).await;
    let columns: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM pragma_table_info('thread_messages')")
            .fetch_one(&mut db)
            .await
            .unwrap();
    assert_eq!(columns, 14);
    // A layout we do not know is still refused.
    sqlx::query("ALTER TABLE thread_messages ADD COLUMN surprise")
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    let path = dir.path().join("device.sqlite");
    assert!(Database::open(&path, "fixture").await.is_err());
}

#[tokio::test]
async fn unread_timed_messages_wait_for_the_reader() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    store
        .save_message(&peer(), incoming(1000, "timed", Some(60)))
        .await
        .unwrap();
    assert_eq!(body(&store, &peer(), 1000).await.as_deref(), Some("timed"));
    assert_eq!(store.0.next_expiry().await.unwrap(), None);
    assert!(store.0.expire_due(FAR).await.unwrap().is_empty());
    assert!(body(&store, &peer(), 1000).await.is_some());
    store.close().await.unwrap();
}

#[tokio::test]
async fn sent_messages_expire_after_a_restart_and_stay_gone() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let group = Thread::Group([7; 32]);
    let sent = synced(5000, Some(6000), 60);
    store.save_message(&group, sent.clone()).await.unwrap();
    store.close().await.unwrap();

    let store = fixture(dir.path()).await;
    assert_eq!(store.0.next_expiry().await.unwrap(), Some(66_000));
    assert!(store.0.expire_due(65_999).await.unwrap().is_empty());
    let gone = store.0.expire_due(66_000).await.unwrap();
    assert_eq!(gone, vec![(group.clone(), 5000, ServiceId::Aci(me()))]);
    assert!(body(&store, &group, 5000).await.is_none());
    assert_eq!(store.0.next_expiry().await.unwrap(), None);

    // Neither a replay nor a late edit may bring the content back.
    store.save_message(&group, sent).await.unwrap();
    let mut late = edit(9000, 5000, "late", Some(60));
    late.metadata.sender = me().into();
    store.save_message(&group, late).await.unwrap();
    assert!(body(&store, &group, 5000).await.is_none());
    let mut db = raw(dir.path()).await;
    let pending: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM el_signal_pending_edit")
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(pending, 0);
    db.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn expiry_reports_the_direct_peer_with_its_identity() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let pni = Thread::Contact(ServiceId::Pni(Uuid::from_u128(321).into()));
    store
        .save_message(&pni, synced(5000, None, 60))
        .await
        .unwrap();
    // Without an explicit start the countdown runs from the send time.
    assert_eq!(store.0.next_expiry().await.unwrap(), Some(65_000));
    let gone = store.0.expire_due(65_000).await.unwrap();
    assert_eq!(gone[0].0, pni);
    store.close().await.unwrap();
}

#[tokio::test]
async fn a_start_in_the_future_cannot_extend_a_message() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let now = chrono::Utc::now().timestamp_millis();
    store
        .save_message(&peer(), synced(5000, Some(now as u64 + 86_400_000), 60))
        .await
        .unwrap();
    let due = store.0.next_expiry().await.unwrap().unwrap();
    assert!((now + 60_000..now + 90_000).contains(&due));
    store.close().await.unwrap();
}

#[tokio::test]
async fn edits_keep_the_original_countdown() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    store
        .save_message(&peer(), synced(5000, None, 60))
        .await
        .unwrap();
    let mut change = edit(7000, 5000, "edited", Some(3600));
    change.metadata.sender = me().into();
    store.save_message(&peer(), change).await.unwrap();
    assert_eq!(body(&store, &peer(), 5000).await.as_deref(), Some("edited"));
    assert_eq!(store.0.next_expiry().await.unwrap(), Some(65_000));
    let ContentBody::DataMessage(saved) = store.message(&peer(), 5000).await.unwrap().unwrap().body
    else {
        panic!("expected a data message");
    };
    assert_eq!(saved.expire_timer, Some(60));
    store.close().await.unwrap();
}

#[tokio::test]
async fn timed_pending_edits_do_not_outlive_their_timer() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let count = || async {
        let mut db = raw(dir.path()).await;
        let n: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM el_signal_pending_edit")
            .fetch_one(&mut db)
            .await
            .unwrap();
        db.close().await.unwrap();
        n
    };
    store
        .save_message(&peer(), edit(7000, 1000, "early", Some(60)))
        .await
        .unwrap();
    assert_eq!(count().await, 1);
    let now = chrono::Utc::now().timestamp_millis();
    store.0.expire_due(now).await.unwrap();
    assert_eq!(count().await, 1);
    assert!(store.0.next_expiry().await.unwrap().is_some());
    store.0.expire_due(now + 120_000).await.unwrap();
    assert_eq!(count().await, 0);
    store.close().await.unwrap();
}

#[tokio::test]
async fn untimed_messages_never_expire_even_in_a_timed_chat() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = fixture(dir.path()).await;
    let mut unread = unread(dir.path()).await;
    store.update_expire_timer(&peer(), 60, 3).await.unwrap();
    store
        .save_message(&peer(), incoming(1000, "plain", None))
        .await
        .unwrap();
    assert!(store.0.expire_due(FAR).await.unwrap().is_empty());
    assert!(body(&store, &peer(), 1000).await.is_some());
    assert_eq!(unread.snapshot(&peer()).await.unwrap().0, 1);
    unread.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn reading_starts_the_countdown_and_queues_a_read_sync() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let mut db = unread(dir.path()).await;
    let group = Thread::Group([7; 32]);
    let author = crate::tests::sample().metadata.sender;
    for (ts, secs) in [(1000, Some(60)), (2000, None), (3000, Some(60))] {
        store
            .save_message(&group, incoming(ts, "hello", secs))
            .await
            .unwrap();
        if ts == 2000 {
            // Only what was on screen counts as read, not later arrivals.
            let (_, through) = db.snapshot(&group).await.unwrap();
            let before = chrono::Utc::now().timestamp_millis();
            db.read_with(&group, through, false).await.unwrap();
            let started = db.timers(&group, 0, 5000).await.unwrap();
            let key = |ts| (ts, author.service_id_string());
            assert_eq!(started.len(), 1);
            let (secs, start) = started[&key(1000)];
            assert_eq!(secs, 60);
            assert!(start.unwrap() >= before);
        }
    }
    let waiting = db.timers(&group, 3000, 3000).await.unwrap();
    assert_eq!(waiting[&(3000, author.service_id_string())], (60, None));
    db.close().await.unwrap();

    // The phone is still owed the timed read after a restart.
    let mut db = unread(dir.path()).await;
    let ServiceId::Aci(aci) = author else {
        panic!("expected an ACI");
    };
    assert_eq!(db.pending_reads().await.unwrap(), vec![(aci, 1000)]);
    db.clear_reads(&[(aci, 1000)]).await.unwrap();
    assert!(db.pending_reads().await.unwrap().is_empty());
    db.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn failed_read_syncs_are_given_up_eventually() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let mut db = unread(dir.path()).await;
    store
        .save_message(&peer(), incoming(1000, "timed", Some(60)))
        .await
        .unwrap();
    db.read_with(&peer(), FAR, false).await.unwrap();
    let owed = db.pending_reads().await.unwrap();
    assert_eq!(owed.len(), 1);
    for _ in 1..crate::unread::RECEIPT_ATTEMPTS {
        db.fail_reads(&owed).await.unwrap();
        assert_eq!(db.pending_reads().await.unwrap(), owed);
    }
    db.fail_reads(&owed).await.unwrap();
    assert!(db.pending_reads().await.unwrap().is_empty());
    db.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn the_earliest_read_on_any_device_wins() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let mut db = unread(dir.path()).await;
    let msg = incoming(1000, "timed", Some(60));
    let ServiceId::Aci(author) = msg.metadata.sender else {
        panic!("expected an ACI");
    };
    store.save_message(&peer(), msg).await.unwrap();
    store
        .save_message(&peer(), incoming(2000, "plain", None))
        .await
        .unwrap();
    let due = || async { store.0.next_expiry().await.unwrap() };

    // Read on the phone first: the countdown starts, the badge stays.
    let now = chrono::Utc::now().timestamp_millis();
    let changed = db.phone_read(author, 1000, now + 86_400_000).await.unwrap();
    assert_eq!(changed, vec![peer()]);
    assert!((now + 60_000..now + 90_000).contains(&due().await.unwrap()));
    assert_eq!(db.snapshot(&peer()).await.unwrap().0, 2);
    assert_eq!(db.phone_read(author, 1000, 50_000).await.unwrap().len(), 1);
    assert_eq!(due().await, Some(110_000));
    // Later reads change nothing, and untimed messages have no countdown.
    assert!(
        db.phone_read(author, 1000, 70_000)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        db.phone_read(author, 2000, 50_000)
            .await
            .unwrap()
            .is_empty()
    );
    db.read_with(&peer(), FAR, false).await.unwrap();
    assert_eq!(due().await, Some(110_000));
    // The phone already knows about this one.
    assert!(db.pending_reads().await.unwrap().is_empty());
    db.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn messages_sent_here_count_down_from_sending() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let db = unread(dir.path()).await;
    let mut sent = incoming(5000, "from Emacs", Some(60));
    sent.metadata.sender = me().into();
    store.save_message(&peer(), sent).await.unwrap();
    assert_eq!(store.0.next_expiry().await.unwrap(), Some(65_000));
    let gone = store.0.expire_due(65_000).await.unwrap();
    assert_eq!(gone, vec![(peer(), 5000, ServiceId::Aci(me()))]);
    db.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn early_phone_read_survives_restart_and_starts_only_the_matching_message() {
    let dir = tempfile::tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let mut db = unread(dir.path()).await;
    let msg = incoming(1000, "timed", Some(60));
    let ServiceId::Aci(author) = msg.metadata.sender else {
        unreachable!()
    };
    for at in [50_000, 40_000, 70_000] {
        assert!(db.phone_read(author, 1000, at).await.unwrap().is_empty());
    }
    db.close().await.unwrap();
    store.close().await.unwrap();
    let store = fixture(dir.path()).await;
    let group = Thread::Group([8; 32]);
    let mut other = msg.clone();
    other.metadata.sender = ServiceId::Aci(Uuid::from_u128(987).into());
    store.save_message(&group, other).await.unwrap();
    store
        .save_message(&peer(), incoming(2000, "later", Some(60)))
        .await
        .unwrap();
    assert_eq!(store.0.next_expiry().await.unwrap(), None);
    store.save_message(&peer(), msg).await.unwrap();
    assert_eq!(store.0.next_expiry().await.unwrap(), Some(100_000));
    assert_eq!(store.0.expire_due(100_000).await.unwrap().len(), 1);
    assert!(body(&store, &peer(), 1000).await.is_none());
    store.close().await.unwrap();
}

#[tokio::test]
async fn incompatible_expiry_schema_is_rejected_even_with_same_column_count() {
    let dir = tempfile::tempdir().unwrap();
    fixture(dir.path()).await.close().await.unwrap();
    let mut db = raw(dir.path()).await;
    sqlx::query("ALTER TABLE thread_messages RENAME COLUMN el_signal_expire_start TO unknown")
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    assert!(
        Database::open(&dir.path().join("device.sqlite"), "fixture")
            .await
            .is_err()
    );
}

#[tokio::test]
async fn timer_only_updates_refresh_the_inbox_without_creating_a_message() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = fixture(dir.path()).await;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    store.1 = tx;
    for (version, secs) in [(3, 60), (4, 0)] {
        let mut msg = incoming(1000, "", None);
        msg.body = DataMessage {
            flags: Some(presage::proto::data_message::Flags::ExpirationTimerUpdate as u32),
            expire_timer: Some(secs),
            expire_timer_version: Some(version),
            ..Default::default()
        }
        .into();
        store.save_message(&peer(), msg).await.unwrap();
        assert_eq!(
            store.expire_timer(&peer()).await.unwrap(),
            Some((secs, version))
        );
        assert!(store.message(&peer(), 1000).await.unwrap().is_none());
        assert!(matches!(
            rx.try_recv(),
            Ok(crate::store::Change::ConversationSettings)
        ));
    }
    store.close().await.unwrap();
}
