// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;
use presage::{
    libsignal_service::{
        content::{Content, ContentBody, Metadata},
        prelude::Uuid,
        protocol::{Aci, ServiceId},
    },
    proto::{
        DataMessage, EditMessage, SyncMessage,
        sync_message::{self, Sent},
    },
    store::{ContentsStore, MessagesQueryParams, Store, Thread},
};
use serde_json::json;
use tempfile::tempdir;

fn contact() -> ServiceId {
    ServiceId::Aci(Aci::from(Uuid::from_u128(123)))
}
pub(super) fn sample() -> Content {
    let ts = chrono::DateTime::from_timestamp_millis(1000).unwrap();
    Content {
        metadata: Metadata {
            sender: contact(),
            destination: contact(),
            sender_device: 1u8.try_into().unwrap(),
            pni_verified: None,
            client_timestamp: ts,
            server_timestamp: ts,
            needs_receipt: false,
            unidentified_sender: false,
            was_plaintext: false,
            server_guid: None,
        },
        body: DataMessage {
            body: Some("first message".into()),
            ..Default::default()
        }
        .into(),
    }
}

#[tokio::test]
async fn unlock_accepts_a_corrected_passphrase_and_limits_attempts() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("device.sqlite");
    open(&path, "secret").await.unwrap().close().await.unwrap();
    for (attempts, success) in [
        (vec!["wrong", "secret"], true),
        (vec!["wrong", "wrong", "wrong", "secret"], false),
    ] {
        let (tx, mut input) = mpsc::channel(4);
        for passphrase in attempts {
            tx.send(Request {
                id: 1,
                command: Command::Unlock {
                    passphrase: passphrase.into(),
                },
            })
            .await
            .unwrap();
        }
        drop(tx);
        let result = unlock(&path, &mut input).await;
        if success {
            let (store, _) = result.unwrap().unwrap();
            store.close().await.unwrap();
        } else {
            assert!(result.is_err());
        }
    }
}

#[test]
fn data_directory_comes_from_emacs_and_must_be_private() {
    assert!(data_dir(Some("relative/el-signal".into())).is_err());
    assert_eq!(
        data_dir(Some("/tmp/el-signal".into())).unwrap(),
        PathBuf::from("/tmp/el-signal")
    );
    assert!(data_dir(None).unwrap().ends_with("el-signal"));
    let parent = tempdir().unwrap();
    let nested = parent.path().join("var/el-signal");
    drop(lock(&nested).unwrap());
    let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&nested), 0o700);
    fs::set_permissions(&nested, fs::Permissions::from_mode(0o755)).unwrap();
    assert!(lock(&nested).is_err());
}

#[test]
fn exclusive_device_lock() {
    let parent = tempdir().unwrap();
    let dir = parent.path().join("el-signal");
    let guard = lock(&dir).unwrap();
    assert!(lock(&dir).is_err());
    drop(guard);
    assert!(lock(&dir).is_ok());
}
#[test]
fn migration_owns_the_source_lock_and_moves_all_files_together() {
    let parent = tempdir().unwrap();
    let old = parent.path().join("old");
    let new = parent.path().join("new");
    let guard = lock(&old).unwrap();
    let names = ["device.sqlite", "device.sqlite-wal", "device.sqlite-shm"];
    for name in names {
        fs::write(old.join(name), name).unwrap();
    }
    assert!(migrate(&old, &new).is_err());
    drop(guard);
    fs::create_dir(&new).unwrap();
    fs::write(new.join("device.sqlite-wal"), "other").unwrap();
    assert!(migrate(&old, &new).is_err());
    for name in names {
        assert!(old.join(name).is_file());
    }
    let destination = parent.path().join("empty");
    fs::create_dir(&destination).unwrap();
    migrate(&old, &destination).unwrap();
    assert!(!old.exists());
    for name in names {
        assert_eq!(fs::read_to_string(destination.join(name)).unwrap(), name);
    }
}

#[tokio::test]
async fn upgrade_keeps_message_authors_unread_sequences_and_feedback() {
    use presage_store_sqlite::{OnNewIdentity, SqliteStore};
    use sqlx::{ConnectOptions, Connection, sqlite::SqliteConnectOptions};
    let dir = tempdir().unwrap();
    let path = dir.path().join("device.sqlite");
    let legacy = SqliteStore::open_with_passphrase(
        path.to_str().unwrap(),
        Some("fixture"),
        OnNewIdentity::Reject,
    )
    .await
    .unwrap();
    let thread = Thread::Contact(contact());
    legacy.save_message(&thread, sample()).await.unwrap();
    legacy.close().await.unwrap();
    let mut connection = SqliteConnectOptions::new()
        .filename(&path)
        .pragma("key", "'fixture'")
        .connect()
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE el_signal_unread(seq INTEGER PRIMARY KEY AUTOINCREMENT,
            thread_id INTEGER, ts INTEGER, UNIQUE(thread_id,ts));
         INSERT INTO el_signal_unread SELECT 42,thread_id,ts FROM thread_messages;
         CREATE TABLE el_signal_feedback(thread_id INTEGER,ts INTEGER,actor TEXT,
            emoji TEXT,reaction_ts INTEGER,receipt INTEGER,PRIMARY KEY(thread_id,ts,actor));
         INSERT INTO el_signal_feedback
         SELECT thread_id,ts,sender_service_id,'👍',1234,0 FROM thread_messages;
         CREATE INDEX el_signal_thread_latest ON thread_messages(thread_id,ts);",
    )
    .execute(&mut connection)
    .await
    .unwrap();
    // Force a failure after the original message table has been replaced.
    // Both the schema and the data must still be usable on the next attempt.
    sqlx::query("CREATE TABLE el_signal_old_feedback (reserved INTEGER)")
        .execute(&mut connection)
        .await
        .unwrap();
    assert!(Database::open(&path, "fixture").await.is_err());
    let author_pk: i64 = sqlx::query_scalar(
        "SELECT pk FROM pragma_table_info('thread_messages') WHERE name='sender_service_id'",
    )
    .fetch_one(&mut connection)
    .await
    .unwrap();
    assert_eq!(author_pk, 0);
    sqlx::query("DROP TABLE el_signal_old_feedback")
        .execute(&mut connection)
        .await
        .unwrap();
    connection.close().await.unwrap();
    for _ in 0..2 {
        let store = fixture(dir.path()).await;
        let mut unread =
            crate::unread::Unread::open(&path, "fixture", Aci::from(Uuid::from_u128(456)))
                .await
                .unwrap();
        assert_eq!(unread.snapshot(&thread).await.unwrap(), (1, 42));
        let feedback = unread.feedback(&thread, 1000, 1000).await.unwrap();
        assert_eq!(feedback.len(), 1);
        assert_eq!(feedback[0].1, contact().service_id_string());
        assert_eq!(feedback[0].3.as_deref(), Some("👍"));
        let row = store
            .lookup_message(&thread, 1000, Some(contact()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.body.into_proto(), sample().body.into_proto());
        unread.close().await.unwrap();
        store.close().await.unwrap();
    }
}

#[test]
fn invalid_requests_keep_their_id_when_possible() {
    assert!(matches!(parse(r#"{"id":7,"op":"bogus"}"#), Err(Some(7))));
    assert!(matches!(parse(r#"{"id":8,"op":"history"}"#), Err(Some(8))));
    assert!(matches!(parse("not json"), Err(None)));
    assert!(matches!(parse(r#"{"op":"refresh"}"#), Err(None)));
    assert!(parse(r#"{"id":9,"op":"refresh"}"#).is_ok());
}

#[test]
fn preview_request_uses_message_and_attachment_index() {
    let req: Request =
        serde_json::from_str(r#"{"id":1,"op":"preview","chat":"abc","ts":42,"index":1}"#).unwrap();
    assert!(matches!(
        req.command,
        Command::Preview {
            chat,
            ts: MessageRef::Timestamp(42),
            index: 1,
            animate: false,
            ffmpeg: None,
        } if chat == "abc"
    ));
}

#[test]
fn author_qualified_targets_round_trip_through_the_wire() {
    let target = json!({"ts":42,"author":contact().service_id_string()});
    let request = json!({"id":1,"op":"preview","chat":"abc","ts":target,"index":0});
    let Command::Preview { ts, .. } = parse(&request.to_string()).unwrap().command else {
        panic!("expected preview")
    };
    assert_eq!(ts.parts().unwrap(), (42, Some(contact())));
    let request = json!({"id":2,"op":"message","chat":"abc","target":target});
    let Command::Message { target, .. } = parse(&request.to_string()).unwrap().command else {
        panic!("expected message")
    };
    assert_eq!(target.parts().unwrap(), (42, Some(contact())));
}

#[test]
fn wire_multiline_and_qr() {
    let req: Request =
        serde_json::from_str(r#"{"id":3,"op":"send","chat":"abc","text":"Hello\n🌍"}"#).unwrap();
    assert!(matches!(req.command,Command::Send {text,..} if text=="Hello\n🌍"));
    let rows = qr("sgnl://linkdevice?dummy=test").unwrap();
    assert!(
        rows.len() >= 21
            && rows
                .iter()
                .all(|s| s.len() == rows.len() && s.chars().all(|c| matches!(c, '0' | '1')))
    );
    assert!(rows[0].starts_with("1111111"));
}
#[tokio::test]
async fn encryption_and_unlock() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("device.sqlite");
    assert!(open(&path, "").await.is_err());
    let db = open(&path, "test's passphrase").await.unwrap();
    db.close().await.unwrap();
    assert!(!fs::read(&path).unwrap().starts_with(b"SQLite format 3"));
    assert!(open(&path, "wrong").await.is_err());
    open(&path, "test's passphrase")
        .await
        .unwrap()
        .close()
        .await
        .unwrap();
}
#[tokio::test]
async fn unread_preserves_pni_identity() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("device.sqlite");
    let store = fixture(dir.path()).await;
    let mut unread = crate::unread::Unread::open(&path, "fixture", Aci::from(Uuid::from_u128(456)))
        .await
        .unwrap();
    let mut msg = sample();
    msg.metadata.sender = ServiceId::Pni(Uuid::from_u128(321).into());
    let thread = Thread::Contact(msg.metadata.sender);
    store.save_message(&thread, msg).await.unwrap();
    let contacts = unread
        .counts()
        .await
        .unwrap()
        .into_keys()
        .collect::<Vec<_>>();
    unread.close().await.unwrap();
    store.close().await.unwrap();
    assert_eq!(contacts, vec![thread]);
}

#[tokio::test]
async fn unread_survives_restart_and_stale_reads() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("device.sqlite");
    let store = fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let direct = Thread::Contact(contact());
    let group = Thread::Group([7; 32]);
    let mut old = sample();
    old.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(100).unwrap();
    store.save_message(&direct, old).await.unwrap();
    let mut unread = crate::unread::Unread::open(&path, "fixture", me)
        .await
        .unwrap();
    for thread in [&direct, &group] {
        store.save_message(thread, sample()).await.unwrap();
        store.save_message(thread, sample()).await.unwrap();
    }
    let mut sent = sample();
    sent.metadata.sender = ServiceId::Aci(me);
    sent.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
    store.save_message(&direct, sent).await.unwrap();
    let (count, through) = unread.snapshot(&direct).await.unwrap();
    assert_eq!(count, 1);
    unread.read(&direct, through).await.unwrap();
    unread.close().await.unwrap();
    store.0.close().await.unwrap();
    let mut store = fixture(dir.path()).await;
    let mut unread = crate::unread::Unread::open(&path, "fixture", me)
        .await
        .unwrap();
    assert_eq!(unread.snapshot(&direct).await.unwrap(), (0, 0));
    assert_eq!(unread.snapshot(&group).await.unwrap().0, 1);
    let mut late = sample();
    late.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(500).unwrap();
    store.save_message(&direct, late).await.unwrap();
    unread.read(&direct, through).await.unwrap();
    assert_eq!(unread.snapshot(&direct).await.unwrap().0, 1);
    store.delete_message(&group, 1000).await.unwrap();
    assert_eq!(unread.snapshot(&group).await.unwrap(), (0, 0));
    assert_eq!(
        unread
            .counts()
            .await
            .unwrap()
            .into_keys()
            .collect::<Vec<_>>(),
        vec![direct]
    );
    unread.close().await.unwrap();
    store.0.close().await.unwrap();
}

#[tokio::test]
async fn receipts_cover_the_unread_snapshot_and_latest_is_batched() {
    let dir = tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let direct = Thread::Contact(contact());
    let group = Thread::Group([7; 32]);
    let mut unread = crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
        .await
        .unwrap();
    store.save_message(&group, sample()).await.unwrap();
    for ts in 1..=52 {
        let mut msg = sample();
        msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(ts).unwrap();
        if ts == 52 {
            msg.metadata.sender = me.into();
        }
        store.save_message(&direct, msg).await.unwrap();
    }
    let latest = unread.latest_messages().await.unwrap();
    let (ts, sender, data) = latest.get(&direct).unwrap().unwrap();
    assert_eq!((ts, sender), (52, ServiceId::Aci(me)));
    assert_eq!(data.body(), "first message");
    assert_eq!(latest.get(&group).unwrap().unwrap().0, 1000);
    assert!(latest.get(&Thread::Group([8; 32])).unwrap().is_none());
    let (_, through) = unread.snapshot(&direct).await.unwrap();
    store.save_message(&direct, sample()).await.unwrap();
    let mut receipts = unread.read(&direct, through).await.unwrap();
    receipts.sort_unstable();
    assert_eq!(receipts, (1..=51).collect::<Vec<_>>());
    assert!(unread.read(&direct, through).await.unwrap().is_empty());
    assert_eq!(unread.snapshot(&direct).await.unwrap().0, 1);
    let (_, group_through) = unread.snapshot(&group).await.unwrap();
    assert!(unread.read(&group, group_through).await.unwrap().is_empty());
    unread.close().await.unwrap();
    store.close().await.unwrap();
}

#[tokio::test]
async fn timeline_edits_duplicates_and_deletes() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("device.sqlite");
    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut store = ChatStore(open(&path, "testing").await.unwrap(), tx);
    let thread = Thread::Contact(contact());
    let mut unread = crate::unread::Unread::open(&path, "testing", Aci::from(Uuid::from_u128(456)))
        .await
        .unwrap();
    store.save_message(&thread, sample()).await.unwrap();
    let arrival = unread.snapshot(&thread).await.unwrap();
    assert_eq!(arrival.0, 1);
    assert!(matches!(
        rx.try_recv().unwrap(),
        store::Change::Message { fresh: true, .. }
    ));
    store.save_message(&thread, sample()).await.unwrap();
    assert!(rx.try_recv().is_err());
    let mut edit = sample();
    edit.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
    edit.body = EditMessage {
        target_sent_timestamp: Some(1000),
        data_message: Some(DataMessage {
            body: Some("updated".into()),
            ..Default::default()
        }),
    }
    .into();
    let (result, saved) = store::track_save(store.save_message(&thread, edit.clone())).await;
    result.unwrap();
    assert!(saved.matches(&edit));
    assert!(!saved.matches(&sample()));
    assert!(matches!(
        rx.try_recv().unwrap(),
        store::Change::Message { fresh: false, .. }
    ));
    assert!(rx.try_recv().is_err());
    let (_, next) = store::track_save(std::future::ready(())).await;
    assert!(!next.matches(&edit));
    assert_eq!(unread.snapshot(&thread).await.unwrap(), arrival);
    unread.read(&thread, arrival.1).await.unwrap();
    store.save_message(&thread, edit).await.unwrap();
    assert_eq!(unread.snapshot(&thread).await.unwrap(), (0, 0));
    unread.close().await.unwrap();
    let messages = store
        .messages(&thread, MessagesQueryParams::from(..2001).limit(50))
        .await
        .unwrap()
        .collect::<std::result::Result<Vec<_>, _>>()
        .unwrap();
    assert_eq!(messages.len(), 1);
    assert!(matches!(&messages[0].body, ContentBody::DataMessage(d) if d.body() == "updated"));
    assert!(store.delete_message(&thread, 1000).await.unwrap());
    assert!(store.message(&thread, 1000).await.unwrap().is_none());
    store.close().await.unwrap();
}
#[tokio::test]
async fn group_phone_sync_and_retention() {
    let dir = tempdir().unwrap();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let store = ChatStore(
        open(&dir.path().join("test.sqlite"), "testing")
            .await
            .unwrap(),
        tx,
    );
    let thread = Thread::Group([7; 32]);
    let mut ts = 1233;
    for (expiry, once) in [(30, true), (0, true), (30, false), (0, false)] {
        ts += 1;
        let mut msg = sample();
        msg.body = SyncMessage {
            content: Some(sync_message::Content::Sent(Sent {
                timestamp: Some(ts),
                message: Some(DataMessage {
                    expire_timer: Some(expiry),
                    is_view_once: Some(once),
                    body: Some("sent from phone".into()),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        }
        .into();
        store.save_message(&thread, msg).await.unwrap();
        assert_eq!(store.message(&thread, ts).await.unwrap().is_some(), !once);
    }
    for saved in [1236, 1237] {
        assert!(matches!(
            rx.try_recv().unwrap(),
            store::Change::Message { timestamp, .. } if timestamp == saved
        ));
    }
    assert!(rx.try_recv().is_err());
    store.close().await.unwrap();
}

pub(super) async fn fixture(dir: &std::path::Path) -> ChatStore {
    let (tx, _) = mpsc::unbounded_channel();
    ChatStore(
        open(&dir.join("device.sqlite"), "fixture").await.unwrap(),
        tx,
    )
}

#[tokio::test]
async fn anonymous_delete_cannot_erase_another_author() {
    let dir = tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let thread = Thread::Contact(contact());
    store.save_message(&thread, sample()).await.unwrap();
    let mut tombstone = sample();
    tombstone.body = presage::proto::NullMessage::default().into();
    tombstone.metadata.sender = ServiceId::Aci(Aci::from(Uuid::nil()));
    store.save_message(&thread, tombstone).await.unwrap();
    assert!(store.message(&thread, 1000).await.unwrap().is_some());
    store.close().await.unwrap();
}

#[tokio::test]
async fn invalid_phone_timestamp_cannot_poison_history() {
    let dir = tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let thread = Thread::Contact(contact());
    let mut sync = sample();
    sync.body = SyncMessage {
        content: Some(sync_message::Content::Sent(Sent {
            timestamp: Some(i64::MAX as u64),
            message: Some(DataMessage {
                body: Some("invalid time".into()),
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
    .into();
    assert!(store.save_message(&thread, sync).await.is_err());
    assert_eq!(store.messages(&thread, ..).await.unwrap().count(), 0);
    store.close().await.unwrap();
}

#[tokio::test]
async fn timer_before_contact_sync_guards_replies() {
    let dir = tempdir().unwrap();
    let mut store = fixture(dir.path()).await;
    let thread = Thread::Contact(contact());
    store.update_expire_timer(&thread, 30, 2).await.unwrap();
    store.close().await.unwrap();
    let mut store = fixture(dir.path()).await;
    assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((30, 2)));
    store.update_expire_timer(&thread, 0, 2).await.unwrap();
    assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((30, 2)));
    store.update_expire_timer(&thread, 0, 3).await.unwrap();
    assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((0, 3)));
    store.close().await.unwrap();
}

#[tokio::test]
async fn newer_group_revision_disables_cached_recipients() {
    let dir = tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let key = [4; 32];
    let mut message = sample();
    message.body = DataMessage {
        group_v2: Some(presage::proto::GroupContextV2 {
            master_key: Some(key.to_vec()),
            revision: Some(3),
            ..Default::default()
        }),
        ..Default::default()
    }
    .into();
    store
        .save_message(&Thread::Group(key), message)
        .await
        .unwrap();
    assert!(store.is_group_left(key).await.unwrap());
    store.close().await.unwrap();
}

#[tokio::test]
async fn only_author_can_delete_and_phone_sync_works() {
    let dir = tempdir().unwrap();
    let store = fixture(dir.path()).await;
    let thread = Thread::Group([5; 32]);
    store.save_message(&thread, sample()).await.unwrap();
    let delete = DataMessage {
        delete: Some(presage::proto::data_message::Delete {
            target_sent_timestamp: Some(1000),
        }),
        ..Default::default()
    };
    let mut event = sample();
    event.metadata.sender = ServiceId::Aci(Aci::from(Uuid::from_u128(456)));
    event.body = delete.clone().into();
    store.save_message(&thread, event).await.unwrap();
    assert!(store.message(&thread, 1000).await.unwrap().is_some());
    let mut sync = sample();
    sync.body = SyncMessage {
        content: Some(sync_message::Content::Sent(Sent {
            message: Some(delete),
            ..Default::default()
        })),
        ..Default::default()
    }
    .into();
    store.save_message(&thread, sync).await.unwrap();
    assert!(store.message(&thread, 1000).await.unwrap().is_none());
    store.close().await.unwrap();
}
