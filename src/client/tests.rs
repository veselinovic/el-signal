// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::*;

mod jobs_and_inbox {
    use super::network::next_timestamp;
    use super::*;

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
        let (id, result) = timeout(Duration::from_secs(1), jobs.pending.next())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (id, result.unwrap()),
            (Reply::Request(Some(2)), json!("sent"))
        );
        release.send(()).unwrap();
        assert_eq!(
            jobs.pending.next().await.unwrap().0,
            Reply::Request(Some(1))
        );
    }

    #[tokio::test]
    async fn queued_previews_cannot_exhaust_send_capacity() {
        let jobs = Jobs::default();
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
        assert!(futures::poll!(jobs.pending.next()).is_pending());
        release.send(()).unwrap();
        assert_eq!(
            jobs.pending.next().await.unwrap().0,
            Reply::Request(Some(1))
        );
        assert!(jobs.has_sends());
        assert_eq!(
            jobs.pending.next().await.unwrap().0,
            Reply::Request(Some(2))
        );
        assert!(!jobs.has_sends());
    }

    #[test]
    fn timestamps_are_unique_and_increasing() {
        let stamps: Vec<_> = (0..1000).map(|_| next_timestamp()).collect();
        assert!(stamps.windows(2).all(|w| w[0] < w[1]));
    }

    #[tokio::test]
    async fn receipts_survive_restarts_and_retry_until_given_up() {
        use crate::unread::{RECEIPT_ATTEMPTS, Unread};
        use presage::libsignal_service::prelude::Uuid;
        use presage::store::Store;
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
        use presage::{libsignal_service::prelude::Uuid, store::Store};
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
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
        use presage::libsignal_service::prelude::Uuid;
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
        assert_eq!(jobs.pending.next().await.unwrap().0, Reply::Request(None));
    }

    use presage::proto::{AttachmentPointer, DataMessage};

    #[tokio::test]
    async fn info_projects_local_records_and_rechecks_visibility() {
        use presage::{
            libsignal_service::{
                Profile,
                groups_v2::{AccessRequired, Role},
                prelude::{ProfileKey, Timer, Uuid},
            },
            model::{
                contacts::Contact,
                groups::{AccessControl, Group, Member, PendingMember, RequestingMember},
            },
            proto::{Verified, verified},
        };
        let dir = tempfile::tempdir().unwrap();
        let mut store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
                .await
                .unwrap();
        let msg = crate::tests::sample();
        let peer = msg.metadata.sender;
        let direct = Thread::Contact(peer);
        store.save_message(&direct, msg).await.unwrap();
        let profile_key = ProfileKey::create([33; 32]);
        store
            .save_contact(&Contact {
                uuid: peer.raw_uuid(),
                name: "Anna".into(),
                phone_number: "+41791234567".parse().ok(),
                verified: Verified {
                    state: Some(verified::State::Verified.into()),
                    identity_key: Some(vec![42; 32]),
                    ..Default::default()
                },
                profile_key: vec![33; 32],
                expire_timer: 3600,
                expire_timer_version: 4,
                inbox_position: 1,
                avatar: None,
            })
            .await
            .unwrap();
        store
            .save_profile(
                peer.raw_uuid(),
                profile_key,
                Profile {
                    about: Some("Hiking".into()),
                    about_emoji: Some("🌲".into()),
                    avatar: Some("private/path".into()),
                    ..Default::default()
                },
                chrono::Utc::now(),
            )
            .await
            .unwrap();
        let key = [5; 32];
        let group = Thread::Group(key);
        let member = Member {
            aci: me,
            role: Role::Administrator,
            profile_key,
            joined_at_revision: 1,
            label: None,
            label_emoji: None,
        };
        store
            .save_group(
                key,
                Group {
                    title: "Family".into(),
                    avatar: "private/path".into(),
                    description: Some("Family chat".into()),
                    revision: 7,
                    disappearing_messages_timer: Some(Timer { duration: 60 }),
                    access_control: Some(AccessControl {
                        attributes: AccessRequired::Administrator,
                        members: AccessRequired::Member,
                        member_label: AccessRequired::Member,
                        add_from_invite_link: AccessRequired::Unsatisfiable,
                    }),
                    members: vec![
                        member.clone(),
                        Member {
                            aci: peer.raw_uuid().into(),
                            role: Role::Default,
                            label: Some("Guide".into()),
                            ..member
                        },
                    ],
                    pending_members: vec![PendingMember {
                        uuid: Uuid::from_u128(789),
                        service_id_type: presage::model::ServiceIdType::PhoneNumberIdentity,
                        role: Role::Default,
                        added_by_aci: me,
                        timestamp: 1000,
                    }],
                    requesting_members: vec![RequestingMember {
                        aci: Uuid::from_u128(987).into(),
                        profile_key,
                        timestamp: 2000,
                    }],
                    invite_link_password: vec![99; 16],
                },
            )
            .await
            .unwrap();
        // A late group fetch must not undo a newer group edit.
        let mut stale = store.group(key).await.unwrap().unwrap();
        stale.revision -= 1;
        stale.title = "Previous title".into();
        stale.members.clear();
        store.save_group(key, stale).await.unwrap();
        assert_eq!(store.group(key).await.unwrap().unwrap().title, "Family");
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::new(),
            names: HashMap::new(),
        };
        inbox.refresh().await.unwrap();
        let contact = inbox.info(&id(&direct)).await.unwrap();
        assert_eq!(contact["phone"], "+41791234567");
        assert_eq!(contact["verification"], "Verified");
        assert_eq!(contact["about"], "Hiking");
        assert_eq!(contact["timer"], 3600);
        assert_eq!(contact["shared_groups"], json!(["Family"]));
        assert_eq!(inbox.unread.snapshot(&direct).await.unwrap().0, 1);
        let create = |members: Vec<String>| Command::CreateGroup {
            title: "Family".into(),
            description: None,
            avatar: None,
            members,
        };
        assert!(inbox.group_plan(create(vec![id(&direct)])).is_ok());
        for invalid in [
            vec![id(&direct), id(&direct)],
            vec![id(&group)],
            vec![me.service_id_string()],
            vec!["unknown".into()],
        ] {
            assert!(inbox.group_plan(create(invalid)).is_err());
        }
        let update = |chat| Command::UpdateGroup {
            chat,
            revision: 0,
            change: crate::protocol::GroupEdit::ClearAvatar,
        };
        assert!(inbox.group_plan(update(id(&direct))).is_err());
        assert!(inbox.group_plan(update(id(&group))).is_ok());
        let details = inbox.info(&id(&group)).await.unwrap();
        assert_eq!(details["members"][0]["person"]["name"], "You");
        assert_eq!(details["members"][0]["role"], "Administrator");
        assert_eq!(details["members"][1]["person"]["name"], "Anna");
        assert_eq!(details["members"][1]["label"], "Guide");
        assert_eq!(
            details["invited"][0]["person"]["id"],
            format!("PNI:{}", Uuid::from_u128(789))
        );
        assert_eq!(details["requests"][0]["ts"], 2000);
        assert_eq!(details["permissions"]["members"], "Member");
        assert_eq!(details["timer"], 60);
        for details in [contact, details] {
            let wire = details.to_string();
            for secret in [
                "profile_key",
                "identity_key",
                "master_key",
                "invite_link_password",
                "private/path",
            ] {
                assert!(!wire.contains(secret));
            }
        }
        inbox.store.mark_group_left(key).await.unwrap();
        assert!(inbox.info(&id(&group)).await.is_err());
        assert_eq!(
            inbox.info(&id(&direct)).await.unwrap()["shared_groups"],
            json!([])
        );
        inbox.store.set_blocked(&direct, true).await.unwrap();
        assert!(inbox.info(&id(&direct)).await.is_err());
        assert!(inbox.info("unknown").await.is_err());
        inbox.store.0.close().await.unwrap();
        unread.close().await.unwrap();
    }

    #[tokio::test]
    async fn refresh_drops_stale_chats_and_keeps_active_ones() {
        use presage::libsignal_service::prelude::Uuid;
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
                .await
                .unwrap();
        let msg = crate::tests::sample();
        let active = Thread::Contact(msg.metadata.sender);
        store.save_message(&active, msg).await.unwrap();
        unread.read(&active, i64::MAX).await.unwrap();
        let stale = Thread::Contact(ServiceId::Aci(Aci::from(Uuid::from_u128(999))));
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::from([(id(&active), active.clone()), (id(&stale), stale.clone())]),
            names: HashMap::from([(id(&active), "Anna".into()), (id(&stale), "Gone".into())]),
        };
        inbox.refresh().await.unwrap();
        assert!(inbox.threads.contains_key(&id(&active)));
        assert_eq!(inbox.name(&id(&active)), "Anna");
        assert!(!inbox.threads.contains_key(&id(&stale)));
        assert!(!inbox.names.contains_key(&id(&stale)));
        inbox.store.0.close().await.unwrap();
        unread.close().await.unwrap();
    }

    #[tokio::test]
    async fn automatic_refresh_warns_and_can_recover_after_a_failed_read() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(presage::libsignal_service::prelude::Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
                .await
                .unwrap();
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::new(),
            names: HashMap::new(),
        };
        assert_eq!(inbox.refresh_event().await["event"], "inbox");
        let previous = inbox.threads.clone();
        inbox.store.0.clone().close().await.unwrap();
        assert_eq!(inbox.refresh_event().await["event"], "warning");
        assert_eq!(inbox.threads, previous);
        inbox.store = crate::tests::fixture(dir.path()).await;
        assert_eq!(inbox.refresh_event().await["event"], "inbox");
        inbox.store.0.close().await.unwrap();
        unread.close().await.unwrap();
    }

    #[tokio::test]
    async fn attachment_search_keeps_original_preview_indices() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let mut msg = crate::tests::sample();
        let thread = Thread::Contact(msg.metadata.sender);
        let me = Aci::from(presage::libsignal_service::prelude::Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
                .await
                .unwrap();
        msg.body = DataMessage {
            attachments: ["application/pdf", "image/png", "audio/ogg; codecs=opus"]
                .into_iter()
                .map(|kind| AttachmentPointer {
                    content_type: Some(kind.into()),
                    size: Some(256),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        }
        .into();
        store.save_message(&thread, msg).await.unwrap();
        let inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::from([("abc".into(), thread)]),
            names: HashMap::new(),
        };
        let found = inbox.search("abc", "attachment".into()).await.unwrap();
        assert_eq!(found[0]["files"], 3);
        assert_eq!(found[0]["audio"], json!([2]));
        assert_eq!(found[0]["previews"], json!([1]));
        assert_eq!(found[0]["text"], "");
        inbox.store.0.close().await.unwrap();
        unread.close().await.unwrap();
    }
}

mod feedback_tests {
    use super::*;
    use presage::libsignal_service::prelude::Uuid;
    use presage::{
        proto::{
            DataMessage,
            data_message::{Quote, Reaction},
        },
        store::Store,
    };

    // Mirrors what Presage saves after we send a reaction: our ACI as sender,
    // the contact as destination, and the contact's message as the target.
    #[tokio::test]
    async fn own_sent_reaction_updates_and_replaces() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.sqlite");
        let mut store = crate::tests::fixture(dir.path()).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        store.1 = tx;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread = crate::unread::Unread::open(&path, "fixture", me)
            .await
            .unwrap();
        let msg = crate::tests::sample();
        let peer = msg.metadata.sender;
        let thread = Thread::Contact(peer);
        store.save_message(&thread, msg.clone()).await.unwrap();
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::from([(id(&thread), thread.clone())]),
            names: HashMap::new(),
        };
        for (ts, emoji) in [(2000u64, "❤️"), (3000, "👍")] {
            let mut sent = msg.clone();
            sent.metadata.sender = me.into();
            sent.metadata.destination = peer;
            sent.metadata.client_timestamp =
                chrono::DateTime::from_timestamp_millis(ts as i64).unwrap();
            sent.body = DataMessage {
                reaction: Some(Reaction {
                    emoji: Some(emoji.into()),
                    remove: Some(false),
                    target_author_aci: Some(peer.service_id_string()),
                    target_sent_timestamp: Some(1000),
                    ..Default::default()
                }),
                timestamp: Some(ts),
                ..Default::default()
            }
            .into();
            inbox.store.save_message(&thread, sent).await.unwrap();
            while let Ok(change) = rx.try_recv() {
                inbox.changed(change).await.unwrap();
            }
            let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
            assert_eq!(rows[0]["my_reaction"], emoji, "after sending {emoji}");
            assert_eq!(rows[0]["reactions"], json!([emoji]));
        }
        inbox.store.0.close().await.unwrap();
        unread.close().await.unwrap();
    }

    #[tokio::test]
    async fn feedback_is_scoped_persistent_and_does_not_create_messages() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.sqlite");
        let mut store = crate::tests::fixture(dir.path()).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        store.1 = tx;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread = crate::unread::Unread::open(&path, "fixture", me)
            .await
            .unwrap();
        let mut msg = crate::tests::sample();
        let peer = msg.metadata.sender;
        let thread = Thread::Contact(peer);
        store.save_message(&thread, msg.clone()).await.unwrap();
        msg.metadata.sender = me.into();
        msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
        msg.body = DataMessage {
            body: Some("reply".into()),
            quote: Some(Quote {
                id: Some(1000),
                author_aci: Some(peer.service_id_string()),
                text: Some("untrusted text".into()),
                ..Default::default()
            }),
            ..Default::default()
        }
        .into();
        store.save_message(&thread, msg.clone()).await.unwrap();
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::from([(id(&thread), thread.clone())]),
            names: HashMap::from([(peer.service_id_string(), "Anna".into())]),
        };
        let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
        assert_eq!(rows[0]["quote"]["text"], "first message");
        assert_eq!(rows[0]["quote"]["sender"], "Anna");
        assert_eq!(rows[0]["text"], "reply");
        let stored = inbox.store.message(&thread, 2000).await.unwrap().unwrap();
        assert!(
            matches!(stored.body,ContentBody::DataMessage(d) if d.quote.as_ref().unwrap().text.is_none())
        );
        let mut edit = msg.clone();
        edit.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2500).unwrap();
        edit.body = presage::proto::EditMessage {
            target_sent_timestamp: Some(2000),
            data_message: Some(DataMessage {
                body: Some("updated reply".into()),
                ..Default::default()
            }),
        }
        .into();
        inbox.store.save_message(&thread, edit).await.unwrap();
        let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
        assert_eq!(rows[0]["text"], "updated reply");
        assert_eq!(rows[0]["quote"]["text"], "first message");
        msg.metadata.sender = peer;
        for (ts, emoji, remove) in [
            (3000, "👍", false),
            (4000, "❤", false),
            (3500, "😂", false),
            (4000, "❤", false),
        ] {
            msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(ts).unwrap();
            msg.body = DataMessage {
                reaction: Some(Reaction {
                    emoji: Some(emoji.into()),
                    remove: Some(remove),
                    target_author_aci: Some(ServiceId::Aci(me).service_id_string()),
                    target_sent_timestamp: Some(2000),
                    ..Default::default()
                }),
                ..Default::default()
            }
            .into();
            inbox
                .store
                .save_message(&thread, msg.clone())
                .await
                .unwrap();
        }
        while let Ok(change) = rx.try_recv() {
            inbox.changed(change).await.unwrap();
        }
        let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
        assert_eq!(rows.len(), 2);
        for ts in [3000, 3500, 4000] {
            assert!(inbox.store.message(&thread, ts).await.unwrap().is_none());
        }
        assert_eq!(rows[0]["reactions"], json!(["❤"]));
        assert_eq!(inbox.unread.snapshot(&thread).await.unwrap().0, 1);
        inbox
            .receipt(ServiceId::Aci(Aci::from(Uuid::from_u128(789))), 2000, true)
            .await
            .unwrap();
        let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
        assert_eq!(rows[0]["read"], 0);
        inbox.receipt(peer, 2000, true).await.unwrap();
        inbox.receipt(peer, 2000, false).await.unwrap();
        let Inbox {
            store,
            threads,
            names,
            ..
        } = inbox;
        unread.close().await.unwrap();
        let mut reopened = crate::unread::Unread::open(&path, "fixture", me)
            .await
            .unwrap();
        let mut inbox = Inbox {
            unread: &mut reopened,
            store,
            threads,
            names,
            me,
        };
        let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
        assert_eq!(rows[0]["read"], 1);
        assert_eq!(rows[0]["delivered"], 1);
        assert_eq!(rows[0]["reactions"], json!(["❤"]));
        msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(5000).unwrap();
        if let ContentBody::DataMessage(ref mut d) = msg.body {
            d.reaction.as_mut().unwrap().remove = Some(true);
        }
        inbox.store.save_message(&thread, msg).await.unwrap();
        while let Ok(change) = rx.try_recv() {
            inbox.changed(change).await.unwrap();
        }
        inbox.store.delete_message(&thread, 1000).await.unwrap();
        let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
        assert_eq!(rows[0]["reactions"], json!([]));
        assert!(rows[0]["quote"]["text"].is_null());
        inbox.store.close().await.unwrap();
        reopened.close().await.unwrap();
    }
}

mod lifecycle_tests {
    use super::*;
    use presage::libsignal_service::prelude::Uuid;
    use presage::proto::{DataMessage, EditMessage, data_message::Delete};
    use presage::store::Store;

    #[tokio::test]
    async fn group_visibility_after_refresh() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = crate::tests::fixture(dir.path()).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        store.1 = tx;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
                .await
                .unwrap();
        let key = [4; 32];
        let t = Thread::Group(key);
        let mut msg = crate::tests::sample();
        msg.body = DataMessage {
            body: Some("pending revision".to_owned()),
            group_v2: Some(presage::proto::GroupContextV2 {
                master_key: Some(key.to_vec()),
                revision: Some(2),
                ..Default::default()
            }),
            ..Default::default()
        }
        .into();
        store.reconcile(&msg).await.unwrap();
        assert!(store.is_group_left(key).await.unwrap());
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::new(),
            names: HashMap::new(),
        };
        inbox.refresh().await.unwrap();
        assert!(!inbox.threads.contains_key(&id(&t)));
        inbox.changed(rx.try_recv().unwrap()).await.unwrap();
        assert!(
            !inbox.threads.contains_key(&id(&t)),
            "group reappeared on change"
        );
    }

    fn edit_at(ts: i64, body: &str) -> Content {
        let mut msg = crate::tests::sample();
        msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(ts).unwrap();
        msg.body = EditMessage {
            target_sent_timestamp: Some(1000),
            data_message: Some(DataMessage {
                body: Some(body.into()),
                timestamp: Some(ts as u64),
                ..Default::default()
            }),
        }
        .into();
        msg
    }

    #[tokio::test]
    async fn early_edits_wait_for_the_exact_original_and_survive_restart() {
        let dir = tempfile::tempdir().unwrap();
        let thread = Thread::Group([5; 32]);
        let mut store = crate::tests::fixture(dir.path()).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        store.1 = tx;
        for (ts, text) in [(3000, "newest"), (2000, "old"), (3000, "duplicate")] {
            store
                .save_message(&thread, edit_at(ts, text))
                .await
                .unwrap();
        }
        assert!(rx.try_recv().is_err());
        assert!(store.message(&thread, 1000).await.unwrap().is_none());
        store.close().await.unwrap();

        let store = crate::tests::fixture(dir.path()).await;
        let mut unread = crate::unread::Unread::open(
            &dir.path().join("device.sqlite"),
            "fixture",
            Aci::from(Uuid::from_u128(456)),
        )
        .await
        .unwrap();
        let mut original = crate::tests::sample();
        let author = original.metadata.sender;
        let mut other = original.clone();
        other.metadata.sender = Aci::from(Uuid::from_u128(777)).into();
        store.save_message(&thread, other).await.unwrap();
        let row = store.message(&thread, 1000).await.unwrap().unwrap();
        assert!(matches!(row.body, ContentBody::DataMessage(d) if d.body()=="first message"));
        let ContentBody::DataMessage(data) = &mut original.body else {
            unreachable!()
        };
        data.quote = Some(presage::proto::data_message::Quote {
            id: Some(500),
            author_aci: Some(author.service_id_string()),
            ..Default::default()
        });
        store.save_message(&thread, original.clone()).await.unwrap();
        store
            .save_message(&thread, edit_at(2500, "late"))
            .await
            .unwrap();
        store.save_message(&thread, original).await.unwrap();
        let row = store
            .lookup_message(&thread, 1000, Some(author))
            .await
            .unwrap()
            .unwrap();
        let ContentBody::DataMessage(data) = row.body else {
            panic!()
        };
        assert_eq!(data.body(), "newest");
        assert_eq!(data.timestamp, Some(1000));
        assert_eq!(data.quote.unwrap().id, Some(500));
        assert_eq!(unread.snapshot(&thread).await.unwrap().0, 2);
    }

    #[tokio::test]
    async fn synced_edit_without_sent_time_uses_inner_message_time() {
        use presage::proto::{SyncMessage, sync_message};
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let original = crate::tests::sample();
        let thread = Thread::Contact(original.metadata.sender);
        store.save_message(&thread, original).await.unwrap();
        store
            .save_message(&thread, edit_at(3000, "latest"))
            .await
            .unwrap();
        let mut sync = edit_at(4000, "relay");
        let ContentBody::EditMessage(older) = edit_at(2000, "older").body else {
            unreachable!()
        };
        sync.body = SyncMessage {
            content: Some(sync_message::Content::Sent(sync_message::Sent {
                edit_message: Some(older),
                ..Default::default()
            })),
            ..Default::default()
        }
        .into();
        store.save_message(&thread, sync).await.unwrap();
        let saved = store.message(&thread, 1000).await.unwrap().unwrap();
        assert!(matches!(saved.body, ContentBody::DataMessage(d) if d.body() == "latest"));
    }

    #[tokio::test]
    async fn sync_reactions_use_sent_time_instead_of_delivery_time() {
        use presage::proto::{SyncMessage, data_message::Reaction, sync_message};
        let dir = tempfile::tempdir().unwrap();
        let mut store = crate::tests::fixture(dir.path()).await;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        store.1 = tx;
        let mut msg = crate::tests::sample();
        let thread = Thread::Contact(msg.metadata.sender);
        msg.body = SyncMessage {
            content: Some(sync_message::Content::Sent(sync_message::Sent {
                timestamp: Some(750),
                message: Some(DataMessage {
                    reaction: Some(Reaction {
                        target_sent_timestamp: Some(500),
                        target_author_aci: Some(msg.metadata.sender.service_id_string()),
                        emoji: Some("👍".into()),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            })),
            ..Default::default()
        }
        .into();
        store.save_message(&thread, msg).await.unwrap();
        assert!(matches!(
            rx.try_recv().unwrap(),
            Change::Reaction { timestamp: 750, .. }
        ));
    }

    #[tokio::test]
    async fn older_edit_after_newer() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let msg = crate::tests::sample();
        let t = Thread::Contact(msg.metadata.sender);
        store.reconcile(&msg).await.unwrap();
        for (ts, body) in [(3000, "newest"), (2000, "older")] {
            store.reconcile(&edit_at(ts, body)).await.unwrap();
        }
        let row = store.message(&t, 1000).await.unwrap().unwrap();
        let ContentBody::DataMessage(data) = row.body else {
            panic!()
        };
        assert_eq!(data.body(), "newest");
    }

    #[tokio::test]
    async fn hidden_group_keeps_its_last_known_timer() {
        use presage::{libsignal_service::prelude::Timer, model::groups::Group};
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let key = [7; 32];
        let thread = Thread::Group(key);
        store
            .save_group(
                key,
                Group {
                    title: "Timed".into(),
                    avatar: String::new(),
                    disappearing_messages_timer: Some(Timer { duration: 60 }),
                    access_control: None,
                    revision: 1,
                    members: vec![],
                    pending_members: vec![],
                    requesting_members: vec![],
                    invite_link_password: vec![],
                    description: None,
                },
            )
            .await
            .unwrap();
        store.mark_group_left(key).await.unwrap();
        assert!(store.group(key).await.unwrap().is_none());
        assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((60, 1)));
    }

    #[tokio::test]
    async fn timed_message_records_the_chat_timer_and_is_kept() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let mut msg = crate::tests::sample();
        let thread = Thread::Contact(msg.metadata.sender);
        msg.body = DataMessage {
            expire_timer: Some(60),
            expire_timer_version: Some(5),
            body: Some("timed".into()),
            ..Default::default()
        }
        .into();
        store.save_message(&thread, msg).await.unwrap();
        assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((60, 5)));
        store.close().await.unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        assert!(store.message(&thread, 1000).await.unwrap().is_some());
        assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((60, 5)));
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn timed_delete_then_replay() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let mut msg = crate::tests::sample();
        let t = Thread::Contact(msg.metadata.sender);
        store.reconcile(&msg).await.unwrap();
        msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
        msg.body = DataMessage {
            expire_timer: Some(60),
            delete: Some(Delete {
                target_sent_timestamp: Some(1000),
            }),
            ..Default::default()
        }
        .into();
        store.reconcile(&msg).await.unwrap();
        assert!(store.message(&t, 1000).await.unwrap().is_none());
        store.close().await.unwrap();
        let mut store = crate::tests::fixture(dir.path()).await;
        assert_eq!(store.expire_timer(&t).await.unwrap(), Some((60, 1)));
        store.update_expire_timer(&t, 0, 2).await.unwrap();
        store.reconcile(&crate::tests::sample()).await.unwrap();
        assert!(
            store.message(&t, 1000).await.unwrap().is_none(),
            "deleted message returned"
        );
    }

    #[tokio::test]
    async fn contact_writes_preserve_timer() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = crate::tests::fixture(dir.path()).await;
        let user = crate::tests::sample().metadata.sender;
        let thread = Thread::Contact(user);
        store.update_expire_timer(&thread, 60, 3).await.unwrap();
        let mut contact = store.contact_by_id(&user).await.unwrap().unwrap();
        contact.expire_timer = 0;
        contact.name = "profile update".into();
        for version in [1, 4] {
            contact.expire_timer_version = version;
            store.save_contact(&contact).await.unwrap();
            assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((60, 3)));
        }
        store.update_expire_timer(&thread, 0, 4).await.unwrap();
        assert_eq!(store.expire_timer(&thread).await.unwrap(), Some((0, 4)));
    }

    #[tokio::test]
    async fn same_millisecond_group() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
                .await
                .unwrap();
        let mut msg = crate::tests::sample();
        let first = msg.metadata.sender;
        let t = Thread::Group([3; 32]);
        store.save_message(&t, msg.clone()).await.unwrap();
        msg.metadata.sender = Aci::from(Uuid::from_u128(222)).into();
        msg.body = DataMessage {
            body: Some("message from another member".into()),
            ..Default::default()
        }
        .into();
        store.save_message(&t, msg).await.unwrap();
        assert_eq!(store.messages(&t, ..).await.unwrap().count(), 2);
        // Presage looks up the timestamp alone before handing us the
        // authenticated deletion. It must see neither an error nor a target.
        assert!(store.message(&t, 1000).await.unwrap().is_none());
        assert_eq!(unread.snapshot(&t).await.unwrap().0, 2);
        unread
            .reaction(&t, 1000, first, me.into(), 2000, Some("👍".into()))
            .await
            .unwrap();
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::from([(id(&t), t.clone())]),
            names: HashMap::new(),
        };
        let page = inbox.history(&id(&t), None, 1).await.unwrap();
        assert_eq!(page.len(), 2);
        assert_eq!(page[0]["reactions"], json!([]));
        assert_eq!(page[1]["reactions"], json!(["👍"]));
        assert!(
            inbox
                .history(&id(&t), Some(1000), 1)
                .await
                .unwrap()
                .is_empty()
        );
        let mut delete = crate::tests::sample();
        delete.body = DataMessage {
            delete: Some(Delete {
                target_sent_timestamp: Some(1000),
            }),
            ..Default::default()
        }
        .into();
        inbox.store.save_message(&t, delete).await.unwrap();
        assert_eq!(inbox.unread.snapshot(&t).await.unwrap().0, 1);
        assert!(
            inbox
                .store
                .lookup_message(&t, 1000, Some(first))
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(inbox.store.messages(&t, ..).await.unwrap().count(), 1);
    }

    fn phone_delete(
        author: ServiceId,
        conversation: presage::proto::conversation_identifier::Identifier,
    ) -> Content {
        use presage::proto::{
            AddressableMessage, ConversationIdentifier, SyncMessage,
            addressable_message::Author,
            sync_message::{self, DeleteForMe, delete_for_me::MessageDeletes},
        };
        let mut msg = crate::tests::sample();
        msg.body = SyncMessage {
            content: Some(sync_message::Content::DeleteForMe(DeleteForMe {
                message_deletes: vec![MessageDeletes {
                    conversation: Some(ConversationIdentifier {
                        identifier: Some(conversation),
                    }),
                    messages: vec![AddressableMessage {
                        author: Some(Author::AuthorServiceIdBinary(author.service_id_binary())),
                        sent_timestamp: Some(1000),
                    }],
                }],
                ..Default::default()
            })),
            ..Default::default()
        }
        .into();
        msg
    }

    #[tokio::test]
    async fn phone_deletion_before_arrival_survives_restart_and_spares_other_chats() {
        use presage::proto::conversation_identifier::Identifier;
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let msg = crate::tests::sample();
        let author = msg.metadata.sender;
        let peer = ServiceId::Aci(Uuid::from_u128(456).into());
        let other = Thread::Group([9; 32]);
        store.save_message(&other, msg.clone()).await.unwrap();
        let delete = phone_delete(
            author,
            Identifier::ThreadServiceIdBinary(peer.service_id_binary()),
        );
        store.reconcile(&delete).await.unwrap();
        store.close().await.unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let direct = Thread::Contact(peer);
        store.save_message(&direct, msg).await.unwrap();
        assert!(store.message(&direct, 1000).await.unwrap().is_none());
        assert!(store.message(&other, 1000).await.unwrap().is_some());
    }

    #[tokio::test]
    async fn phone_deletion_uses_group_identifier_and_author() {
        use presage::{
            libsignal_service::zkgroup::groups::{GroupMasterKey, GroupSecretParams},
            proto::conversation_identifier::Identifier,
        };
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let first = Thread::Group([3; 32]);
        let second = Thread::Group([4; 32]);
        let mut msg = crate::tests::sample();
        let author = msg.metadata.sender;
        store.save_message(&first, msg.clone()).await.unwrap();
        store.save_message(&second, msg.clone()).await.unwrap();
        assert!(
            store
                .thread_for_sender_and_timestamp(&author, 1000)
                .await
                .unwrap()
                .is_none()
        );

        let other = ServiceId::Aci(Uuid::from_u128(234).into());
        msg.metadata.sender = other;
        store.save_message(&first, msg.clone()).await.unwrap();
        // The early Presage callback must not delete any row by timestamp.
        crate::store::track_save(async {
            assert!(
                store
                    .thread_for_sender_and_timestamp(&other, 1000)
                    .await
                    .unwrap()
                    .is_none()
            );
        })
        .await;
        // Now the author and timestamp alone match two different groups.
        store.save_message(&second, msg.clone()).await.unwrap();
        let group = GroupSecretParams::derive_from_master_key(GroupMasterKey::new([3; 32]));
        let delete = phone_delete(
            other,
            Identifier::ThreadGroupId(group.get_group_identifier().to_vec()),
        );
        assert!(store.reconcile(&delete).await.unwrap().is_none());
        store.save_message(&first, msg).await.unwrap();
        let remaining = store.message(&first, 1000).await.unwrap().unwrap();
        assert_eq!(remaining.metadata.sender, author);
        assert!(store.reconcile(&delete).await.unwrap().is_none());
        assert!(
            store
                .lookup_message(&second, 1000, Some(other))
                .await
                .unwrap()
                .is_some()
        );
        store.close().await.unwrap();
    }

    #[tokio::test]
    async fn literal_path() {
        let dir = tempfile::tempdir().unwrap();
        let location = dir.path().join("signal%20data");
        let other = dir.path().join("signal data");
        std::fs::create_dir(&other).unwrap();
        let _lock = crate::lock(&location).unwrap();
        let store = crate::tests::fixture(&location).await;
        store.close().await.unwrap();
        assert!(
            location.join("device.sqlite").exists(),
            "database in other directory: {}",
            other.join("device.sqlite").exists()
        );
    }

    #[tokio::test]
    async fn read_chat_after_cold_start() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread =
            crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
                .await
                .unwrap();
        let msg = crate::tests::sample();
        let thread = Thread::Contact(msg.metadata.sender);
        store.save_message(&thread, msg).await.unwrap();
        unread.read(&thread, i64::MAX).await.unwrap();
        assert!(
            unread
                .latest_messages()
                .await
                .unwrap()
                .get(&thread)
                .unwrap()
                .is_some()
        );
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::new(),
            names: HashMap::new(),
        };
        inbox.refresh().await.unwrap();
        assert!(inbox.threads.contains_key(&id(&thread)));
    }
}

mod expiry_client_tests {
    use super::network::{lost_timer, phone_reads, read_sync};
    use super::*;
    use crate::unread::{RECEIPT_ATTEMPTS, Unread};
    use presage::{libsignal_service::prelude::Uuid, proto::DataMessage, store::Store};

    fn timed(ts: i64) -> Content {
        let mut msg = crate::tests::sample();
        msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(ts).unwrap();
        msg.body = DataMessage {
            body: Some("timed".into()),
            expire_timer: Some(60),
            ..Default::default()
        }
        .into();
        msg
    }

    #[test]
    fn long_waits_are_cut_short_to_survive_system_sleep() {
        assert_eq!(nap(None, 1000), None);
        assert_eq!(nap(Some(1500), 1000), Some(Duration::from_millis(500)));
        assert_eq!(nap(Some(900_000), 1000), Some(Duration::from_secs(30)));
        assert_eq!(nap(Some(10), 1000), Some(Duration::ZERO));
    }

    #[test]
    fn a_message_sent_without_the_chat_timer_is_noticed() {
        let plain = crate::tests::sample().body;
        assert!(lost_timer(60, &plain));
        assert!(!lost_timer(0, &plain));
        assert!(!lost_timer(60, &timed(1000).body));
        // Only text and attachments stay visible to the recipient.
        let reaction = DataMessage {
            reaction: Some(Default::default()),
            ..Default::default()
        };
        assert!(!lost_timer(60, &reaction.into()));
    }

    #[test]
    fn read_syncs_round_trip() {
        let author = Aci::from(Uuid::from_u128(123));
        let mut msg = crate::tests::sample();
        assert!(phone_reads(&msg).is_empty());
        msg.body = read_sync(&[(author, 1000), (author, 2000)]);
        assert_eq!(phone_reads(&msg), vec![(author, 1000), (author, 2000)]);
    }

    #[tokio::test]
    async fn timed_rows_carry_their_countdown_until_they_expire() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread = Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
            .await
            .unwrap();
        let msg = timed(1000);
        let author = msg.metadata.sender;
        let thread = Thread::Contact(author);
        let key = id(&thread);
        store.save_message(&thread, msg).await.unwrap();
        let mut inbox = Inbox {
            unread: &mut unread,
            me,
            store,
            threads: HashMap::new(),
            names: HashMap::new(),
        };
        let chats = inbox.refresh().await.unwrap();
        let chat = chats
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["chat"] == key.as_str())
            .unwrap();
        assert_eq!(chat["timer"], 60);
        let rows = inbox.history(&key, None, 50).await.unwrap();
        assert_eq!(rows[0]["expire_secs"], 60);
        assert!(rows[0].get("expires_at").is_none());

        let changed = inbox
            .unread
            .phone_read(author_aci(author), 1000, 5000)
            .await;
        assert_eq!(changed.unwrap(), vec![thread.clone()]);
        let event = inbox.timer_event(&thread, 1000, author).await.unwrap();
        assert_eq!(event.unwrap()["expires_at"], 65_000);
        let rows = inbox.history(&key, None, 50).await.unwrap();
        assert_eq!(rows[0]["expires_at"], 65_000);

        assert_eq!(inbox.expire(64_000).await.unwrap(), Some(65_000));
        assert_eq!(inbox.history(&key, None, 50).await.unwrap().len(), 1);
        assert_eq!(inbox.expire(65_000).await.unwrap(), None);
        assert!(inbox.history(&key, None, 50).await.unwrap().is_empty());
        assert!(inbox.last(&key).await.unwrap().is_none());
        assert_eq!(inbox.unread.snapshot(&thread).await.unwrap().0, 0);
        let gone = inbox.timer_event(&thread, 1000, author).await.unwrap();
        assert!(gone.is_none());
        inbox.store.0.close().await.unwrap();
        unread.close().await.unwrap();
    }

    fn author_aci(author: ServiceId) -> Aci {
        let ServiceId::Aci(aci) = author else {
            panic!("expected an ACI");
        };
        aci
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
}

#[tokio::test]
async fn poll_history_tracks_latest_ballot_and_creator_close() {
    use presage::{
        libsignal_service::prelude::Uuid,
        proto::{
            DataMessage,
            data_message::{PollCreate, PollTerminate, PollVote},
        },
    };
    let dir = tempfile::tempdir().unwrap();
    let store = crate::tests::fixture(dir.path()).await;
    let me = Aci::from(Uuid::from_u128(456));
    let mut unread = crate::unread::Unread::open(&dir.path().join("device.sqlite"), "fixture", me)
        .await
        .unwrap();
    let thread = Thread::Group([7; 32]);
    let mut inbox = Inbox {
        unread: &mut unread,
        me,
        store,
        threads: HashMap::from([(id(&thread), thread.clone())]),
        names: HashMap::new(),
    };
    let mut msg = crate::tests::sample();
    let creator = msg.metadata.sender;
    msg.body = DataMessage {
        poll_create: Some(PollCreate {
            question: Some("When?".into()),
            options: vec!["Now".into(), "Later".into()],
            allow_multiple: Some(false),
        }),
        ..Default::default()
    }
    .into();
    inbox
        .store
        .save_message(&thread, msg.clone())
        .await
        .unwrap();
    let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["text"], "When?");
    let end = DataMessage {
        poll_terminate: Some(PollTerminate {
            target_sent_timestamp: Some(1000),
        }),
        ..Default::default()
    };
    msg.metadata.sender = me.into();
    msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
    msg.body = end.clone().into();
    inbox
        .store
        .save_message(&thread, msg.clone())
        .await
        .unwrap();
    for (version, choices) in [
        (2, vec![1]),
        (1, vec![0]),
        (3, vec![0, 1]),
        (4, vec![5]),
        (5, vec![]),
        (6, vec![0]),
        (7, vec![1]),
    ] {
        if version == 7 {
            msg.metadata.sender = creator;
            msg.body = end.clone().into();
            inbox
                .store
                .save_message(&thread, msg.clone())
                .await
                .unwrap();
            msg.metadata.sender = me.into();
        }
        msg.body = DataMessage {
            poll_vote: Some(PollVote {
                target_sent_timestamp: Some(1000),
                target_author_aci_binary: Some(creator.service_id_binary()),
                vote_count: Some(version),
                option_indexes: choices,
            }),
            ..Default::default()
        }
        .into();
        inbox
            .store
            .save_message(&thread, msg.clone())
            .await
            .unwrap();
        let rows = inbox.history(&id(&thread), None, 50).await.unwrap();
        assert_eq!(rows.len(), 1);
        let poll = &rows[0]["poll"];
        assert_eq!(poll["closed"], version == 7);
        assert_eq!(
            poll["counts"],
            match version {
                5 => json!([0, 0]),
                6 | 7 => json!([1, 0]),
                _ => json!([0, 1]),
            }
        );
        assert_eq!(
            poll["mine"],
            match version {
                5 => json!([]),
                6 | 7 => json!([0]),
                _ => json!([1]),
            }
        );
    }
    inbox.store.0.close().await.unwrap();
    unread.close().await.unwrap();
}

#[test]
fn retry_deadlines_are_independent() {
    use tokio::time::Instant;
    let mut retry = RetrySchedule::default();
    let peer = RetryKey::Peer(crate::tests::sample().metadata.sender);
    let sync = RetryKey::ReadSync;
    let now = Instant::now();
    for (failed, other) in [(peer, sync), (sync, peer)] {
        retry.failed(failed, now);
        retry.clear(other);
        assert!(retry.ready(other, now));
        assert!(!retry.ready(failed, now + Duration::from_secs(4)));
        let mut at = now + Duration::from_secs(5);
        assert!(retry.ready(failed, at));
        for seconds in [10, 20, 40, 80, 160, 320, 600, 600] {
            retry.failed(failed, at);
            at += Duration::from_secs(seconds);
            assert_eq!(retry.deadline(failed), Some(at));
        }
        retry.clear(failed);
    }
}

#[test]
fn retry_wakeup_skips_inactive_work() {
    let now = tokio::time::Instant::now();
    let mut retry = RetrySchedule::default();
    let peer = RetryKey::Peer(crate::tests::sample().metadata.sender);
    retry.failed(peer, now);
    retry.failed(RetryKey::ReadSync, now + Duration::from_secs(1));
    retry.retain_peers(&[]);
    retry.scan = None;
    assert_eq!(retry.deadline(peer), None);
    assert!(!retry.ready(RetryKey::ReadSync, now));
    assert_eq!(retry.scan, Some(now + Duration::from_secs(6)));
    retry.in_flight.insert(RetryKey::ReadSync);
    retry.scan = None;
    assert!(!retry.ready(RetryKey::ReadSync, now));
    assert_eq!(retry.scan, None);
    retry.rescan_later(now);
    assert_eq!(retry.scan, Some(now + Duration::from_secs(5)));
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
