// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Signal transport and online-only operations.
use super::{Device, STORAGE};
use crate::{Command, Result, emit, protocol::Event, store::Change};
use futures::StreamExt;
use presage::{
    libsignal_service::{
        content::{Content, ContentBody},
        prelude::ServiceError,
        protocol::{Aci, ServiceId},
    },
    model::messages::Received,
    proto::{SyncMessage, receipt_message, sync_message, typing_message},
    store::{ContentsStore, Thread},
};
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::{sleep, timeout};

fn status(state: &'static str) {
    emit(Event::Status { state });
}

pub(super) fn phone_reads(content: &Content) -> Vec<(Aci, u64)> {
    let ContentBody::SynchronizeMessage(sync) = &content.body else {
        return vec![];
    };
    sync.read
        .iter()
        .filter_map(|read| Some((read.parse_sender_aci()?, read.timestamp?)))
        .collect()
}

pub(super) fn read_sync(reads: &[(Aci, u64)]) -> ContentBody {
    SyncMessage {
        read: reads
            .iter()
            .map(|(author, ts)| sync_message::Read {
                sender_aci: Some(author.service_id_string()),
                sender_aci_binary: Some(author.service_id_binary()),
                timestamp: Some(*ts),
            })
            .collect(),
        ..SyncMessage::with_padding(&mut rand::rng())
    }
    .into()
}

fn activity(manager: &Device, content: Content) {
    let chat = content.metadata.sender.service_id_string();
    // The receive loop has already checked that syncs come from our devices.
    for (author, timestamp) in phone_reads(&content) {
        let _ = manager.store().1.send(Change::PhoneRead {
            author,
            timestamp,
            at: content.metadata.client_timestamp.timestamp_millis(),
        });
    }
    match content.body {
        ContentBody::TypingMessage(t)
            if t.group_id.is_none() && manager.settings().typing_indicators =>
        {
            emit(Event::Typing {
                chat,
                active: t.action() == typing_message::Action::Started,
            });
        }
        ContentBody::ReceiptMessage(r) => {
            let read = match r
                .r#type
                .and_then(|v| receipt_message::Type::try_from(v).ok())
            {
                Some(receipt_message::Type::Delivery) => false,
                Some(receipt_message::Type::Read) if manager.settings().read_receipts => true,
                _ => return,
            };
            let _ = manager.store().1.send(Change::Receipt {
                actor: content.metadata.sender,
                timestamps: r.timestamp,
                read,
            });
        }
        _ => {}
    }
}

// Keep the receive stream polled during sends and downloads. Conversely,
// reading local history doesn't have to wait for the network to come back.
pub(super) async fn receive(
    mut receiver: Device,
    online: tokio::sync::watch::Sender<bool>,
) -> Result<bool> {
    let mut wait = 1;
    loop {
        status("Syncing");
        let settings = receiver.clone();
        match timeout(
            Duration::from_secs(45),
            receiver.receive_messages_with_long_text(crate::attachments::long_text),
        )
        .await
        {
            Ok(Ok(stream)) => {
                futures::pin_mut!(stream);
                while let (Some(event), saved) = crate::store::track_save(stream.next()).await {
                    match event {
                        Received::QueueEmpty => {
                            wait = 1;
                            online.send_replace(true);
                            status("Connected");
                        }
                        Received::DecryptionError(_) => emit(Event::Warning {
                            message: "Decryption failed. Check safety numbers on your phone",
                        }),
                        Received::Content(content) => {
                            // Only our own linked devices may request local deletions.
                            if matches!(&content.body, ContentBody::SynchronizeMessage(_))
                                && content.metadata.sender
                                    != ServiceId::Aci(
                                        settings.registration_data().service_ids.aci(),
                                    )
                            {
                                continue;
                            }
                            if !saved.matches(&content)
                                && let Some(warning) = settings.store().reconcile(&content).await?
                            {
                                emit(Event::Warning { message: warning });
                            }
                            activity(&settings, *content);
                        }
                    }
                }
            }
            Ok(Err(
                presage::Error::RelinkNecessary
                | presage::Error::ServiceError(ServiceError::Unauthorized),
            )) => return Err("Device authorization lost. Check linked devices on the phone"),
            _ => {}
        }
        online.send_replace(false);
        status("Reconnecting");
        sleep(Duration::from_secs(wait)).await;
        wait = (wait * 2).min(60);
    }
}

// Signal identifies a message by its sender and millisecond timestamp.
// Never hand out the same timestamp twice, even for back-to-back sends.
pub(super) fn next_timestamp() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static LAST: AtomicU64 = AtomicU64::new(0);
    let now = chrono::Utc::now().timestamp_millis() as u64;
    let previous = LAST
        .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |last| {
            Some(now.max(last + 1))
        })
        .unwrap();
    now.max(previous + 1)
}

pub(super) fn lost_timer(timer: u32, sent: &ContentBody) -> bool {
    matches!(sent, ContentBody::DataMessage(data)
        if timer > 0 && data.expire_timer() == 0
            && data.reaction.is_none() && data.delete.is_none()
            && data.poll_vote.is_none() && data.poll_terminate.is_none())
}

async fn send(
    manager: &mut Device,
    thread: &Thread,
    text: String,
    action: Option<crate::outgoing::Action>,
) -> Result<Value> {
    let store = manager.store().clone();
    let me = manager.registration_data().service_ids.aci();
    if store.is_blocked(thread).await.map_err(|_| STORAGE)? {
        return Err("Blocked conversation");
    }
    if let Thread::Group(key) = thread
        && (store.is_group_left(*key).await.map_err(|_| STORAGE)?
            || !store
                .group(*key)
                .await
                .map_err(|_| STORAGE)?
                .is_some_and(|g| g.is_member(&me)))
    {
        return Err("No longer a group member");
    }
    let ts = next_timestamp();
    let body = timeout(
        Duration::from_secs(90),
        crate::outgoing::compose(manager, thread, ts, text, action),
    )
    .await
    .map_err(|_| "Message preparation timed out")??;
    // Uploading an attachment can take long enough for membership or
    // blocking to change while the receiver is running.
    if store.is_blocked(thread).await.map_err(|_| STORAGE)? {
        return Err("Conversation settings changed. Check the phone before sending");
    }
    if let Thread::Group(key) = thread
        && !store
            .group(*key)
            .await
            .map_err(|_| STORAGE)?
            .is_some_and(|g| g.is_member(&me))
    {
        return Err("Group membership cannot be verified");
    }
    // Presage adds the chat's timer itself. Setting it here would count as
    // changing the timer. The patched sender also propagates timer read errors.
    let timer = store
        .expire_timer(thread)
        .await
        .map_err(|_| STORAGE)?
        .map_or(0, |(secs, _)| secs);
    let send = async {
        match thread {
            Thread::Contact(user) => manager.send_message(*user, body, ts).await,
            Thread::Group(key) => manager.send_message_to_group(key, body, ts).await,
        }
    };
    let sent = timeout(Duration::from_secs(60), send)
        .await
        .map_err(|_| "Send timed out. Check the phone before retrying")?
        .map_err(|_| {
            "Send failed or partially delivered. Check connectivity and safety numbers \
             on your phone before retrying"
        })?;
    if lost_timer(timer, &sent.body) {
        emit(Event::Warning {
            message: "Message was sent without the disappearing timer. Delete it if necessary",
        });
    }
    if matches!(&sent.body,ContentBody::DataMessage(d) if d.delete.is_some()) {
        store
            .save_message(thread, sent)
            .await
            .map_err(|_| STORAGE)?;
    }
    Ok(json!({"ts":ts}))
}

pub(super) async fn network(
    manager: &mut Device,
    thread: &Thread,
    command: Command,
) -> Result<Value> {
    match command {
        Command::Send { text, action, .. } => send(manager, thread, text, action).await,
        Command::Avatar { .. } | Command::OpenAvatar { .. } => {
            let original = matches!(command, Command::OpenAvatar { .. });
            let image = timeout(
                Duration::from_secs(10),
                avatar(manager, thread.clone(), original),
            )
            .await
            .ok()
            .flatten();
            Ok(json!(image))
        }
        Command::OpenImage { ts, index, .. } => timeout(
            Duration::from_secs(90),
            crate::outgoing::image_attachment(manager, thread, ts, index, true, false),
        )
        .await
        .map_err(|_| "Original image download timed out")?
        .map(Value::String),
        Command::Preview {
            ts,
            index,
            animate,
            ffmpeg,
            ..
        } => timeout(
            Duration::from_secs(30),
            crate::outgoing::preview(manager, thread, ts, index, animate, ffmpeg),
        )
        .await
        .map_err(|_| "Preview timed out")?
        .map(Value::String),
        Command::Download {
            ts, index, path, ..
        } => {
            timeout(
                Duration::from_secs(90),
                crate::outgoing::download(manager, thread, ts, index, path),
            )
            .await
            .map_err(|_| "Download timed out")??;
            Ok(Value::Null)
        }
        Command::ReadSync { reads } => {
            let ts = next_timestamp();
            match timeout(
                Duration::from_secs(20),
                manager.send_message(
                    ServiceId::Aci(manager.registration_data().service_ids.aci()),
                    read_sync(&reads),
                    ts,
                ),
            )
            .await
            {
                Ok(Ok(_)) => Ok(Value::Null),
                _ => Err("Cannot sync read messages"),
            }
        }
        Command::Activity { .. } | Command::ReadReceipts { .. } => {
            let Thread::Contact(user) = thread else {
                return Ok(Value::Null);
            };
            if *user == ServiceId::Aci(manager.registration_data().service_ids.aci())
                || manager
                    .store()
                    .is_blocked(thread)
                    .await
                    .map_err(|_| STORAGE)?
            {
                return Ok(Value::Null);
            }
            // Read the privacy setting when sending, not when queueing: if
            // read receipts were turned off meanwhile, queued ones are dropped.
            let settings = manager.settings();
            let now = chrono::Utc::now().timestamp_millis() as u64;
            let receipts = matches!(command, Command::ReadReceipts { .. });
            let bodies = match command {
                Command::ReadReceipts { timestamps, .. } if settings.read_receipts => timestamps
                    .chunks(100)
                    .map(|batch| {
                        ContentBody::ReceiptMessage(presage::proto::ReceiptMessage {
                            r#type: Some(receipt_message::Type::Read.into()),
                            timestamp: batch.to_vec(),
                        })
                    })
                    .collect::<Vec<_>>(),
                Command::Activity { stopped, .. } if settings.typing_indicators => {
                    let action = if stopped {
                        typing_message::Action::Stopped
                    } else {
                        typing_message::Action::Started
                    };
                    vec![ContentBody::TypingMessage(presage::proto::TypingMessage {
                        timestamp: Some(now),
                        action: Some(action.into()),
                        group_id: None,
                    })]
                }
                _ => return Ok(Value::Null),
            };
            // Activity is ephemeral and never retried. Receipts report a
            // failure so the persistent queue can retry them later.
            for body in bodies {
                let sent = timeout(
                    Duration::from_secs(if receipts { 20 } else { 5 }),
                    manager.send_message(*user, body, chrono::Utc::now().timestamp_millis() as u64),
                )
                .await;
                if receipts && !matches!(sent, Ok(Ok(_))) {
                    return Err("Cannot send read receipts");
                }
            }
            Ok(Value::Null)
        }

        _ => unreachable!("only network requests are queued"),
    }
}

async fn avatar(manager: &mut Device, thread: Thread, original: bool) -> Option<String> {
    if manager.store().is_blocked(&thread).await.ok()? {
        return None;
    }
    let bytes = match thread {
        Thread::Contact(user) => {
            if let Some(photo) = manager
                .store()
                .contact_by_id(&user)
                .await
                .ok()?
                .and_then(|c| c.avatar)
            {
                photo.reader.to_vec()
            } else {
                let ServiceId::Aci(aci) = user else {
                    return None;
                };
                let key = if aci == manager.registration_data().service_ids.aci() {
                    manager.registration_data().profile_key()
                } else {
                    manager.store().profile_key(&user).await.ok()??
                };
                crate::attachments::profile_avatar(manager, aci, key)
                    .await
                    .ok()??
            }
        }
        Thread::Group(key) => {
            let group = manager.store().group(key).await.ok()??;
            if group.avatar.is_empty()
                || !group.is_member(&manager.registration_data().service_ids.aci())
                || manager.store().is_group_left(key).await.ok()?
            {
                return None;
            }
            crate::attachments::group_avatar(manager, key, &group.avatar)
                .await
                .ok()?
        }
    };
    tokio::task::spawn_blocking(move || crate::outgoing::avatar_response(bytes, original))
        .await
        .ok()?
        .ok()
}
