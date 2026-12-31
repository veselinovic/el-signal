// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Presage writes before yielding received envelopes. Enforce retention here,
//! on both sent and received messages, and notify the UI only after commit.
use chrono::{DateTime, Utc};
use presage::{
    AvatarBytes,
    libsignal_service::{
        Profile,
        content::{Content, ContentBody},
        libsignal_account_keys::AccountEntropyPool,
        prelude::{MasterKey, ProfileKey, Uuid},
        protocol::{Aci, IdentityKeyPair, SenderCertificate, ServiceId},
        zkgroup::GroupMasterKeyBytes,
    },
    manager::RegistrationData,
    model::{contacts::Contact, groups::Group, settings::Settings, stories::Story},
    proto::{DataMessage, EditMessage, SyncMessage, sync_message},
    store::{
        ContentsStore, MessagesQueryParams, StateStore, StickerPack, Store, StoriesStore, Thread,
    },
};
use presage_store_sqlite::{SqliteStore, SqliteStoreError as Error};
use std::ops::RangeBounds;
use tokio::sync::mpsc::UnboundedSender;

use crate::database::Expiry;

pub enum Change {
    ConversationSettings,
    Message {
        thread: Thread,
        timestamp: u64,
        author: ServiceId,
        fresh: bool,
    },
    Reaction {
        thread: Thread,
        target: u64,
        author: ServiceId,
        actor: ServiceId,
        timestamp: u64,
        emoji: Option<String>,
    },
    Receipt {
        actor: ServiceId,
        timestamps: Vec<u64>,
        read: bool,
    },
    // Another of our devices read a message.
    PhoneRead {
        author: Aci,
        timestamp: u64,
        at: i64,
    },
}

#[derive(Clone)]
pub struct ChatStore(pub crate::database::Database, pub UnboundedSender<Change>);

// Retain text and attachment pointers for explicit downloads.
// Never retain quoted text, even when the reply itself has no timer.
fn text(data: &DataMessage) -> Option<String> {
    let body = data.body().to_owned();
    (!body.is_empty() || !data.attachments.is_empty()).then_some(body)
}

fn payload(body: &ContentBody) -> Option<(&DataMessage, Option<u64>)> {
    fn edit(e: &EditMessage) -> Option<(&DataMessage, Option<u64>)> {
        Some((e.data_message.as_ref()?, Some(e.target_sent_timestamp?)))
    }
    match body {
        ContentBody::DataMessage(d) => Some((d, None)),
        ContentBody::EditMessage(e) => edit(e),
        ContentBody::SynchronizeMessage(s) => {
            let sync_message::Content::Sent(sent) = s.content.as_ref()? else {
                return None;
            };
            if let Some(e) = &sent.edit_message {
                return edit(e);
            }
            Some((sent.message.as_ref()?, None))
        }
        _ => None,
    }
}

macro_rules! forward {
    ($( $name:ident (& $($receiver:ident)+ $(, $arg:ident : $ty:ty)*) -> $out:ty; )*) => {
        $(forward!(@method $name, [$($receiver)+], $out, $($arg: $ty),*);)*
    };
    (@method $name:ident, [$($receiver:ident)+], $out:ty, $($arg:ident: $ty:ty),*) => {
        async fn $name(&$($receiver)+, $($arg: $ty),*) -> Result<$out, Error> {
            forward!(@this $($receiver)+).0.presage.$name($($arg),*).await
        }
    };
    (@this mut $this:ident) => { $this };
    (@this $this:ident) => { $this };
}

impl ContentsStore for ChatStore {
    type ContentsStoreError = Error;
    type ContactsIter = <SqliteStore as ContentsStore>::ContactsIter;
    type GroupsIter = <SqliteStore as ContentsStore>::GroupsIter;
    type MessagesIter = <SqliteStore as ContentsStore>::MessagesIter;
    type StickerPacksIter = <SqliteStore as ContentsStore>::StickerPacksIter;

    async fn save_message(&self, thread: &Thread, content: Content) -> Result<(), Error> {
        let key = SavedEnvelope::key(&content);
        self.persist_message(thread, content).await?;
        let _ = SAVED.try_with(|saved| saved.set(Some(key)));
        Ok(())
    }

    async fn group(&self, key: GroupMasterKeyBytes) -> Result<Option<Group>, Error> {
        // Never hand Presage a recipient list known to be out of date.
        if self.0.is_group_left(key).await? {
            return Ok(None);
        }
        self.0.group(key).await
    }

    async fn save_group(
        &self,
        key: GroupMasterKeyBytes,
        group: impl Into<Group>,
    ) -> Result<(), Error> {
        self.save_group_if_current(key, group.into())
            .await
            .map(|_| ())
    }

    async fn update_expire_timer(
        &mut self,
        thread: &Thread,
        timer: u32,
        version: u32,
    ) -> Result<(), Error> {
        let Thread::Contact(user) = thread else {
            return self
                .0
                .presage
                .update_expire_timer(thread, timer, version)
                .await;
        };
        // Timer updates and asynchronous profile writes must use the same lock.
        let _guard = self.0.contact_writes.lock().await;
        // Storage sync can seed a synthetic (0, 2). A positive observation
        // still enables protection even if its version is lower.
        let mut contact = match self.contact_by_id(user).await? {
            Some(c) if (timer, version) == (c.expire_timer, c.expire_timer_version) => {
                return Ok(());
            }
            Some(c) if timer == 0 && version <= c.expire_timer_version => return Ok(()),
            Some(c) if c.expire_timer > 0 && version < c.expire_timer_version => return Ok(()),
            Some(c) => c,
            None if timer == 0 => return Ok(()),
            None => Contact {
                uuid: user.raw_uuid(),
                phone_number: None,
                name: String::new(),
                verified: Default::default(),
                profile_key: Vec::new(),
                expire_timer: 0,
                expire_timer_version: 0,
                inbox_position: 0,
                avatar: None,
            },
        };
        contact.expire_timer = timer;
        contact.expire_timer_version = version.max(contact.expire_timer_version);
        self.0.presage.clone().save_contact(&contact).await
    }

    async fn save_contact(&mut self, contact: &Contact) -> Result<(), Error> {
        let _guard = self.0.contact_writes.lock().await;
        let mut contact = Contact {
            uuid: contact.uuid,
            phone_number: contact.phone_number.clone(),
            name: contact.name.clone(),
            verified: contact.verified.clone(),
            profile_key: contact.profile_key.clone(),
            expire_timer: contact.expire_timer,
            expire_timer_version: contact.expire_timer_version,
            inbox_position: contact.inbox_position,
            avatar: contact.avatar.as_ref().map(|a| {
                presage::libsignal_service::models::Attachment {
                    content_type: a.content_type.clone(),
                    reader: a.reader.clone(),
                }
            }),
        };
        let id = ServiceId::Aci(contact.uuid.into());
        if let Some(current) = self.contact_by_id(&id).await? {
            // Only an explicit, newer timer update may disable protection.
            if current.expire_timer > 0
                && (contact.expire_timer == 0
                    || contact.expire_timer_version < current.expire_timer_version)
            {
                contact.expire_timer = current.expire_timer;
                contact.expire_timer_version = current.expire_timer_version;
            } else {
                contact.expire_timer_version = contact
                    .expire_timer_version
                    .max(current.expire_timer_version);
            }
        }
        self.0.presage.clone().save_contact(&contact).await
    }

    async fn thread_for_sender_and_timestamp(
        &self,
        sender: &ServiceId,
        ts: u64,
    ) -> Result<Option<Thread>, Error> {
        // Presage drops the conversation identifier before this callback.
        // During receive, defer deletion until we have the full sync envelope.
        if SAVED.try_with(|_| ()).is_ok() {
            return Ok(None);
        }
        self.0.deletion_thread(*sender, ts).await
    }

    async fn delete_message(&mut self, thread: &Thread, timestamp: u64) -> Result<bool, Error> {
        let Some(row) = self.message(thread, timestamp).await? else {
            return Ok(false);
        };
        self.remove_message(thread, timestamp, row.metadata.sender)
            .await
    }

    async fn message(&self, thread: &Thread, ts: u64) -> Result<Option<Content>, Error> {
        self.lookup_message(thread, ts, None).await
    }

    async fn messages<R: RangeBounds<u64>, P: Into<MessagesQueryParams<R>>>(
        &self,
        thread: &Thread,
        params: P,
    ) -> Result<Self::MessagesIter, Error> {
        self.0.messages(thread, params).await
    }
    forward! {
        // Hiding stale membership must not hide the group's last known timer.
        expire_timer(&self, thread: &Thread) -> Option<(u32, u32)>;
        clear_profiles(&mut self) -> ();
        clear_contents(&mut self) -> ();
        clear_messages(&mut self) -> ();
        clear_thread(&mut self, thread: &Thread) -> ();
        clear_contacts(&mut self) -> ();
        contacts(&self) -> Self::ContactsIter;
        contact_by_id(&self, id: &ServiceId) -> Option<Contact>;
        clear_groups(&mut self) -> ();
        groups(&self) -> Self::GroupsIter;

        mark_group_left(&self, key: GroupMasterKeyBytes) -> ();
        is_group_left(&self, key: GroupMasterKeyBytes) -> bool;
        set_blocked(&mut self, thread: &Thread, blocked: bool) -> ();
        is_blocked(&self, thread: &Thread) -> bool;
        blocked(&self) -> Vec<Thread>;
        save_group_avatar(&self, key: GroupMasterKeyBytes, path: &str, avatar: &AvatarBytes) -> ();
        group_avatar(&self, key: GroupMasterKeyBytes, path: &str) -> Option<AvatarBytes>;
        upsert_profile_key(&mut self, uuid: &Uuid, key: ProfileKey) -> bool;
        profile_key(&self, id: &ServiceId) -> Option<ProfileKey>;
        save_profile(&mut self, uuid: Uuid, key: ProfileKey, profile: Profile, at: DateTime<Utc>) -> ();
        profile(&self, uuid: Uuid, key: ProfileKey) -> Option<Profile>;
        profile_fetched_at(&self, uuid: Uuid, key: ProfileKey) -> Option<DateTime<Utc>>;
        save_profile_avatar(&mut self, uuid: Uuid, key: ProfileKey, path: &str, avatar: &AvatarBytes) -> ();
        profile_avatar(&self, uuid: Uuid, key: ProfileKey, path: &str) -> Option<AvatarBytes>;
        add_sticker_pack(&mut self, pack: &StickerPack) -> ();
        sticker_pack(&self, id: &[u8]) -> Option<StickerPack>;
        remove_sticker_pack(&mut self, id: &[u8]) -> bool;
        sticker_packs(&self) -> Self::StickerPacksIter;
    }
}

impl StateStore for ChatStore {
    type StateStoreError = Error;
    async fn is_registered(&self) -> bool {
        self.0.is_registered().await
    }
    forward! {
        load_registration_data(&self) -> Option<RegistrationData>;
        set_aci_identity_key_pair(&self, key: IdentityKeyPair) -> ();
        set_pni_identity_key_pair(&self, key: IdentityKeyPair) -> ();
        save_registration_data(&mut self, data: &RegistrationData) -> ();
        sender_certificate(&self) -> Option<SenderCertificate>;
        save_sender_certificate(&self, cert: &SenderCertificate) -> ();
        load_settings(&self) -> Option<Settings>;
        save_settings(&mut self, settings: &Settings) -> ();
        clear_registration(&mut self) -> ();
        fetch_master_key(&self) -> Option<MasterKey>;
        store_master_key(&self, key: Option<&MasterKey>) -> ();
        fetch_account_entropy_pool(&self) -> Option<AccountEntropyPool>;
        store_account_entropy_pool(&self, pool: Option<&AccountEntropyPool>) -> ();
    }
}

impl StoriesStore for ChatStore {
    async fn save_story(&mut self, _: &Story) -> Result<(), Error> {
        Ok(())
    }
    forward! {
        story(&self, sender: &Aci, ts: u64) -> Option<Story>;
        stories(&self) -> Vec<Story>;
        mark_story_viewed(&mut self, sender: &Aci, ts: u64) -> bool;
        delete_story(&mut self, sender: &Aci, ts: u64) -> bool;
        delete_stories_before(&mut self, ts: u64) -> u64;
        clear_stories(&mut self) -> ();
        set_stories_hidden(&mut self, thread: &Thread, hidden: bool) -> ();
        are_stories_hidden(&self, thread: &Thread) -> bool;
    }
}

impl Store for ChatStore {
    type Error = Error;
    type AciStore = <SqliteStore as Store>::AciStore;
    type PniStore = <SqliteStore as Store>::PniStore;
    fn aci_protocol_store(&self) -> Self::AciStore {
        self.0.aci_protocol_store()
    }
    fn pni_protocol_store(&self) -> Self::PniStore {
        self.0.pni_protocol_store()
    }
    forward! {
        clear(&mut self) -> ();
    }
    async fn close(&self) -> Result<(), Error> {
        self.0.close().await
    }
}

// Extended SQLite result codes retain the primary code in the low byte.
fn sqlite_code(error: &sqlx::Error) -> Option<i32> {
    Some(error.as_database_error()?.code()?.parse::<i32>().ok()? & 0xff)
}

pub fn busy(error: &sqlx::Error) -> bool {
    matches!(
        sqlite_code(error),
        Some(libsqlite3_sys::SQLITE_BUSY | libsqlite3_sys::SQLITE_LOCKED)
    )
}

fn fatal(error: &Error) -> bool {
    use libsqlite3_sys::{
        SQLITE_CANTOPEN, SQLITE_CORRUPT, SQLITE_ERROR, SQLITE_FULL, SQLITE_IOERR, SQLITE_NOTADB,
        SQLITE_READONLY, SQLITE_SCHEMA,
    };
    match error {
        Error::Db(sqlx::Error::PoolClosed | sqlx::Error::WorkerCrashed | sqlx::Error::Io(_))
        | Error::Io(_)
        | Error::Migrate(_) => true,
        Error::Db(db) => matches!(
            sqlite_code(db),
            Some(
                SQLITE_ERROR
                    | SQLITE_READONLY
                    | SQLITE_IOERR
                    | SQLITE_CORRUPT
                    | SQLITE_FULL
                    | SQLITE_CANTOPEN
                    | SQLITE_SCHEMA
                    | SQLITE_NOTADB
            )
        ),
        _ => false,
    }
}

// Scope the acknowledgement to a single receive poll cycle. Concurrent
// sends and failed attempts must never suppress recovery of a later envelope.
type EnvelopeKey = (
    ServiceId,
    i64,
    Option<presage::libsignal_service::prelude::Uuid>,
);
tokio::task_local! {
    static SAVED: std::cell::Cell<Option<EnvelopeKey>>;
}

pub struct SavedEnvelope(Option<EnvelopeKey>);

impl SavedEnvelope {
    fn key(content: &Content) -> EnvelopeKey {
        let meta = &content.metadata;
        (
            meta.sender,
            meta.client_timestamp.timestamp_millis(),
            meta.server_guid,
        )
    }

    pub fn matches(&self, content: &Content) -> bool {
        // Presage passes an anonymous tombstone for deletes. Always verify
        // the requester using the original envelope during reconciliation.
        self.0 == Some(Self::key(content))
            && payload(&content.body).is_some_and(|(data, _)| data.delete.is_none())
    }
}

pub async fn track_save<F: Future>(receive: F) -> (F::Output, SavedEnvelope) {
    SAVED
        .scope(std::cell::Cell::new(None), async {
            let event = receive.await;
            (event, SavedEnvelope(SAVED.with(std::cell::Cell::get)))
        })
        .await
}

impl ChatStore {
    // The receive loop and group editor can fetch different revisions in
    // parallel. A slow response must never restore an older recipient list.
    pub async fn save_group_if_current(
        &self,
        key: GroupMasterKeyBytes,
        group: Group,
    ) -> Result<bool, Error> {
        let _guard = self.0.group_writes.lock().await;
        if self
            .0
            .group(key)
            .await?
            .is_some_and(|old| old.revision > group.revision)
        {
            return Ok(false);
        }
        self.0.save_group(key, group).await?;
        Ok(true)
    }

    // Legacy timestamp-only requests are safe only for an unambiguous row.
    pub async fn lookup_message(
        &self,
        thread: &Thread,
        ts: u64,
        author: Option<ServiceId>,
    ) -> Result<Option<Content>, Error> {
        let mut rows = self.messages(thread, ts..=ts).await?;
        let mut found = None;
        for row in &mut rows {
            let row = row?;
            if author.is_none_or(|a| a == row.metadata.sender) {
                if found.is_some() {
                    // Presage probes by timestamp before sending a delete.
                    // Only the subsequent author-qualified write may act on it.
                    return Ok(None);
                }
                found = Some(row);
            }
        }
        Ok(found)
    }

    async fn persist_message(&self, thread: &Thread, mut content: Content) -> Result<(), Error> {
        // Ignore anonymous NullMessage tombstones. Only the original envelope
        // identifies the requester, so deletion is applied during reconciliation.
        let Some((data, target)) = payload(&content.body) else {
            return Ok(());
        };
        // A linked device can relay an older action in a newer envelope.
        // Use the same clock for synced originals, edits and reactions.
        let envelope_ts = content.metadata.client_timestamp.timestamp_millis() as u64;
        let timestamp = if let ContentBody::SynchronizeMessage(sync) = &content.body
            && let Some(sync_message::Content::Sent(sent)) = &sync.content
        {
            sent.timestamp.or(data.timestamp).unwrap_or(envelope_ts)
        } else {
            envelope_ts
        };
        let original_ts = target.unwrap_or(timestamp);
        let start = match &content.body {
            ContentBody::SynchronizeMessage(SyncMessage {
                content: Some(sync_message::Content::Sent(sent)),
                ..
            }) => i64::try_from(sent.expiration_start_timestamp.unwrap_or(timestamp)).ok(),
            _ => None,
        };
        if let Thread::Group(key) = thread
            && let Some(revision) = data.group_v2.as_ref().and_then(|g| g.revision)
            && self
                .0
                .group(*key)
                .await?
                .is_none_or(|group| group.revision < revision)
        {
            // Presage falls back to the cached membership after a failed
            // refresh. A later successful save_group clears this flag atomically.
            self.0.mark_group_left(*key).await?;
        }
        let timer_update =
            data.flags() & presage::proto::data_message::Flags::ExpirationTimerUpdate as u32 != 0;
        if matches!(thread, Thread::Contact(_)) && (data.expire_timer() > 0 || timer_update) {
            self.clone()
                .update_expire_timer(
                    thread,
                    data.expire_timer(),
                    data.expire_timer_version.unwrap_or(1),
                )
                .await?;
        }
        let author = content.metadata.sender;
        if let Some(ts) = data.delete.and_then(|d| d.target_sent_timestamp) {
            self.remove_message(thread, ts, author).await?;
            return Ok(());
        }
        if data.is_view_once() || data.story_context.is_some() {
            return self
                .0
                .discard_pending_edit(thread, original_ts, author)
                .await;
        }
        if let Some(reaction) = &data.reaction {
            let (Some(ts), Some(author)) = (
                reaction.target_sent_timestamp,
                reaction.parse_target_author_aci(),
            ) else {
                return Ok(());
            };
            let emoji = reaction.emoji().trim();
            if !reaction.remove()
                && (emoji.is_empty() || emoji.len() > 128 || emoji.chars().any(char::is_control))
            {
                return Ok(());
            }
            let _ = self.1.send(Change::Reaction {
                thread: thread.clone(),
                target: ts,
                author: author.into(),
                actor: content.metadata.sender,
                timestamp,
                emoji: (!reaction.remove()).then(|| emoji.to_owned()),
            });
            return Ok(());
        }
        if data.poll_vote.is_some() || data.poll_terminate.is_some() {
            if !matches!(thread, Thread::Group(_)) || target.is_some() {
                return Ok(());
            }
            let (ts, creator) = if let Some(end) = data.poll_terminate {
                (end.target_sent_timestamp(), author)
            } else if let Some(vote) = &data.poll_vote {
                let Some(creator @ ServiceId::Aci(_)) =
                    ServiceId::parse_from_service_id_binary(vote.target_author_aci_binary())
                else {
                    return Ok(());
                };
                (vote.target_sent_timestamp(), creator)
            } else {
                return Ok(());
            };
            if ts == 0 || ts > i64::MAX as u64 {
                return Ok(());
            }
            let Some(original) = self.lookup_message(thread, ts, Some(creator)).await? else {
                return Ok(());
            };
            let ContentBody::DataMessage(original) = original.body else {
                return Ok(());
            };
            let Some(poll) = original.poll_create else {
                return Ok(());
            };
            let vote = if let Some(vote) = &data.poll_vote {
                if data.poll_terminate.is_some() {
                    return Ok(());
                }
                let Some(mask) = crate::database::polls::ballot(&poll, &vote.option_indexes) else {
                    return Ok(());
                };
                Some((author, vote.vote_count(), mask))
            } else {
                None
            };
            if self.0.save_ballot(thread, ts, creator, vote).await? {
                let _ = self.1.send(Change::Message {
                    thread: thread.clone(),
                    timestamp: ts,
                    author: creator,
                    fresh: false,
                });
            }
            return Ok(());
        }
        let body = if let Some(poll) = &data.poll_create {
            if target.is_some()
                || !matches!(thread, Thread::Group(_))
                || !crate::database::polls::valid(poll)
            {
                return Ok(());
            }
            Some(poll.question().to_owned())
        } else {
            text(data)
        };
        let Some(body) = body else {
            // A timer or membership change can arrive without a timeline row.
            if timer_update || data.expire_timer.is_some() || data.group_v2.is_some() {
                let _ = self.1.send(Change::ConversationSettings);
            }
            return Ok(());
        };
        let attachments = data.attachments.clone();
        // The message's own timer decides, whatever the chat is set to now.
        let expire_timer = data.expire_timer.filter(|secs| *secs > 0);
        let expiry = expire_timer.map(|secs| Expiry { secs, start });
        // Keep a reference only. Embedded quote text can be forged or refer
        // to content that was deleted or excluded by retention settings.
        let quote = data
            .quote
            .as_ref()
            .map(|q| presage::proto::data_message::Quote {
                id: q.id,
                author_aci: q
                    .parse_author_aci()
                    .map(|a| ServiceId::Aci(a).service_id_string()),
                ..Default::default()
            });
        content.body = DataMessage {
            poll_create: data.poll_create.clone(),
            body: Some(body),
            attachments,
            quote,
            expire_timer,
            timestamp: Some(original_ts),
            ..Default::default()
        }
        .into();
        let edit = target.map(|_| timestamp);
        if self
            .0
            .write_message(thread, &content, original_ts, edit, expiry)
            .await?
        {
            let _ = self.1.send(Change::Message {
                thread: thread.clone(),
                timestamp: original_ts,
                author,
                fresh: target.is_none(),
            });
        }
        Ok(())
    }

    async fn remove_message(
        &self,
        thread: &Thread,
        timestamp: u64,
        author: ServiceId,
    ) -> Result<bool, Error> {
        let deleted = self.0.tombstone(thread, timestamp, author).await?;
        if deleted {
            let _ = self.1.send(Change::Message {
                thread: thread.clone(),
                timestamp,
                author,
                fresh: false,
            });
        }
        Ok(deleted)
    }

    async fn phone_deletes(
        &self,
        delete: &sync_message::DeleteForMe,
    ) -> Result<Option<&'static str>, Error> {
        use presage::proto::{addressable_message::Author, conversation_identifier::Identifier};
        let mut incomplete = false;
        for batch in &delete.message_deletes {
            let thread = match batch
                .conversation
                .as_ref()
                .and_then(|c| c.identifier.as_ref())
            {
                Some(Identifier::ThreadServiceId(id)) => {
                    ServiceId::parse_from_service_id_string(id).map(Thread::Contact)
                }
                Some(Identifier::ThreadServiceIdBinary(id)) => {
                    ServiceId::parse_from_service_id_binary(id).map(Thread::Contact)
                }
                Some(Identifier::ThreadGroupId(id)) => self.0.deletion_group(id).await?,
                _ => None,
            };
            for message in &batch.messages {
                let author = match &message.author {
                    Some(Author::AuthorServiceId(id)) => {
                        ServiceId::parse_from_service_id_string(id)
                    }
                    Some(Author::AuthorServiceIdBinary(id)) => {
                        ServiceId::parse_from_service_id_binary(id)
                    }
                    _ => None,
                };
                let (Some(author), Some(ts)) = (author, message.sent_timestamp) else {
                    incomplete = true;
                    continue;
                };
                // Never substitute a different chat for an explicit identifier.
                let target = if batch.conversation.is_none() {
                    self.0.deletion_thread(author, ts).await?
                } else {
                    thread.clone()
                };
                if let Some(target) = target {
                    self.remove_message(&target, ts, author).await?;
                } else {
                    incomplete = true;
                }
            }
        }
        Ok(incomplete.then_some("Could not identify all messages deleted on the phone"))
    }

    // Presage acknowledges envelopes even if its database write failed.
    // Replay eligible content through the same idempotent retention checks.
    pub async fn reconcile(&self, content: &Content) -> crate::Result<Option<&'static str>> {
        let phone_delete = match &content.body {
            ContentBody::SynchronizeMessage(sync) => match &sync.content {
                Some(sync_message::Content::DeleteForMe(delete)) => Some(delete),
                _ => None,
            },
            _ => None,
        };
        let data = payload(&content.body).map(|(data, _)| data);
        if phone_delete.is_none() && data.is_none() {
            return Ok(None);
        }
        for attempt in 0..=2 {
            let result = if let Some(delete) = phone_delete {
                self.phone_deletes(delete).await
            } else {
                let Ok(thread) = Thread::try_from(content) else {
                    return Ok(Some(
                        "Cannot identify a conversation. Check the message on your phone",
                    ));
                };
                self.save_message(&thread, content.clone())
                    .await
                    .map(|()| None)
            };
            match result {
                Ok(warning) => return Ok(warning),
                Err(Error::Db(ref db)) if attempt < 2 && busy(db) => {
                    tokio::time::sleep(std::time::Duration::from_millis(100 << attempt)).await;
                }
                Err(error) if fatal(&error) => {
                    return Err("Signal database unavailable. Check local storage and your phone");
                }
                Err(_) if phone_delete.is_some() || data.is_some_and(|d| d.delete.is_some()) => {
                    return Ok(Some(
                        "Could not persist a message deletion. Check local storage",
                    ));
                }
                Err(_) if data.is_some_and(|d| d.expire_timer() > 0) => {
                    return Ok(Some(
                        "Disappearing message could not be saved. Read it on your phone",
                    ));
                }
                Err(_) => {
                    return Ok(Some(
                        "Message could not be saved. Check local storage and read the message on your phone",
                    ));
                }
            }
        }
        unreachable!()
    }
}
