// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

mod groups;
mod info;
mod network;

use network::{network, receive};

use crate::{
    Command, Input, Result, emit,
    protocol::{Feedback, Message, Quote},
    reply,
    store::{Change, ChatStore},
};
use futures::{StreamExt, future::LocalBoxFuture, stream::FuturesUnordered};
use presage::{
    Manager,
    libsignal_service::{
        content::{Content, ContentBody},
        protocol::{Aci, ServiceId},
    },
    manager::Registered,
    store::{ContentsStore, MessagesQueryParams, Thread},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::{collections::HashMap, time::Duration};
use tokio::sync::Semaphore;
use tokio::{sync::mpsc::UnboundedReceiver, time::timeout};

pub type Device = Manager<ChatStore, Registered>;
const STORAGE: &str = "Could not read local Signal data";
const EXPIRY: &str = "Could not remove expired messages. Check local storage";

fn now() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

// Timers may stand still while the computer sleeps, so never wait long
// without looking at the clock again.
fn nap(due: Option<i64>, now: i64) -> Option<Duration> {
    let wait = u64::try_from(due?.saturating_sub(now)).unwrap_or(0);
    Some(Duration::from_millis(wait).min(Duration::from_secs(30)))
}

fn id(thread: &Thread) -> String {
    match thread {
        Thread::Contact(user) => user.service_id_string(),
        // Group master keys must never be exposed to the frontend.
        Thread::Group(key) => format!("group-{:x}", Sha256::digest(key)),
    }
}

struct Inbox<'a> {
    unread: &'a mut crate::unread::Unread,
    me: Aci,
    store: ChatStore,
    threads: HashMap<String, Thread>,
    names: HashMap<String, String>,
}

impl Inbox<'_> {
    fn name(&self, key: &str) -> String {
        self.names
            .get(key)
            .filter(|s| !s.trim().is_empty())
            .cloned()
            .unwrap_or_else(|| key.into())
    }

    fn message_data(
        me: Aci,
        names: &HashMap<String, String>,
        ts: i64,
        sender: ServiceId,
        data: presage::proto::DataMessage,
    ) -> Message {
        let mine = sender == ServiceId::Aci(me);
        let author = sender.service_id_string();
        let sender = if mine {
            "You".to_owned()
        } else {
            names
                .get(&author)
                .filter(|s| !s.trim().is_empty())
                .unwrap_or(&author)
                .clone()
        };
        let files = data.attachments.len();
        let text = data.body.unwrap_or_default();
        let summary = (files > 0).then(|| {
            let plural = if files == 1 { "" } else { "s" };
            format!("{text} [{files} attachment{plural}]")
                .trim_start()
                .to_owned()
        });
        let mut message = Message {
            ts,
            author,
            mine,
            sender,
            text,
            poll: None,
            files,
            summary,
            previews: vec![],
            images: vec![],
            audio: vec![],
            clips: vec![],
            quote: None,
            expire_secs: None,
            expires_at: None,
            feedback: Feedback::default(),
        };
        for (index, pointer) in data.attachments.iter().enumerate() {
            if crate::outgoing::preview_format(pointer).is_some() {
                message.previews.push(index);
            }
            if crate::outgoing::original_format(pointer).is_some() {
                message.images.push(index);
            }
            if crate::outgoing::playable_audio(pointer) {
                message.audio.push(index);
            }
            if crate::outgoing::animated_clip(pointer) {
                message.clips.push(index);
            }
        }
        message
    }

    fn message(me: Aci, names: &HashMap<String, String>, content: Content) -> Result<Message> {
        let ContentBody::DataMessage(data) = content.body else {
            return Err(STORAGE);
        };
        Ok(Self::message_data(
            me,
            names,
            content.metadata.client_timestamp.timestamp_millis(),
            content.metadata.sender,
            data,
        ))
    }

    fn lookup(&self, key: &str) -> Result<&Thread> {
        self.threads
            .get(key)
            .ok_or("Unknown conversation. Refresh the inbox")
    }
    async fn describe(&self, thread: &Thread, content: Content) -> Result<Message> {
        let mut quote = None;
        if let ContentBody::DataMessage(data) = &content.body
            && let Some(reference) = &data.quote
        {
            quote = Some(Quote::Unavailable { unavailable: true });
            if let (Some(ts), Some(author)) = (reference.id, reference.parse_author_aci())
                && let Some(original) = self
                    .store
                    .lookup_message(thread, ts, Some(author.into()))
                    .await
                    .map_err(|_| STORAGE)?
                && original.metadata.sender == ServiceId::Aci(author)
            {
                let original = Self::message(self.me, &self.names, original)?;
                let text = original.summary().chars().take(180).collect();
                quote = Some(Quote::Original {
                    ts,
                    author: original.author,
                    sender: original.sender,
                    text,
                });
            }
        }
        let poll = if let ContentBody::DataMessage(data) = &content.body
            && let Some(poll) = &data.poll_create
        {
            Some(
                self.store
                    .0
                    .poll_results(
                        thread,
                        content.metadata.client_timestamp.timestamp_millis(),
                        &content.metadata.sender.service_id_string(),
                        self.me.into(),
                        poll,
                    )
                    .await
                    .map_err(|_| STORAGE)?,
            )
        } else {
            None
        };
        let mut message = Self::message(self.me, &self.names, content)?;
        message.poll = poll;
        message.quote = quote;
        Ok(message)
    }

    async fn page(
        store: &ChatStore,
        thread: &Thread,
        before: Option<u64>,
        limit: u64,
    ) -> Result<Vec<Content>> {
        let params =
            MessagesQueryParams::from(..before.unwrap_or(i64::MAX as u64)).limit(limit + 1);
        let mut rows = store
            .messages(thread, params)
            .await
            .map_err(|_| STORAGE)?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| STORAGE)?;
        // The cursor is exclusive by time. Never cut a millisecond in half.
        if rows.len() > limit as usize {
            let extra = rows.pop().unwrap().metadata.client_timestamp;
            if rows
                .last()
                .is_some_and(|r| r.metadata.client_timestamp == extra)
            {
                rows.retain(|r| r.metadata.client_timestamp != extra);
                let ts = extra.timestamp_millis() as u64;
                for row in store.messages(thread, ts..=ts).await.map_err(|_| STORAGE)? {
                    rows.push(row.map_err(|_| STORAGE)?);
                }
            }
        }
        rows.sort_by(|a, b| {
            b.metadata
                .client_timestamp
                .cmp(&a.metadata.client_timestamp)
                .then_with(|| {
                    b.metadata
                        .sender
                        .service_id_string()
                        .cmp(&a.metadata.sender.service_id_string())
                })
        });
        Ok(rows)
    }

    async fn last(&self, key: &str) -> Result<Option<Message>> {
        Self::page(&self.store, self.lookup(key)?, None, 1)
            .await?
            .into_iter()
            .next()
            .map(|c| Self::message(self.me, &self.names, c))
            .transpose()
    }

    async fn history(&mut self, key: &str, before: Option<u64>, limit: u64) -> Result<Vec<Value>> {
        let thread = self.lookup(key)?.clone();
        let mut rows = Vec::new();
        for content in Self::page(&self.store, &thread, before, limit).await? {
            rows.push(self.describe(&thread, content).await?);
        }
        self.add_feedback(&thread, &mut rows).await?;
        Ok(rows.into_iter().map(|row| json!(row)).collect())
    }

    async fn add_feedback(&mut self, thread: &Thread, rows: &mut [Message]) -> Result<()> {
        let (Some(first), Some(last)) = (rows.first(), rows.last()) else {
            return Ok(());
        };
        let mut feedback = self.feedback_for(thread, last.ts, first.ts).await?;
        let timers = self.unread.timers(thread, last.ts, first.ts).await?;
        for row in rows {
            if let Some((secs, start)) = timers.get(&(row.ts, row.author.clone())) {
                row.expire_secs = Some(*secs);
                row.expires_at = start.map(|start| start + secs * 1000);
            }
            if let Some(value) = feedback.remove(&(row.ts, row.author.clone())) {
                row.feedback = value;
            }
        }
        Ok(())
    }

    async fn feedback_for(
        &mut self,
        thread: &Thread,
        start: i64,
        end: i64,
    ) -> Result<HashMap<(i64, String), Feedback>> {
        let mut targets = HashMap::new();
        let me = ServiceId::Aci(self.me).service_id_string();
        for (ts, author, actor, emoji, receipt) in self.unread.feedback(thread, start, end).await? {
            let row = targets
                .entry((ts, author))
                .or_insert_with(Feedback::default);
            if let Some(emoji) = emoji {
                if actor == me {
                    row.my_reaction = Some(emoji.clone());
                }
                row.reactions.push(emoji);
            }
            row.delivered += usize::from(receipt > 0);
            row.read += usize::from(receipt > 1);
        }
        Ok(targets)
    }

    async fn feedback_event(&mut self, thread: &Thread, ts: u64, author: ServiceId) -> Result<()> {
        let ts = ts as i64;
        let author = author.service_id_string();
        let mut targets = self.feedback_for(thread, ts, ts).await?;
        let mut event = json!(targets.remove(&(ts, author.clone())).unwrap_or_default());
        event["event"] = json!("feedback");
        event["chat"] = json!(id(thread));
        event["ts"] = json!(ts);
        event["author"] = json!(author);
        emit(event);
        Ok(())
    }

    // A countdown began. Nothing else about the message has changed.
    async fn timer_event(
        &mut self,
        thread: &Thread,
        ts: i64,
        author: ServiceId,
    ) -> Result<Option<Value>> {
        let author = author.service_id_string();
        let timers = self.unread.timers(thread, ts, ts).await?;
        Ok(timers
            .get(&(ts, author.clone()))
            .and_then(|(secs, start)| Some((secs, (*start)?)))
            .map(|(secs, start)| {
                json!({"event":"timer","chat":id(thread),"ts":ts,"author":author,
                    "expire_secs":secs,"expires_at":start + secs * 1000})
            }))
    }

    // Remove what is due, tell the frontend, and return the next deadline.
    async fn expire(&mut self, now: i64) -> Result<Option<i64>> {
        let gone = self.store.0.expire_due(now).await.map_err(|_| EXPIRY)?;
        for (thread, timestamp, author) in gone {
            let key = id(&thread);
            if let Err(message) = self
                .changed(Change::Message {
                    thread,
                    timestamp,
                    author,
                    fresh: false,
                })
                .await
            {
                // Deletion already committed. Never strand this or later
                // messages on screen if refreshing a chat fails.
                emit(json!({"event":"removed","chat":key}));
                emit(json!({"event":"warning","message":message}));
            }
        }
        self.store.0.next_expiry().await.map_err(|_| EXPIRY)
    }

    async fn receipt(&mut self, actor: ServiceId, ts: u64, read: bool) -> Result<()> {
        if actor == ServiceId::Aci(self.me) {
            return Ok(());
        }
        for thread in self.unread.outgoing_threads(self.me, ts, actor).await? {
            let allowed = match (&thread, actor) {
                (Thread::Contact(peer), _) => *peer == actor,
                (Thread::Group(key), ServiceId::Aci(member)) => self
                    .store
                    .group(*key)
                    .await
                    .map_err(|_| STORAGE)?
                    .is_some_and(|g| g.is_member(&member) && g.is_member(&self.me)),
                _ => false,
            };
            if allowed && self.unread.record_receipt(&thread, ts, actor, read).await? {
                self.feedback_event(&thread, ts, self.me.into()).await?;
            }
        }
        Ok(())
    }

    async fn refresh_event(&mut self) -> Value {
        match self.refresh().await {
            Ok(chats) => json!({"event":"inbox","chats":chats}),
            Err(message) => json!({"event":"warning","message":message}),
        }
    }

    async fn refresh(&mut self) -> Result<Value> {
        // Publish the lookup tables only after all reads, including blocked
        // conversations and last messages, have succeeded. Rebuild them
        // from storage so removed contacts and groups drop out.
        let mut next = Inbox {
            unread: self.unread,
            me: self.me,
            store: self.store.clone(),
            threads: HashMap::new(),
            names: HashMap::new(),
        };
        let chats = next.load_chats(&self.names).await?;
        self.threads = next.threads;
        self.names = next.names;
        Ok(chats)
    }

    async fn load_chats(&mut self, previous_names: &HashMap<String, String>) -> Result<Value> {
        let counts = self.unread.counts().await?;
        let mut timers = HashMap::new();
        for thread in self.unread.active_contacts().await? {
            let key = id(&thread);
            if let Some(name) = previous_names.get(&key) {
                self.names.insert(key.clone(), name.clone());
            }
            self.threads.insert(key, thread);
        }
        for contact in self.store.contacts().await.map_err(|_| STORAGE)? {
            let contact = contact.map_err(|_| STORAGE)?;
            let pni = Thread::Contact(ServiceId::Pni(contact.uuid.into()));
            let thread = if self.threads.contains_key(&id(&pni)) {
                pni
            } else {
                Thread::Contact(ServiceId::Aci(Aci::from(contact.uuid)))
            };
            timers.insert(id(&thread), contact.expire_timer);
            self.names.insert(id(&thread), contact.name);
            self.threads.insert(id(&thread), thread);
        }
        for group in self.store.groups().await.map_err(|_| STORAGE)? {
            let (key, group) = group.map_err(|_| STORAGE)?;
            let thread = Thread::Group(key);
            if !group.is_member(&self.me)
                || self.store.is_group_left(key).await.map_err(|_| STORAGE)?
            {
                self.threads.remove(&id(&thread));
                continue;
            }
            if let Some(timer) = group.disappearing_messages_timer {
                timers.insert(id(&thread), timer.duration);
            }
            self.names.insert(id(&thread), group.title);
            self.threads.insert(id(&thread), thread);
        }
        let notes = Thread::Contact(ServiceId::Aci(self.me));
        self.names.insert(id(&notes), "Note to Self".into());
        self.threads.insert(id(&notes), notes);
        for thread in self.store.blocked().await.map_err(|_| STORAGE)? {
            self.threads.remove(&id(&thread));
            if let Thread::Contact(user) = thread {
                self.threads.remove(&id(&Thread::Contact(ServiceId::Pni(
                    user.raw_uuid().into(),
                ))));
            }
        }
        let latest = self.unread.latest_messages().await?;
        let mut chats = Vec::new();
        for (key, thread) in &self.threads {
            let (unread, through) = counts.get(thread).copied().unwrap_or_default();
            let last = latest.get(thread)?.map(|(ts, sender, data)| {
                Self::message_data(self.me, &self.names, ts, sender, data)
            });
            chats.push(json!({"self":thread == &Thread::Contact(ServiceId::Aci(self.me)), "chat":key,"name":self.name(key),"last":last,"unread":unread,"through":through,
                "timer":timers.get(key).copied().unwrap_or(0)}));
        }
        Ok(Value::Array(chats))
    }

    async fn visible(&self, thread: &Thread) -> Result<bool> {
        if self.store.is_blocked(thread).await.map_err(|_| STORAGE)? {
            return Ok(false);
        }
        match thread {
            Thread::Contact(_) => Ok(true),
            Thread::Group(key) => Ok(self
                .store
                .group(*key)
                .await
                .map_err(|_| STORAGE)?
                .is_some_and(|g| g.is_member(&self.me))),
        }
    }

    async fn changed(&mut self, change: Change) -> Result<()> {
        let (thread, timestamp, author, fresh) = match change {
            Change::ConversationSettings => {
                emit(self.refresh_event().await);
                return Ok(());
            }
            Change::Message {
                thread,
                timestamp,
                author,
                fresh,
            } => (thread, timestamp, author, fresh),
            Change::Reaction {
                thread,
                target,
                author,
                actor,
                timestamp,
                emoji,
            } => {
                if self.visible(&thread).await?
                    && self
                        .unread
                        .reaction(&thread, target, author, actor, timestamp, emoji)
                        .await?
                {
                    self.feedback_event(&thread, target, author).await?;
                }
                return Ok(());
            }
            Change::Receipt {
                actor,
                timestamps,
                read,
            } => {
                for ts in timestamps {
                    self.receipt(actor, ts, read).await?;
                }
                return Ok(());
            }
            Change::PhoneRead {
                author,
                timestamp,
                at,
            } => {
                for thread in self.unread.phone_read(author, timestamp, at).await? {
                    if self.visible(&thread).await?
                        && let Some(event) = self
                            .timer_event(&thread, timestamp as i64, author.into())
                            .await?
                    {
                        emit(event);
                    }
                }
                return Ok(());
            }
        };
        let key = id(&thread);
        if !self.visible(&thread).await? {
            if self.threads.remove(&key).is_some() {
                self.names.remove(&key);
                emit(json!({"event":"removed", "chat":key}));
            }
            return Ok(());
        }
        if !self.threads.contains_key(&key) {
            let name = match &thread {
                Thread::Contact(s) => self
                    .store
                    .contact_by_id(s)
                    .await
                    .map_err(|_| STORAGE)?
                    .map(|c| c.name),
                Thread::Group(k) => self
                    .store
                    .group(*k)
                    .await
                    .map_err(|_| STORAGE)?
                    .map(|g| g.title),
            };
            if let Some(name) = name {
                self.names.insert(key.clone(), name);
            }
            self.threads.insert(key.clone(), thread.clone());
        }
        let msg = match self
            .store
            .lookup_message(&thread, timestamp, Some(author))
            .await
            .map_err(|_| STORAGE)?
        {
            Some(content) => {
                let mut row = self.describe(&thread, content).await?;
                self.add_feedback(&thread, std::slice::from_mut(&mut row))
                    .await?;
                Some(row)
            }
            None => None,
        };
        let (unread, through) = self.unread.snapshot(&thread).await?;
        let last = self.last(&key).await?;
        let timer = self
            .store
            .expire_timer(&thread)
            .await
            .map_err(|_| STORAGE)?
            .map_or(0, |(secs, _)| secs);
        emit(
            json!({"event":"change","self":thread == Thread::Contact(ServiceId::Aci(self.me)),"chat":key,"name":self.name(&key),"ts":timestamp,
            "author":author.service_id_string(),"message":msg,"fresh":fresh,"last":last,"unread":unread,"through":through,"timer":timer}),
        );
        Ok(())
    }

    // Run scans independently of command dispatch. The client re-fetches
    // the selected row, so a search needs neither quotes nor receipt queries.
    fn search(&self, chat: &str, query: String) -> LocalBoxFuture<'static, Result<Value>> {
        let store = self.store.clone();
        let thread = self.lookup(chat).cloned();
        let names = self.names.clone();
        let me = self.me;
        Box::pin(async move {
            let thread = thread?;
            let mut hits = Vec::new();
            let mut before = None;
            let query = query.to_lowercase();
            loop {
                let page = Self::page(&store, &thread, before, 100).await?;
                if page.is_empty() {
                    break;
                }
                for content in page {
                    let row = Self::message(me, &names, content)?;
                    before = Some(row.ts as u64);
                    if row.summary().to_lowercase().contains(&query) {
                        hits.push(json!(row));
                        if hits.len() == 100 {
                            return Ok(Value::Array(hits));
                        }
                    }
                }
                tokio::task::yield_now().await;
            }
            Ok(Value::Array(hits))
        })
    }
}

enum JobKind {
    Search,
    Send,
    Transfer,
}

// Requests carry the frontend's id. Internal work, like read receipts,
// has none and is never answered; its outcome updates the receipt queue.
#[derive(Debug, PartialEq)]
enum Reply {
    Request(Option<u64>),
    Group(u64),
    Receipts(ServiceId, Vec<u64>),
    Reads(Vec<(Aci, u64)>),
}
type Response = (Reply, Result<Value>);

const OFFLINE: &str = "Wait until synchronization finishes";

// Keep Signal sends (including activity) serialized. File transfers have
// independent capacity and all work is dropped with the session.
struct Jobs {
    pending: FuturesUnordered<LocalBoxFuture<'static, Response>>,
    sends: Arc<Semaphore>,
    outstanding_sends: std::rc::Rc<std::cell::Cell<usize>>,
    transfers: Arc<Semaphore>,
    searches: Arc<Semaphore>,
    // No persisted receipts go out before the frontend confirms its opt-in.
    receipts_enabled: std::rc::Rc<std::cell::Cell<bool>>,
    // Read receipts live in the database until sent. `due` says when to
    // look at that queue again; `sending` holds the peers in flight.
    due: std::cell::Cell<Option<tokio::time::Instant>>,
    backoff: std::cell::Cell<u32>,
    sending: std::cell::RefCell<std::collections::HashSet<ServiceId>>,
    // Read syncs share the schedule and go out one batch at a time.
    syncing: std::cell::Cell<bool>,
}

impl Default for Jobs {
    fn default() -> Self {
        Self {
            pending: FuturesUnordered::new(),
            sends: Arc::new(Semaphore::new(1)),
            outstanding_sends: Default::default(),
            transfers: Arc::new(Semaphore::new(3)),
            searches: Arc::new(Semaphore::new(1)),
            // Receipts left over from an earlier session are due at once.
            receipts_enabled: Default::default(),
            due: std::cell::Cell::new(Some(tokio::time::Instant::now())),
            backoff: Default::default(),
            sending: Default::default(),
            syncing: Default::default(),
        }
    }
}

impl Jobs {
    fn has_sends(&self) -> bool {
        self.outstanding_sends.get() != 0
    }

    async fn receipt_policy(
        &mut self,
        unread: &mut crate::unread::Unread,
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
            unread.discard_receipts().await?;
        }
        Ok(())
    }

    fn receipts_now(&self) {
        self.due.set(Some(tokio::time::Instant::now()));
    }

    // Retry after a failure with exponential backoff, 5 s up to 10 min.
    fn receipts_later(&self) {
        let step = self.backoff.get().min(7);
        self.backoff.set(step + 1);
        let delay = Duration::from_secs(5 << step).min(Duration::from_secs(600));
        let at = tokio::time::Instant::now() + delay;
        if self.due.get().is_none_or(|due| due < at) {
            self.due.set(Some(at));
        }
    }

    fn receipts_due(&self) -> bool {
        self.due
            .get()
            .is_some_and(|at| at <= tokio::time::Instant::now())
    }

    // Queue persisted receipts for every peer not already in flight.
    // Anything that does not fit is picked up on the next pass.
    async fn flush_receipts(
        &self,
        unread: &mut crate::unread::Unread,
        manager: &Device,
        online: &tokio::sync::watch::Receiver<bool>,
    ) {
        self.due.set(None);
        if !self.receipts_enabled.get() {
            return;
        }
        let pending = match unread.pending_receipts().await {
            Ok(pending) => pending,
            Err(_) => return self.receipts_later(),
        };
        for (peer, mut timestamps) in pending {
            if self.sending.borrow().contains(&peer) {
                continue;
            }
            if self.pending.len() >= 28 {
                return self.receipts_later();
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
                    return Err(OFFLINE);
                }
                network(&mut device, &thread, command).await
            };
            if self
                .queue(Reply::Receipts(peer, timestamps), JobKind::Send, job)
                .is_ok()
            {
                self.sending.borrow_mut().insert(peer);
            } else {
                return self.receipts_later();
            }
        }
    }

    // Start the countdown of timed messages read here on our other devices.
    async fn flush_reads(
        &self,
        unread: &mut crate::unread::Unread,
        manager: &Device,
        online: &tokio::sync::watch::Receiver<bool>,
    ) {
        if self.syncing.get() {
            return;
        }
        let reads = match unread.pending_reads().await {
            Ok(reads) if reads.is_empty() => return,
            Ok(reads) => reads.into_iter().take(100).collect::<Vec<_>>(),
            Err(_) => return self.receipts_later(),
        };
        if self.pending.len() >= 28 {
            return self.receipts_later();
        }
        let mut device = manager.clone();
        let online = online.clone();
        let me = Thread::Contact(manager.registration_data().service_ids.aci().into());
        let command = Command::ReadSync {
            reads: reads.clone(),
        };
        let job = async move {
            if !*online.borrow() {
                return Err(OFFLINE);
            }
            network(&mut device, &me, command).await
        };
        if self.queue(Reply::Reads(reads), JobKind::Send, job).is_ok() {
            self.syncing.set(true);
        } else {
            self.receipts_later();
        }
    }

    async fn reads_done(
        &self,
        unread: &mut crate::unread::Unread,
        reads: Vec<(Aci, u64)>,
        result: Result<Value>,
    ) {
        self.syncing.set(false);
        let stored = match result {
            Ok(_) => {
                self.backoff.set(0);
                // More may have been read in the meantime.
                self.receipts_now();
                unread.clear_reads(&reads).await
            }
            Err(OFFLINE) => Ok(()),
            Err(_) => {
                self.receipts_later();
                unread.fail_reads(&reads).await
            }
        };
        if stored.is_err() {
            self.receipts_later();
        }
    }

    async fn receipts_done(
        &self,
        unread: &mut crate::unread::Unread,
        peer: ServiceId,
        timestamps: Vec<u64>,
        result: Result<Value>,
    ) {
        self.sending.borrow_mut().remove(&peer);
        let stored = match result {
            Ok(_) => {
                self.backoff.set(0);
                // A read for this peer may have arrived during the send.
                // The previous flush skipped peers with a batch in flight.
                self.receipts_now();
                unread.clear_receipts(peer, &timestamps).await
            }
            // Going offline is not the peer's fault; retry on reconnect.
            Err(OFFLINE) => Ok(()),
            Err(_) => {
                self.receipts_later();
                unread.fail_receipts(peer, &timestamps).await
            }
        };
        if stored.is_err() {
            self.receipts_later();
        }
    }

    fn queue(
        &self,
        reply: Reply,
        lane: JobKind,
        job: impl Future<Output = Result<Value>> + 'static,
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

impl Inbox<'_> {
    async fn dispatch(
        &mut self,
        manager: &mut Device,
        online: &tokio::sync::watch::Receiver<bool>,
        jobs: &mut Jobs,
        req: crate::Request,
    ) -> Result<Option<Value>> {
        let ready = *online.borrow();
        let command = match req.command {
            Command::ReceiptPolicy { enabled } => {
                jobs.receipt_policy(self.unread, enabled).await?;
                return Ok(Some(Value::Null));
            }
            Command::MarkRead {
                chat,
                through,
                receipts,
            } => {
                let thread = self.lookup(&chat)?.clone();
                // Receipts are queued in the same transaction that clears
                // the unread rows, so neither a full network queue nor a
                // restart can lose them.
                let receipts =
                    receipts && jobs.receipts_enabled.get() && manager.settings().read_receipts;
                let read = self.unread.read_with(&thread, through, receipts).await?;
                if (receipts && !read.receipts.is_empty()) || !read.started.is_empty() {
                    jobs.receipts_now();
                }
                for (ts, author) in read.started {
                    if let Some(author) = ServiceId::parse_from_service_id_string(&author)
                        && let Some(event) = self.timer_event(&thread, ts, author).await?
                    {
                        emit(event);
                    }
                }
                return Ok(Some(Value::Null));
            }
            other => other,
        };
        let result = match command {
            Command::Refresh => self.refresh().await,
            Command::Info { chat } => self.info(&chat).await,
            Command::Message { chat, target } => {
                let thread = self.lookup(&chat)?.clone();
                let (ts, author) = target.parts()?;
                let row = self
                    .store
                    .lookup_message(&thread, ts, author)
                    .await
                    .map_err(|_| STORAGE)?
                    .ok_or("Message unavailable")?;
                let mut msg = self.describe(&thread, row).await?;
                self.add_feedback(&thread, std::slice::from_mut(&mut msg))
                    .await?;
                Ok(json!(msg))
            }
            Command::Search { chat, query } => {
                jobs.queue(
                    Reply::Request(Some(req.id)),
                    JobKind::Search,
                    self.search(&chat, query),
                )?;
                return Ok(None);
            }
            Command::History { chat, before } => {
                self.history(&chat, before, 50).await.map(Value::Array)
            }
            Command::Unlock { .. } => Err("Already unlocked"),
            Command::Unlink if !ready => Err("Wait until synchronization finishes"),
            Command::Unlink if jobs.has_sends() => Err("Wait for pending sends to finish"),
            Command::Unlink => {
                if matches!(
                    timeout(Duration::from_secs(30), manager.unlink_self()).await,
                    Ok(Ok(()))
                ) {
                    Ok(Value::Null)
                } else {
                    Err("Cannot unlink. Check linked devices on your phone")
                }
            }

            command @ (Command::CreateGroup { .. } | Command::UpdateGroup { .. }) => {
                if !ready {
                    return Err(OFFLINE);
                }
                let plan = self.group_plan(command)?;
                let device = manager.clone();
                let online = online.clone();
                jobs.queue(Reply::Group(req.id), JobKind::Send, async move {
                    if !*online.borrow() {
                        return Err(OFFLINE);
                    }
                    plan.execute(&device).await
                })?;
                return Ok(None);
            }
            command => {
                if !ready {
                    return Err("Wait until synchronization finishes");
                }
                let (chat, lane) = match &command {
                    Command::Send { chat, .. }
                    | Command::Activity { chat, .. }
                    | Command::ReadReceipts { chat, .. } => (chat, JobKind::Send),
                    Command::Preview { chat, .. }
                    | Command::OpenImage { chat, .. }
                    | Command::Download { chat, .. }
                    | Command::Avatar { chat } => (chat, JobKind::Transfer),
                    _ => unreachable!(),
                };
                let thread = self.lookup(chat)?.clone();
                let mut device = manager.clone();
                let online = online.clone();
                jobs.queue(Reply::Request(Some(req.id)), lane, async move {
                    if !*online.borrow() {
                        return Err(OFFLINE);
                    }
                    network(&mut device, &thread, command).await
                })?;
                return Ok(None);
            }
        };
        result.map(Some)
    }
}

pub async fn serve(
    mut manager: Device,
    mut input: Input,
    mut changes: UnboundedReceiver<Change>,
    unread: &mut crate::unread::Unread,
) -> Result<bool> {
    let mut inbox = Inbox {
        unread,
        store: manager.store().clone(),
        me: manager.registration_data().service_ids.aci(),
        threads: HashMap::new(),
        names: HashMap::new(),
    };
    let (tx, mut online) = tokio::sync::watch::channel(false);
    let receiver = receive(manager.clone(), tx);
    let commands = async {
        let mut jobs = Jobs::default();
        // Messages that ran out while we were locked must never be shown.
        inbox.store.0.expire_due(now()).await.map_err(|_| EXPIRY)?;
        let mut warned = false;
        emit(inbox.refresh_event().await);
        loop {
            if *online.borrow() && jobs.receipts_due() {
                jobs.flush_receipts(inbox.unread, &manager, &online).await;
                jobs.flush_reads(inbox.unread, &manager, &online).await;
            }
            let wait = match inbox.expire(now()).await {
                Ok(due) => {
                    warned = false;
                    nap(due, now())
                }
                Err(message) => {
                    if !std::mem::replace(&mut warned, true) {
                        emit(json!({"event":"warning","message":message}));
                    }
                    Some(Duration::from_secs(30))
                }
            };
            let due = jobs.due.get();
            tokio::select! {
                Ok(()) = online.changed() => {
                    if *online.borrow() {
                        jobs.receipts_now();
                        emit(inbox.refresh_event().await);
                    }
                }
                () = tokio::time::sleep_until(due.unwrap_or_else(tokio::time::Instant::now)),
                    if due.is_some_and(|_| *online.borrow()) => {}
                () = tokio::time::sleep(wait.unwrap_or_default()), if wait.is_some() => {}
                Some((done, result)) = jobs.pending.next(), if !jobs.pending.is_empty() => {
                    match done {
                        Reply::Request(Some(id)) => reply(id, result),
                        Reply::Group(id) => {
                            // Publish new IDs and any intervening server edits before the callback.
                            emit(inbox.refresh_event().await);
                            reply(id, result);
                        }
                        Reply::Request(None) => {}
                        Reply::Receipts(peer, timestamps) => {
                            jobs.receipts_done(inbox.unread, peer, timestamps, result).await;
                        }
                        Reply::Reads(reads) => {
                            jobs.reads_done(inbox.unread, reads, result).await;
                        }
                    }
                }
                Some(change) = changes.recv() => {
                    // A late original may already be past a synced deadline.
                    if matches!(change, Change::Message { fresh: true, .. }) {
                        inbox.expire(now()).await?;
                    }
                    if let Err(message) = inbox.changed(change).await {
                        emit(json!({"event":"warning","message":message}));
                    }
                }
                request = input.recv() => {
                    let Some(req) = request else {return Ok(false)};
                    let unlink = matches!(req.command,Command::Unlink);
                    let id = req.id;
                    // The computer may have slept since the last check. The
                    // loop reports a failure on its next round.
                    let _ = inbox.expire(now()).await;
                    let result = match inbox.dispatch(&mut manager, &online, &mut jobs, req).await {
                        Ok(None) => continue,
                        Ok(Some(value)) => Ok(value),
                        Err(error) => Err(error),
                    };
                    let done = unlink && result.is_ok();
                    reply(id,result);
                    if done {return Ok(true)}
                }
            }
        }
    };
    tokio::select! {
        result = receiver => result,
        result = commands => result,
    }
}

#[cfg(test)]
mod tests;
