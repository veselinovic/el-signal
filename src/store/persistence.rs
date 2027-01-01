// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::{Change, ChatStore, Error, payload};
use crate::database::Expiry;
use presage::{
    libsignal_service::{
        content::{Content, ContentBody},
        protocol::ServiceId,
    },
    proto::{DataMessage, SyncMessage, sync_message},
    store::{ContentsStore, Thread},
};

// Retain text and attachment pointers for explicit downloads.
// Never retain quoted text, even when the reply itself has no timer.
fn text(data: &DataMessage) -> Option<String> {
    let body = data.body().to_owned();
    (!body.is_empty() || !data.attachments.is_empty()).then_some(body)
}

impl ChatStore {
    pub(super) async fn persist_message(
        &self,
        thread: &Thread,
        mut content: Content,
    ) -> Result<(), Error> {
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

    pub(super) async fn remove_message(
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

    pub(super) async fn phone_deletes(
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
}
