// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Application-owned message writes share Presage's SQLCipher database.
//! Keep its message columns readable by Presage and extend identity with the sender.
pub mod polls;
use presage::{
    libsignal_service::{
        content::Content,
        prelude::Uuid,
        protocol::ServiceId,
        zkgroup::groups::{GroupMasterKey, GroupSecretParams},
    },
    proto,
    store::{Store, Thread},
};
use presage_store_sqlite::{
    OnNewIdentity, SqliteConnectOptions, SqliteStore, SqliteStoreError as Error,
};
use prost::Message;
use sqlx::{SqliteConnection, SqlitePool, sqlite::SqlitePoolOptions};
use std::{ops::Deref, path::Path, sync::Arc, time::Duration};
use tokio::sync::Mutex;

// Presage stores a UUID without the ACI/PNI discriminator. For pre-upgrade
// threads recover it from a matching incoming author or sent destination.
pub fn direct_thread(uuid: Uuid, peer: Option<&str>, sender: &str, destination: &str) -> Thread {
    let id = [peer, Some(sender), Some(destination)]
        .into_iter()
        .flatten()
        .filter_map(ServiceId::parse_from_service_id_string)
        .find(|id| id.raw_uuid() == uuid)
        .unwrap_or_else(|| ServiceId::Aci(uuid.into()));
    Thread::Contact(id)
}

// A message's own timer in seconds, and when its countdown began if known.
#[derive(Clone, Copy)]
pub struct Expiry {
    pub secs: u32,
    pub start: Option<i64>,
}

#[derive(Clone)]
pub struct Database {
    pub presage: SqliteStore,
    messages: SqlitePool,
    pub contact_writes: Arc<Mutex<()>>,
    pub group_writes: Arc<Mutex<()>>,
}

impl Deref for Database {
    type Target = SqliteStore;
    fn deref(&self) -> &Self::Target {
        &self.presage
    }
}

impl Database {
    pub async fn open(path: &Path, key: &str) -> Result<Self, Error> {
        // Use literal filenames on every connection. Presage's URL constructor
        // would percent-decode a different path from the one we locked.
        let options = SqliteConnectOptions::new()
            .filename(path)
            .foreign_keys(true)
            .busy_timeout(Duration::from_secs(5))
            .pragma("key", format!("'{}'", key.replace('\'', "''")))
            // Overwrite expired messages instead of leaving them in free pages.
            .pragma("secure_delete", "ON");
        let presage = SqliteStore::open_with_options(
            options.clone().create_if_missing(true),
            OnNewIdentity::Reject,
        )
        .await?;
        let messages = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options)
            .await?;
        let mut tx = messages.begin_with("BEGIN IMMEDIATE").await?;
        // Check the actual layout before rebuilding or using message history.
        // The legacy Presage key was (ts,thread_id). Our key also includes
        // the author, with thread_id first for paged conversation reads.
        let layout = sqlx::query_as::<_, (String, i64)>(
            "SELECT name,pk FROM pragma_table_xinfo('thread_messages') ORDER BY cid",
        )
        .fetch_all(&mut *tx)
        .await?;
        const COLUMNS: [&str; 14] = [
            "ts",
            "thread_id",
            "sender_service_id",
            "sender_device_id",
            "destination_service_id",
            "needs_receipt",
            "unidentified_sender",
            "content_body",
            "was_plaintext",
            "server_ts",
            "pni_verified",
            "el_signal_edit_ts",
            "el_signal_expire_secs",
            "el_signal_expire_start",
        ];
        let primary_key = match layout.len() {
            11 => [1, 2, 0],
            12 | 14 => [2, 1, 3],
            _ => return Err(Error::InvalidFormat),
        };
        for (index, (name, pk)) in layout.iter().enumerate() {
            if name != COLUMNS[index] || *pk != primary_key.get(index).copied().unwrap_or(0) {
                return Err(Error::InvalidFormat);
            }
        }
        if layout.len() == 11 {
            sqlx::raw_sql(include_str!("message_identity.sql"))
                .execute(&mut *tx)
                .await?;
        }
        let upgrade = layout.len() < COLUMNS.len();
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS el_signal_ballot (
                thread_id INTEGER NOT NULL, ts INTEGER NOT NULL, author TEXT NOT NULL,
                actor TEXT NOT NULL, version INTEGER NOT NULL, mask INTEGER NOT NULL,
                PRIMARY KEY(thread_id,ts,author,actor),
                FOREIGN KEY(thread_id,ts,author)
                    REFERENCES thread_messages(thread_id,ts,sender_service_id)
                    ON DELETE CASCADE
             );
             CREATE TABLE IF NOT EXISTS el_signal_deleted (
                thread_id INTEGER NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
                ts INTEGER NOT NULL, author TEXT NOT NULL,
                PRIMARY KEY(thread_id,ts,author)
             );
             CREATE TABLE IF NOT EXISTS el_signal_pending_edit (
                thread_id INTEGER NOT NULL REFERENCES threads(id) ON DELETE CASCADE,
                ts INTEGER NOT NULL, author TEXT NOT NULL,
                edit_ts INTEGER NOT NULL, body BLOB NOT NULL,
                received INTEGER NOT NULL DEFAULT (unixepoch()),
                PRIMARY KEY(thread_id,ts,author)
             );
             DELETE FROM el_signal_pending_edit WHERE received < unixepoch('now', '-7 days');
             CREATE TABLE IF NOT EXISTS el_signal_self (
                id INTEGER PRIMARY KEY CHECK(id=1), aci TEXT NOT NULL
             );
             CREATE TABLE IF NOT EXISTS el_signal_read_sync (
                author TEXT NOT NULL, ts INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(author, ts)
             );
             CREATE TABLE IF NOT EXISTS el_signal_early_read (
                author TEXT NOT NULL, ts INTEGER NOT NULL, read_at INTEGER NOT NULL,
                received INTEGER NOT NULL DEFAULT (unixepoch()), PRIMARY KEY(author,ts)
             );
             DELETE FROM el_signal_early_read WHERE received < unixepoch('now', '-7 days');
             CREATE TABLE IF NOT EXISTS el_signal_peer (
                thread_id INTEGER PRIMARY KEY REFERENCES threads(id) ON DELETE CASCADE,
                service_id TEXT NOT NULL
             );",
        )
        .execute(&mut *tx)
        .await?;
        if upgrade {
            sqlx::raw_sql(
                "ALTER TABLE thread_messages ADD COLUMN el_signal_expire_secs INTEGER;
                 ALTER TABLE thread_messages ADD COLUMN el_signal_expire_start INTEGER;
                 ALTER TABLE el_signal_pending_edit ADD COLUMN expire_secs INTEGER;
                 CREATE INDEX el_signal_deadline
                    ON thread_messages(el_signal_expire_start + el_signal_expire_secs * 1000)
                    WHERE el_signal_expire_start IS NOT NULL;",
            )
            .execute(&mut *tx)
            .await?;
        }
        tx.commit().await?;
        Ok(Self {
            presage,
            messages,
            contact_writes: Default::default(),
            group_writes: Default::default(),
        })
    }

    pub async fn close(&self) -> Result<(), Error> {
        self.messages.close().await;
        self.presage.close().await
    }

    async fn thread_id(db: &mut SqliteConnection, thread: &Thread) -> Result<i64, Error> {
        let (user, group) = crate::unread::keys(thread);
        let id = sqlx::query_scalar(
            "INSERT INTO threads(recipient_id, group_master_key) VALUES (?,?)
             ON CONFLICT DO UPDATE SET id=id RETURNING id",
        )
        .bind(user)
        .bind(group)
        .fetch_one(&mut *db)
        .await?;
        if let Thread::Contact(peer) = thread {
            sqlx::query("INSERT OR IGNORE INTO el_signal_peer VALUES (?,?)")
                .bind(id)
                .bind(peer.service_id_string())
                .execute(db)
                .await?;
        }
        Ok(id)
    }

    // Phone sync identifies groups by their public ID. Include history for
    // groups whose membership record is unavailable.
    pub async fn deletion_group(&self, id: &[u8]) -> Result<Option<Thread>, Error> {
        let keys = sqlx::query_scalar::<_, Vec<u8>>(
            "SELECT master_key FROM groups UNION
             SELECT group_master_key FROM threads WHERE group_master_key IS NOT NULL",
        )
        .fetch_all(&self.messages)
        .await?;
        for bytes in keys {
            let key = bytes.try_into().map_err(|_| Error::InvalidFormat)?;
            let params = GroupSecretParams::derive_from_master_key(GroupMasterKey::new(key));
            if params.get_group_identifier().as_slice() == id {
                return Ok(Some(Thread::Group(key)));
            }
        }
        Ok(None)
    }

    // Legacy deletion requests can supply only sender and timestamp.
    // Never pick an arbitrary conversation when more than one matches.
    pub async fn deletion_thread(
        &self,
        sender: ServiceId,
        ts: u64,
    ) -> Result<Option<Thread>, Error> {
        let author = sender.service_id_string();
        type Target = (Option<Uuid>, Option<Vec<u8>>, Option<String>, String);
        let rows = sqlx::query_as::<_, Target>(
            "SELECT t.recipient_id,t.group_master_key,p.service_id,m.destination_service_id
             FROM thread_messages m JOIN threads t ON t.id=m.thread_id
             LEFT JOIN el_signal_peer p ON p.thread_id=t.id
             WHERE m.sender_service_id=? AND m.ts=? LIMIT 2",
        )
        .bind(&author)
        .bind(Self::timestamp(ts)?)
        .fetch_all(&self.messages)
        .await?;
        match rows.as_slice() {
            [(Some(uuid), None, peer, destination)] => Ok(Some(direct_thread(
                *uuid,
                peer.as_deref(),
                &author,
                destination,
            ))),
            [(None, Some(key), _, _)] => Ok(Some(Thread::Group(
                key.as_slice()
                    .try_into()
                    .map_err(|_| Error::InvalidFormat)?,
            ))),
            [_] => Err(Error::InvalidFormat),
            _ => Ok(None),
        }
    }

    pub async fn tombstone(
        &self,
        thread: &Thread,
        ts: u64,
        author: ServiceId,
    ) -> Result<bool, Error> {
        let ts = i64::try_from(ts).map_err(|_| Error::InvalidFormat)?;
        let mut tx = self.messages.begin_with("BEGIN IMMEDIATE").await?;
        let id = Self::thread_id(&mut tx, thread).await?;
        let author = author.service_id_string();
        // A delete can arrive before the corresponding message.
        sqlx::query("INSERT OR IGNORE INTO el_signal_deleted VALUES (?,?,?)")
            .bind(id)
            .bind(ts)
            .bind(&author)
            .execute(&mut *tx)
            .await?;
        sqlx::query("DELETE FROM el_signal_pending_edit WHERE thread_id=? AND ts=? AND author=?")
            .bind(id)
            .bind(ts)
            .bind(&author)
            .execute(&mut *tx)
            .await?;
        let deleted = sqlx::query(
            "DELETE FROM thread_messages WHERE thread_id=? AND ts=? AND sender_service_id=?",
        )
        .bind(id)
        .bind(ts)
        .bind(author)
        .execute(&mut *tx)
        .await?
        .rows_affected();
        tx.commit().await?;
        Ok(deleted != 0)
    }

    // Remove every message whose countdown ended by `now` (in milliseconds).
    // The tombstones hold no content and stop replays and late edits.
    pub async fn expire_due(&self, now: i64) -> Result<Vec<(Thread, u64, ServiceId)>, Error> {
        if self.next_expiry().await?.is_none_or(|due| due > now) {
            return Ok(vec![]);
        }
        let mut tx = self.messages.begin_with("BEGIN IMMEDIATE").await?;
        type Due = (
            i64,
            Option<Uuid>,
            Option<Vec<u8>>,
            Option<String>,
            i64,
            String,
            String,
        );
        let rows = sqlx::query_as::<_, Due>(
            "SELECT m.thread_id,t.recipient_id,t.group_master_key,p.service_id,
                    m.ts,m.sender_service_id,m.destination_service_id
             FROM thread_messages m JOIN threads t ON t.id=m.thread_id
             LEFT JOIN el_signal_peer p ON p.thread_id=t.id
             WHERE m.el_signal_expire_start IS NOT NULL
               AND m.el_signal_expire_start + m.el_signal_expire_secs * 1000 <= ?",
        )
        .bind(now)
        .fetch_all(&mut *tx)
        .await?;
        let mut gone = Vec::with_capacity(rows.len());
        for (id, user, group, peer, ts, author, destination) in rows {
            sqlx::query("INSERT OR IGNORE INTO el_signal_deleted VALUES (?,?,?)")
                .bind(id)
                .bind(ts)
                .bind(&author)
                .execute(&mut *tx)
                .await?;
            sqlx::query(
                "DELETE FROM thread_messages WHERE thread_id=? AND ts=? AND sender_service_id=?",
            )
            .bind(id)
            .bind(ts)
            .bind(&author)
            .execute(&mut *tx)
            .await?;
            // A row we cannot describe must still disappear.
            let thread = match (user, group) {
                (Some(uuid), None) => direct_thread(uuid, peer.as_deref(), &author, &destination),
                (None, Some(key)) => match key.try_into() {
                    Ok(key) => Thread::Group(key),
                    Err(_) => continue,
                },
                _ => continue,
            };
            if let (Ok(ts), Some(author)) = (
                ts.try_into(),
                ServiceId::parse_from_service_id_string(&author),
            ) {
                gone.push((thread, ts, author));
            }
        }
        sqlx::query(
            "DELETE FROM el_signal_pending_edit WHERE (received + expire_secs) * 1000 <= ?",
        )
        .bind(now)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(gone)
    }

    // When the next message, or edit without its original, has to disappear.
    pub async fn next_expiry(&self) -> Result<Option<i64>, Error> {
        Ok(sqlx::query_scalar(
            "SELECT MIN(due) FROM (
                SELECT MIN(el_signal_expire_start + el_signal_expire_secs * 1000) AS due
                FROM thread_messages WHERE el_signal_expire_start IS NOT NULL
                UNION ALL
                SELECT MIN((received + expire_secs) * 1000) FROM el_signal_pending_edit)",
        )
        .fetch_one(&self.messages)
        .await?)
    }

    // Presage converts stored timestamps back to DateTime on every read.
    fn timestamp(ts: u64) -> Result<i64, Error> {
        let ts = i64::try_from(ts).map_err(|_| Error::InvalidFormat)?;
        chrono::DateTime::from_timestamp_millis(ts).ok_or(Error::InvalidFormat)?;
        Ok(ts)
    }

    pub async fn discard_pending_edit(
        &self,
        thread: &Thread,
        ts: u64,
        author: ServiceId,
    ) -> Result<(), Error> {
        let (user, group) = crate::unread::keys(thread);
        sqlx::query(
            "DELETE FROM el_signal_pending_edit WHERE ts=? AND author=? AND thread_id=(
                SELECT id FROM threads WHERE recipient_id=? OR group_master_key=?)",
        )
        .bind(Self::timestamp(ts)?)
        .bind(author.service_id_string())
        .bind(user)
        .bind(group)
        .execute(&self.messages)
        .await?;
        Ok(())
    }

    // Only sanitized DataMessages reach this point. The reply reference and the
    // timer belong to the original even if the edit arrived before it.
    fn edited_body(original: &[u8], edit: &[u8]) -> Result<Vec<u8>, Error> {
        use proto::content::Content::DataMessage;
        let original = proto::Content::decode(original).map_err(|_| Error::InvalidFormat)?;
        let mut edit = proto::Content::decode(edit).map_err(|_| Error::InvalidFormat)?;
        let (Some(DataMessage(original)), Some(DataMessage(data))) =
            (original.content, &mut edit.content)
        else {
            return Err(Error::InvalidFormat);
        };
        if original.poll_create.is_some() {
            return Ok(proto::Content {
                content: Some(DataMessage(original)),
                ..Default::default()
            }
            .encode_to_vec());
        }
        data.quote = original.quote;
        data.expire_timer = original.expire_timer;
        Ok(edit.encode_to_vec())
    }

    async fn save_edit(
        db: &mut SqliteConnection,
        id: i64,
        ts: i64,
        author: &str,
        edit_ts: i64,
        body: &[u8],
        timer: Option<u32>,
    ) -> Result<bool, Error> {
        if edit_ts <= ts {
            return Ok(false);
        }
        let previous: Option<(Vec<u8>, Option<i64>)> = sqlx::query_as(
            "SELECT content_body,el_signal_edit_ts FROM thread_messages
             WHERE thread_id=? AND ts=? AND sender_service_id=?",
        )
        .bind(id)
        .bind(ts)
        .bind(author)
        .fetch_optional(&mut *db)
        .await?;
        if let Some((original, version)) = previous {
            if version.is_some_and(|v| v >= edit_ts) {
                return Ok(false);
            }
            sqlx::query(
                "UPDATE thread_messages SET content_body=?, el_signal_edit_ts=?
                 WHERE thread_id=? AND ts=? AND sender_service_id=?",
            )
            .bind(Self::edited_body(&original, body)?)
            .bind(edit_ts)
            .bind(id)
            .bind(ts)
            .bind(author)
            .execute(db)
            .await?;
            return Ok(true);
        }

        // These edits have no timeline or unread entry. Bound the backlog
        // because an original from before linking might never arrive.
        sqlx::query(
            "INSERT INTO el_signal_pending_edit(thread_id,ts,author,edit_ts,body,expire_secs)
             SELECT ?1,?2,?3,?4,?5,?6 WHERE NOT EXISTS (
                SELECT 1 FROM el_signal_deleted WHERE thread_id=?1 AND ts=?2 AND author=?3)
             ON CONFLICT(thread_id,ts,author) DO UPDATE SET
                edit_ts=excluded.edit_ts, body=excluded.body, received=excluded.received,
                expire_secs=excluded.expire_secs
             WHERE excluded.edit_ts > edit_ts",
        )
        .bind(id)
        .bind(ts)
        .bind(author)
        .bind(edit_ts)
        .bind(body)
        .bind(timer)
        .execute(&mut *db)
        .await?;
        sqlx::query(
            "DELETE FROM el_signal_pending_edit WHERE received < unixepoch('now', '-7 days')
             OR rowid IN (SELECT rowid FROM el_signal_pending_edit
                          ORDER BY received DESC, rowid DESC LIMIT -1 OFFSET 1024)",
        )
        .execute(db)
        .await?;
        Ok(false)
    }

    pub async fn write_message(
        &self,
        thread: &Thread,
        content: &Content,
        ts: u64,
        edit: Option<u64>,
        expiry: Option<Expiry>,
    ) -> Result<bool, Error> {
        let ts = Self::timestamp(ts)?;
        let timer = expiry.map(|e| e.secs);
        let mut tx = self.messages.begin_with("BEGIN IMMEDIATE").await?;
        let id = Self::thread_id(&mut tx, thread).await?;
        let meta = &content.metadata;
        let author = meta.sender.service_id_string();
        let mut body = content.body.clone().into_proto().encode_to_vec();
        let changed = if let Some(edit_ts) = edit {
            Self::save_edit(
                &mut tx,
                id,
                ts,
                &author,
                Self::timestamp(edit_ts)?,
                &body,
                timer,
            )
            .await?
        } else {
            // A read sync can arrive before its message. Consume it under
            // the same write lock as the insert, including for untimed rows.
            let early_read: Option<i64> = sqlx::query_scalar(
                "DELETE FROM el_signal_early_read WHERE author=? AND ts=? RETURNING read_at",
            )
            .bind(&author)
            .bind(ts)
            .fetch_optional(&mut *tx)
            .await?;
            let pending: Option<(i64, Vec<u8>, bool)> = sqlx::query_as(
                "DELETE FROM el_signal_pending_edit WHERE thread_id=? AND ts=? AND author=?
                 RETURNING edit_ts, body, received >= unixepoch('now', '-7 days')
                    AND (expire_secs IS NULL OR received + expire_secs > unixepoch())",
            )
            .bind(id)
            .bind(ts)
            .bind(&author)
            .fetch_optional(&mut *tx)
            .await?;
            let mut version = None;
            if let Some((edit_ts, edit, true)) = pending {
                body = Self::edited_body(&body, &edit)?;
                version = Some(edit_ts);
            }
            sqlx::query(
                "INSERT INTO thread_messages(thread_id,ts,sender_service_id,sender_device_id,
                 destination_service_id,needs_receipt,unidentified_sender,content_body,
                 was_plaintext,server_ts,pni_verified,el_signal_edit_ts,
                 el_signal_expire_secs,el_signal_expire_start)
                 SELECT ?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,
                    -- Our own messages count from sending, others from reading.
                    -- A clock running ahead must not extend a message's life.
                    CASE WHEN ?13 IS NOT NULL THEN MIN(?15, COALESCE(?14,
                        CASE WHEN ?3=(SELECT aci FROM el_signal_self WHERE id=1) THEN ?2 END)) END
                 WHERE NOT EXISTS (
                     SELECT 1 FROM el_signal_deleted WHERE thread_id=?1 AND ts=?2 AND author=?3
                 )
                 ON CONFLICT(thread_id,ts,sender_service_id) DO NOTHING",
            )
            .bind(id)
            .bind(ts)
            .bind(author)
            .bind(u8::from(meta.sender_device))
            .bind(meta.destination.service_id_string())
            .bind(meta.needs_receipt)
            .bind(meta.unidentified_sender)
            .bind(body)
            .bind(meta.was_plaintext)
            .bind(meta.server_timestamp.timestamp_millis())
            .bind(meta.pni_verified.as_ref().map(|p| p.service_id_string()))
            .bind(version)
            .bind(timer)
            .bind(expiry.and_then(|e| e.start).or(early_read))
            .bind(chrono::Utc::now().timestamp_millis())
            .execute(&mut *tx)
            .await?
            .rows_affected()
                != 0
        };
        tx.commit().await?;
        Ok(changed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use presage::{
        proto::{DataMessage, EditMessage},
        store::ContentsStore,
    };

    #[tokio::test]
    async fn pending_edits_respect_retention_and_deletions() {
        let dir = tempfile::tempdir().unwrap();
        let store = crate::tests::fixture(dir.path()).await;
        let mut edit = crate::tests::sample();
        let author = edit.metadata.sender;
        let thread = Thread::Contact(author);
        edit.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
        edit.body = EditMessage {
            target_sent_timestamp: Some(1000),
            data_message: Some(DataMessage {
                body: Some("pending".into()),
                ..Default::default()
            }),
        }
        .into();
        let count = || async {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM el_signal_pending_edit")
                .fetch_one(&store.0.messages)
                .await
                .unwrap()
        };
        for data in [
            DataMessage {
                is_view_once: Some(true),
                ..Default::default()
            },
            DataMessage {
                is_view_once: Some(true),
                expire_timer: Some(30),
                ..Default::default()
            },
        ] {
            store.save_message(&thread, edit.clone()).await.unwrap();
            assert_eq!(count().await, 1);
            let mut excluded = crate::tests::sample();
            excluded.body = data.into();
            store.save_message(&thread, excluded).await.unwrap();
            assert_eq!(count().await, 0);
        }
        store
            .clone()
            .update_expire_timer(&thread, 0, 2)
            .await
            .unwrap();
        store.save_message(&thread, edit.clone()).await.unwrap();
        assert_eq!(count().await, 1);
        store.0.tombstone(&thread, 1000, author).await.unwrap();
        assert_eq!(count().await, 0);
        store.save_message(&thread, edit.clone()).await.unwrap();
        assert_eq!(count().await, 0);

        let group = Thread::Group([8; 32]);
        store.save_message(&group, edit).await.unwrap();
        assert_eq!(count().await, 1);
        sqlx::query("UPDATE el_signal_pending_edit SET received=0")
            .execute(&store.0.messages)
            .await
            .unwrap();
        store
            .save_message(&group, crate::tests::sample())
            .await
            .unwrap();
        assert_eq!(count().await, 0);
        let saved = store.message(&group, 1000).await.unwrap().unwrap();
        let presage::libsignal_service::content::ContentBody::DataMessage(data) = saved.body else {
            panic!("expected original data message")
        };
        assert_eq!(data.body(), "first message");
        assert_eq!(data.timestamp, Some(1000));
    }
}
