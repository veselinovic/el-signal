// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Local read state in the same SQLCipher file as Presage. The triggers depend
//! on the presage-store-sqlite schema checked at startup and run in its write transaction.
use crate::Result;
use presage::{
    libsignal_service::{
        prelude::Uuid,
        protocol::{Aci, ServiceId},
    },
    store::Thread,
};
use prost::Message;
use sqlx::{ConnectOptions, Connection, SqliteConnection, sqlite::SqliteConnectOptions};
use std::{collections::HashMap, path::Path, time::Duration};

const ERROR: &str = "Cannot access local message metadata";
pub const RECEIPT_ATTEMPTS: i64 = 8;

pub struct Unread(SqliteConnection);

// Apply backoff only if at least one item from this batch still needs delivery.
pub enum BatchState {
    Cleared,
    Pending,
}

pub(crate) fn keys(thread: &Thread) -> (Option<Uuid>, Option<&[u8]>) {
    match thread {
        Thread::Contact(user) => (Some(user.raw_uuid()), None),
        Thread::Group(key) => (None, Some(key.as_slice())),
    }
}

// Seconds and countdown start of timed messages, by timestamp and author.
pub type Timers = HashMap<(i64, String), (i64, Option<i64>)>;

// The outcome of reading a chat: direct messages that can be receipted, and
// timed messages (timestamp and author) whose countdown has just begun.
pub struct Read {
    pub receipts: Vec<u64>,
    pub started: Vec<(i64, String)>,
}

type ThreadKey = (Option<Uuid>, Option<Vec<u8>>);
type LatestRow = (i64, String, Vec<u8>);

pub struct LatestMessages(HashMap<ThreadKey, LatestRow>);

impl LatestMessages {
    pub fn get(
        &self,
        thread: &Thread,
    ) -> Result<Option<(i64, ServiceId, presage::proto::DataMessage)>> {
        let (user, group) = keys(thread);
        let Some((ts, sender, bytes)) = self.0.get(&(user, group.map(<[u8]>::to_vec))) else {
            return Ok(None);
        };
        let sender = ServiceId::parse_from_service_id_string(sender).ok_or(ERROR)?;
        let body = presage::proto::Content::decode(bytes.as_slice()).map_err(|_| ERROR)?;
        match body.content {
            Some(presage::proto::content::Content::DataMessage(data)) => {
                Ok(Some((*ts, sender, data)))
            }
            _ => Ok(None),
        }
    }
}

impl Unread {
    pub async fn open(path: &Path, key: &str, me: Aci) -> Result<Self> {
        let mut db = SqliteConnectOptions::new()
            .filename(path)
            .busy_timeout(Duration::from_secs(5))
            .connect()
            .await
            .map_err(|_| ERROR)?;
        {
            let mut handle = db.lock_handle().await.map_err(|_| ERROR)?;
            let len = i32::try_from(key.len()).map_err(|_| ERROR)?;
            // SAFETY: SQLx holds the live connection exclusively and SQLCipher
            // consumes the borrowed bytes synchronously, without a PRAGMA string.
            let rc = unsafe {
                libsqlite3_sys::sqlite3_key(
                    handle.as_raw_handle().as_ptr(),
                    key.as_ptr().cast(),
                    len,
                )
            };
            if rc != libsqlite3_sys::SQLITE_OK {
                return Err(ERROR);
            }
        }
        let mut tx = db.begin_with("BEGIN IMMEDIATE").await.map_err(|_| ERROR)?;
        // Validate even if a migration renamed columns in existing triggers.
        sqlx::query(
            "SELECT t.id, t.recipient_id, t.group_master_key, m.ts, m.sender_service_id, m.content_body
            FROM threads t JOIN thread_messages m ON m.thread_id=t.id LIMIT 0",
        )
        .execute(&mut *tx)
        .await
        .map_err(|_| "Incompatible Presage schema for unread counts")?;
        sqlx::raw_sql(
            "CREATE TABLE IF NOT EXISTS el_signal_receipt (
                peer TEXT NOT NULL, ts INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(peer, ts)
             );
             DROP TRIGGER IF EXISTS el_signal_arrival;
             DROP TRIGGER IF EXISTS el_signal_removal;
             CREATE TRIGGER el_signal_arrival AFTER INSERT ON thread_messages
             WHEN NEW.sender_service_id <> (SELECT aci FROM el_signal_self WHERE id=1)
             BEGIN
                INSERT INTO el_signal_unread(thread_id,ts,author)
                VALUES(NEW.thread_id,NEW.ts,NEW.sender_service_id);
             END;
             CREATE TRIGGER el_signal_removal AFTER DELETE ON thread_messages
             BEGIN
                DELETE FROM el_signal_unread WHERE thread_id=OLD.thread_id AND ts=OLD.ts AND author=OLD.sender_service_id;
                DELETE FROM el_signal_feedback WHERE thread_id=OLD.thread_id AND ts=OLD.ts AND author=OLD.sender_service_id;
             END;",
        )
        .execute(&mut *tx).await.map_err(|_| ERROR)?;
        sqlx::query("INSERT OR REPLACE INTO el_signal_self(id, aci) VALUES(1, ?)")
            .bind(ServiceId::Aci(me).service_id_string())
            .execute(&mut *tx)
            .await
            .map_err(|_| ERROR)?;
        tx.commit().await.map_err(|_| ERROR)?;
        Ok(Self(db))
    }

    pub async fn latest_messages(&mut self) -> Result<LatestMessages> {
        // One indexed seek per thread in a single statement. Only fetch
        // the winning payload, and decode only chats visible in the inbox.
        let rows = sqlx::query_as::<_, (Option<Uuid>, Option<Vec<u8>>, i64, String, Vec<u8>)>(
            "SELECT t.recipient_id,t.group_master_key,m.ts,m.sender_service_id,m.content_body
             FROM threads t CROSS JOIN thread_messages m ON m.thread_id=t.id
               AND m.rowid=(SELECT rowid FROM thread_messages WHERE thread_id=t.id ORDER BY ts DESC,sender_service_id DESC LIMIT 1)",
        )
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        Ok(LatestMessages(
            rows.into_iter()
                .map(|(user, group, ts, sender, bytes)| ((user, group), (ts, sender, bytes)))
                .collect(),
        ))
    }

    pub async fn active_contacts(&mut self) -> Result<Vec<Thread>> {
        // New writes preserve the ACI/PNI discriminator explicitly. For older
        // conversations use the last incoming author, or the sent destination.
        let rows = sqlx::query_as::<_, (Uuid, Option<String>, String, String)>(
            "SELECT t.recipient_id,p.service_id,m.sender_service_id,m.destination_service_id
             FROM threads t LEFT JOIN el_signal_peer p ON p.thread_id=t.id
             JOIN thread_messages m ON m.rowid=(
                 SELECT rowid FROM thread_messages WHERE thread_id=t.id
                 ORDER BY ts DESC LIMIT 1)
             WHERE t.recipient_id IS NOT NULL",
        )
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        Ok(rows
            .into_iter()
            .map(|(uuid, peer, sender, destination)| {
                crate::database::direct_thread(uuid, peer.as_deref(), &sender, &destination)
            })
            .collect())
    }

    pub async fn counts(&mut self) -> Result<HashMap<Thread, (i64, i64)>> {
        // Presage stores only a UUID in threads. The sender on an unread
        // direct message also carries the ACI/PNI discriminator.
        let rows = sqlx::query_as::<_, (Option<Uuid>, Option<Vec<u8>>, String, i64, i64)>(
            "SELECT t.recipient_id, t.group_master_key, m.sender_service_id, COUNT(*), MAX(u.seq)
             FROM el_signal_unread u JOIN threads t ON t.id=u.thread_id
             JOIN thread_messages m ON m.thread_id=u.thread_id AND m.ts=u.ts AND m.sender_service_id=u.author
             GROUP BY u.thread_id",
        )
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        rows.into_iter()
            .map(|(user, group, sender, count, through)| {
                let thread = match (user, group) {
                    (Some(uuid), None) => {
                        let id = ServiceId::parse_from_service_id_string(&sender)
                            .filter(|id| id.raw_uuid() == uuid)
                            .ok_or(ERROR)?;
                        Thread::Contact(id)
                    }
                    (None, Some(key)) => Thread::Group(key.try_into().map_err(|_| ERROR)?),
                    _ => return Err(ERROR),
                };
                Ok((thread, (count, through)))
            })
            .collect()
    }

    pub async fn snapshot(&mut self, thread: &Thread) -> Result<(i64, i64)> {
        let (user, group) = keys(thread);
        sqlx::query_as(
            "SELECT COUNT(*), COALESCE(MAX(seq),0) FROM el_signal_unread
            WHERE thread_id=(SELECT id FROM threads WHERE recipient_id=? OR group_master_key=?)",
        )
        .bind(user)
        .bind(group)
        .fetch_one(&mut self.0)
        .await
        .map_err(|_| ERROR)
    }

    #[cfg(test)]
    pub async fn read(&mut self, thread: &Thread, through: i64) -> Result<Vec<u64>> {
        Ok(self.read_with(thread, through, false).await?.receipts)
    }

    // Clear unread arrivals and, when `queue` is set, record their read
    // receipts in the same transaction so a restart cannot lose them. Timed
    // messages start their countdown, which our other devices must hear about.
    pub async fn read_with(&mut self, thread: &Thread, through: i64, queue: bool) -> Result<Read> {
        let (user, group) = keys(thread);
        let peer = match thread {
            Thread::Contact(peer) => Some(peer.service_id_string()),
            Thread::Group(_) => None,
        };
        // Retrying is safe: the original sequence cutoff excludes arrivals
        // committed while we waited for the writer.
        for attempt in 0..=2 {
            let result: std::result::Result<Read, sqlx::Error> = async {
                let mut tx = self.0.begin_with("BEGIN IMMEDIATE").await?;
                let started = sqlx::query_as::<_, (i64, String)>(
                    "UPDATE thread_messages SET el_signal_expire_start=?1
                     WHERE el_signal_expire_secs IS NOT NULL AND el_signal_expire_start IS NULL
                     AND thread_id=(SELECT id FROM threads WHERE recipient_id=?2 OR group_master_key=?3)
                     AND (ts,sender_service_id) IN (SELECT ts,author FROM el_signal_unread
                        WHERE thread_id=thread_messages.thread_id AND seq<=?4)
                     RETURNING ts,sender_service_id",
                )
                .bind(chrono::Utc::now().timestamp_millis())
                .bind(user)
                .bind(group)
                .bind(through)
                .fetch_all(&mut *tx)
                .await?;
                for (ts, author) in &started {
                    sqlx::query("INSERT OR IGNORE INTO el_signal_read_sync(author,ts) VALUES(?,?)")
                        .bind(author)
                        .bind(ts)
                        .execute(&mut *tx)
                        .await?;
                }
                // Return precisely the arrivals we cleared, even beyond the
                // loaded history page. Only the direct peer can receive receipts.
                let rows = sqlx::query_scalar::<_, Option<i64>>(
                    "DELETE FROM el_signal_unread WHERE seq<=? AND
                    thread_id=(SELECT id FROM threads WHERE recipient_id=? OR group_master_key=?)
                    RETURNING (SELECT m.ts FROM thread_messages m
                        WHERE m.thread_id=el_signal_unread.thread_id AND m.ts=el_signal_unread.ts
                        AND m.sender_service_id=el_signal_unread.author AND m.sender_service_id=?)",
                )
                .bind(through)
                .bind(user)
                .bind(group)
                .bind(&peer)
                .fetch_all(&mut *tx)
                .await?;
                let receipts: Vec<u64> = rows
                    .into_iter()
                    .flatten()
                    .filter_map(|ts| ts.try_into().ok())
                    .collect();
                if queue && let Some(peer) = &peer {
                    for ts in &receipts {
                        sqlx::query("INSERT OR IGNORE INTO el_signal_receipt(peer,ts) VALUES(?,?)")
                            .bind(peer)
                            .bind(*ts as i64)
                            .execute(&mut *tx)
                            .await?;
                    }
                }
                tx.commit().await?;
                Ok(Read { receipts, started })
            }
            .await;
            match result {
                Ok(read) => return Ok(read),
                Err(ref e) if attempt < 2 && crate::store::busy(e) => {
                    tokio::time::sleep(Duration::from_millis(100 << attempt)).await
                }
                Err(_) => return Err(ERROR),
            }
        }
        unreachable!()
    }

    #[cfg(test)]
    pub fn connection(&mut self) -> &mut SqliteConnection {
        &mut self.0
    }

    pub async fn discard_receipts(&mut self) -> Result<()> {
        sqlx::query("DELETE FROM el_signal_receipt")
            .execute(&mut self.0)
            .await
            .map_err(|_| ERROR)?;
        Ok(())
    }

    // Read receipts still owed, grouped by peer, oldest first.
    pub async fn pending_receipts(&mut self) -> Result<Vec<(ServiceId, Vec<u64>)>> {
        let rows = sqlx::query_as::<_, (String, i64)>(
            "SELECT peer,ts FROM el_signal_receipt ORDER BY peer,ts",
        )
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        let mut pending: Vec<(ServiceId, Vec<u64>)> = Vec::new();
        for (peer, ts) in rows {
            // A row that no longer parses can never be sent.
            let Some(id) = ServiceId::parse_from_service_id_string(&peer) else {
                continue;
            };
            match pending.last_mut() {
                Some((last, list)) if *last == id => list.push(ts as u64),
                _ => pending.push((id, vec![ts as u64])),
            }
        }
        Ok(pending)
    }

    // Sent, or deliberately dropped (privacy setting off, blocked peer).
    pub async fn clear_receipts(
        &mut self,
        peer: ServiceId,
        timestamps: &[u64],
    ) -> Result<BatchState> {
        let mut tx = self.0.begin().await.map_err(|_| ERROR)?;
        for ts in timestamps {
            sqlx::query("DELETE FROM el_signal_receipt WHERE peer=? AND ts=?")
                .bind(peer.service_id_string())
                .bind(*ts as i64)
                .execute(&mut *tx)
                .await
                .map_err(|_| ERROR)?;
        }
        tx.commit().await.map_err(|_| ERROR)?;
        Ok(BatchState::Cleared)
    }

    // Count a failed delivery. Receipts that keep failing (an unregistered
    // peer, say) are given up after RECEIPT_ATTEMPTS tries.
    pub async fn fail_receipts(
        &mut self,
        peer: ServiceId,
        timestamps: &[u64],
    ) -> Result<BatchState> {
        let mut tx = self.0.begin().await.map_err(|_| ERROR)?;
        let mut state = BatchState::Cleared;
        for ts in timestamps {
            let attempts = sqlx::query_scalar::<_, i64>(
                "UPDATE el_signal_receipt SET attempts=attempts+1 WHERE peer=? AND ts=?
                 RETURNING attempts",
            )
            .bind(peer.service_id_string())
            .bind(*ts as i64)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| ERROR)?;
            if attempts.is_some_and(|n| n < RECEIPT_ATTEMPTS) {
                state = BatchState::Pending;
            }
        }
        sqlx::query("DELETE FROM el_signal_receipt WHERE attempts>=?")
            .bind(RECEIPT_ATTEMPTS)
            .execute(&mut *tx)
            .await
            .map_err(|_| ERROR)?;
        tx.commit().await.map_err(|_| ERROR)?;
        Ok(state)
    }

    pub async fn timers(&mut self, thread: &Thread, start: i64, end: i64) -> Result<Timers> {
        let (user, group) = keys(thread);
        let rows = sqlx::query_as::<_, (i64, String, i64, Option<i64>)>(
            "SELECT m.ts,m.sender_service_id,m.el_signal_expire_secs,m.el_signal_expire_start
             FROM thread_messages m
             WHERE m.thread_id=(SELECT id FROM threads WHERE recipient_id=? OR group_master_key=?)
             AND m.ts BETWEEN ? AND ? AND m.el_signal_expire_secs IS NOT NULL",
        )
        .bind(user)
        .bind(group)
        .bind(start)
        .bind(end)
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        Ok(rows
            .into_iter()
            .map(|(ts, author, secs, start)| ((ts, author), (secs, start)))
            .collect())
    }

    // Timed messages read here that our other devices do not know about yet.
    pub async fn pending_reads(&mut self) -> Result<Vec<(Aci, u64)>> {
        let rows = sqlx::query_as::<_, (String, i64)>(
            "SELECT author,ts FROM el_signal_read_sync ORDER BY ts,author",
        )
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        Ok(rows
            .into_iter()
            .filter_map(
                |(author, ts)| match ServiceId::parse_from_service_id_string(&author)? {
                    ServiceId::Aci(aci) => Some((aci, ts.try_into().ok()?)),
                    ServiceId::Pni(_) => None,
                },
            )
            .collect())
    }

    pub async fn clear_reads(&mut self, reads: &[(Aci, u64)]) -> Result<BatchState> {
        self.settle_reads(reads, true).await
    }

    // As with receipts, stop retrying after RECEIPT_ATTEMPTS tries.
    pub async fn fail_reads(&mut self, reads: &[(Aci, u64)]) -> Result<BatchState> {
        self.settle_reads(reads, false).await
    }

    async fn settle_reads(&mut self, reads: &[(Aci, u64)], sent: bool) -> Result<BatchState> {
        let mut tx = self.0.begin().await.map_err(|_| ERROR)?;
        let mut state = BatchState::Cleared;
        for (author, ts) in reads {
            let attempts = sqlx::query_scalar::<_, i64>(
                "UPDATE el_signal_read_sync SET attempts=attempts+? WHERE author=? AND ts=?
                 RETURNING attempts",
            )
            .bind(if sent { RECEIPT_ATTEMPTS } else { 1 })
            .bind(ServiceId::Aci(*author).service_id_string())
            .bind(*ts as i64)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| ERROR)?;
            if attempts.is_some_and(|n| n < RECEIPT_ATTEMPTS) {
                state = BatchState::Pending;
            }
        }
        sqlx::query("DELETE FROM el_signal_read_sync WHERE attempts>=?")
            .bind(RECEIPT_ATTEMPTS)
            .execute(&mut *tx)
            .await
            .map_err(|_| ERROR)?;
        tx.commit().await.map_err(|_| ERROR)?;
        Ok(state)
    }

    // Another linked device read a message at `at`. The earliest read wins.
    // The local unread count is independent and stays as it is.
    pub async fn phone_read(&mut self, author: Aci, ts: u64, at: i64) -> Result<Vec<Thread>> {
        let author = ServiceId::Aci(author);
        let Ok(ts) = i64::try_from(ts) else {
            return Ok(vec![]);
        };
        let at = at.min(chrono::Utc::now().timestamp_millis());
        let mut tx = self
            .0
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(|_| ERROR)?;
        let rows = sqlx::query_as::<_, (Option<Uuid>, Option<Vec<u8>>)>(
            "UPDATE thread_messages SET el_signal_expire_start=?1
             WHERE ts=?2 AND sender_service_id=?3 AND el_signal_expire_secs IS NOT NULL
             AND (el_signal_expire_start IS NULL OR el_signal_expire_start>?1)
             RETURNING (SELECT recipient_id FROM threads WHERE id=thread_id),
                       (SELECT group_master_key FROM threads WHERE id=thread_id)",
        )
        .bind(at)
        .bind(ts)
        .bind(author.service_id_string())
        .fetch_all(&mut *tx)
        .await
        .map_err(|_| ERROR)?;
        if rows.is_empty() {
            // Keep only unmatched reads. Other linked devices also send
            // reads for old history that may never exist on this device.
            let saved = sqlx::query(
                "INSERT INTO el_signal_early_read(author,ts,read_at)
                 SELECT ?1,?2,?3 WHERE NOT EXISTS (
                    SELECT 1 FROM thread_messages WHERE sender_service_id=?1 AND ts=?2)
                 AND NOT EXISTS (SELECT 1 FROM el_signal_deleted WHERE author=?1 AND ts=?2)
                 ON CONFLICT(author,ts) DO UPDATE SET read_at=MIN(read_at,excluded.read_at)",
            )
            .bind(author.service_id_string())
            .bind(ts)
            .bind(at)
            .execute(&mut *tx)
            .await
            .map_err(|_| ERROR)?;
            if saved.rows_affected() > 0 {
                sqlx::query(
                    "DELETE FROM el_signal_early_read WHERE received < unixepoch('now', '-7 days')
                     OR rowid IN (SELECT rowid FROM el_signal_early_read
                                  ORDER BY rowid DESC LIMIT -1 OFFSET 4096)",
                )
                .execute(&mut *tx)
                .await
                .map_err(|_| ERROR)?;
            }
        }
        tx.commit().await.map_err(|_| ERROR)?;
        rows.into_iter()
            .map(|(contact, group)| match (contact, group) {
                (Some(_), None) => Ok(Thread::Contact(author)),
                (None, Some(key)) => Ok(Thread::Group(key.try_into().map_err(|_| ERROR)?)),
                _ => Err(ERROR),
            })
            .collect()
    }

    // Reactions and receipts are metadata, never timeline or unread entries.
    // Keep a removal's timestamp so a replay cannot resurrect the old emoji.
    pub async fn reaction(
        &mut self,
        thread: &Thread,
        target: u64,
        author: ServiceId,
        actor: ServiceId,
        timestamp: u64,
        emoji: Option<String>,
    ) -> Result<bool> {
        let (user, group) = keys(thread);
        let result = sqlx::query(
            "INSERT INTO el_signal_feedback(thread_id,ts,author,actor,reaction_ts,emoji)
            SELECT m.thread_id,m.ts,m.sender_service_id,?,?,? FROM thread_messages m JOIN threads t ON t.id=m.thread_id
            WHERE (t.recipient_id=? OR t.group_master_key=?) AND m.ts=? AND m.sender_service_id=?
            ON CONFLICT(thread_id,ts,author,actor) DO UPDATE SET emoji=excluded.emoji,reaction_ts=excluded.reaction_ts
            WHERE excluded.reaction_ts > reaction_ts",
        )
        .bind(actor.service_id_string())
        .bind(timestamp as i64)
        .bind(emoji)
        .bind(user)
        .bind(group)
        .bind(target as i64)
        .bind(author.service_id_string())
        .execute(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn outgoing_threads(
        &mut self,
        me: Aci,
        ts: u64,
        actor: ServiceId,
    ) -> Result<Vec<Thread>> {
        let rows = sqlx::query_as::<_, (Option<Uuid>, Option<Vec<u8>>)>(
            "SELECT t.recipient_id,t.group_master_key FROM threads t JOIN thread_messages m
             ON t.id=m.thread_id WHERE m.ts=? AND m.sender_service_id=?
             AND (t.recipient_id=? OR t.group_master_key IS NOT NULL)",
        )
        .bind(ts as i64)
        .bind(ServiceId::Aci(me).service_id_string())
        .bind(actor.raw_uuid())
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        rows.into_iter()
            .map(|(contact, group)| match (contact, group) {
                (Some(_), None) => Ok(Thread::Contact(actor)),
                (None, Some(key)) => Ok(Thread::Group(key.try_into().map_err(|_| ERROR)?)),
                _ => Err(ERROR),
            })
            .collect()
    }

    pub async fn record_receipt(
        &mut self,
        thread: &Thread,
        ts: u64,
        actor: ServiceId,
        read: bool,
    ) -> Result<bool> {
        let (user, group) = keys(thread);
        let result = sqlx::query(
            "INSERT INTO el_signal_feedback(thread_id,ts,author,actor,receipt)
            SELECT m.thread_id,m.ts,m.sender_service_id,?,? FROM thread_messages m JOIN threads t ON t.id=m.thread_id
            WHERE (t.recipient_id=? OR t.group_master_key=?) AND m.ts=?
            AND m.sender_service_id=(SELECT aci FROM el_signal_self WHERE id=1)
            ON CONFLICT(thread_id,ts,author,actor) DO UPDATE SET receipt=excluded.receipt
            WHERE excluded.receipt > receipt",
        )
        .bind(actor.service_id_string())
        .bind(if read { 2 } else { 1 })
        .bind(user)
        .bind(group)
        .bind(ts as i64)
        .execute(&mut self.0)
        .await
        .map_err(|_| ERROR)?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn feedback(
        &mut self,
        thread: &Thread,
        start: i64,
        end: i64,
    ) -> Result<Vec<(i64, String, String, Option<String>, i64)>> {
        let (user, group) = keys(thread);
        sqlx::query_as(
            "SELECT f.ts,f.author,f.actor,f.emoji,f.receipt FROM el_signal_feedback f
            JOIN threads t ON t.id=f.thread_id WHERE (t.recipient_id=? OR t.group_master_key=?)
            AND f.ts BETWEEN ? AND ? ORDER BY f.ts,f.actor",
        )
        .bind(user)
        .bind(group)
        .bind(start)
        .bind(end)
        .fetch_all(&mut self.0)
        .await
        .map_err(|_| ERROR)
    }

    pub async fn close(self) -> Result<()> {
        self.0.close().await.map_err(|_| ERROR)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use presage::store::{ContentsStore, Store};

    #[tokio::test]
    async fn incompatible_thread_schema_is_rejected_on_open() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.sqlite");
        let key = "it's private";
        let store = crate::open(&path, key).await.unwrap();
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread = Unread::open(&path, key, me).await.unwrap();
        sqlx::query("ALTER TABLE threads RENAME COLUMN recipient_id TO changed_id")
            .execute(&mut unread.0)
            .await
            .unwrap();
        unread.close().await.unwrap();
        store.close().await.unwrap();
        let result = Unread::open(&path, key, me).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn a_rejected_row_does_not_stop_later_arrivals() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.sqlite");
        let store = crate::tests::fixture(dir.path()).await;
        let mut unread = Unread::open(&path, "fixture", Aci::from(Uuid::from_u128(456)))
            .await
            .unwrap();
        sqlx::raw_sql(
            "CREATE TRIGGER reject_one BEFORE INSERT ON thread_messages
                       WHEN NEW.ts=1000 BEGIN SELECT RAISE(ABORT, 'bad row'); END;",
        )
        .execute(&mut unread.0)
        .await
        .unwrap();
        let mut msg = crate::tests::sample();
        let thread = Thread::try_from(&msg).unwrap();
        let (failed, saved) =
            crate::store::track_save(store.save_message(&thread, msg.clone())).await;
        assert!(failed.is_err());
        assert!(!saved.matches(&msg));
        let first = store.reconcile(&msg).await;
        msg.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
        let second = store.reconcile(&msg).await;
        let counts = unread.counts().await.unwrap();
        unread.close().await.unwrap();
        store.close().await.unwrap();
        assert!(first.unwrap().is_some());
        assert!(second.unwrap().is_none());
        assert_eq!(counts[&thread].0, 1);
    }

    #[tokio::test]
    async fn busy_read_retries_without_clearing_later_arrivals() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("device.sqlite");
        let store = crate::tests::fixture(dir.path()).await;
        let me = Aci::from(Uuid::from_u128(456));
        let mut unread = Unread::open(&path, "fixture", me).await.unwrap();
        let mut other = Unread::open(&path, "fixture", me).await.unwrap();
        let msg = crate::tests::sample();
        let thread = Thread::try_from(&msg).unwrap();
        store.save_message(&thread, msg.clone()).await.unwrap();
        let (_, through) = unread.snapshot(&thread).await.unwrap();
        let mut next = msg;
        next.metadata.client_timestamp = chrono::DateTime::from_timestamp_millis(2000).unwrap();
        store.save_message(&thread, next).await.unwrap();
        sqlx::query("PRAGMA busy_timeout = 0")
            .execute(&mut unread.0)
            .await
            .unwrap();
        let tx = other.0.begin_with("BEGIN IMMEDIATE").await.unwrap();
        let (result, ()) = tokio::join!(unread.read(&thread, through), async {
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            tx.commit().await.unwrap();
        });
        let left = unread.snapshot(&thread).await.unwrap().0;
        other.close().await.unwrap();
        unread.close().await.unwrap();
        store.close().await.unwrap();
        result.unwrap();
        assert_eq!(left, 1);
    }
}
