// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::{Database, Error, ServiceId, Thread};
use presage::proto::data_message::PollCreate;
use serde::Serialize;

pub fn valid(poll: &PollCreate) -> bool {
    !poll.question().trim().is_empty()
        && (2..=10).contains(&poll.options.len())
        && poll.options.iter().all(|s| !s.trim().is_empty())
}

// A ballot replaces every previous selection. Zero clears the vote.
pub fn ballot(poll: &PollCreate, choices: &[u32]) -> Option<i64> {
    if !valid(poll) || (!poll.allow_multiple() && choices.len() > 1) {
        return None;
    }
    let mut mask = 0;
    for &i in choices {
        if i as usize >= poll.options.len() || mask & (1 << i) != 0 {
            return None;
        }
        mask |= 1 << i;
    }
    Some(mask)
}

#[derive(Serialize)]
pub struct Results {
    options: Vec<String>,
    multiple: bool,
    counts: Vec<usize>,
    mine: Vec<usize>,
    pub closed: bool,
    #[serde(skip)]
    pub version: u32,
}

impl Database {
    pub async fn poll_results(
        &self,
        thread: &Thread,
        ts: i64,
        author: &str,
        me: ServiceId,
        poll: &PollCreate,
    ) -> Result<Results, Error> {
        let mut results = Results {
            options: poll.options.clone(),
            multiple: poll.allow_multiple(),
            counts: vec![0; poll.options.len()],
            mine: vec![],
            closed: false,
            version: 0,
        };
        let rows = sqlx::query_as::<_, (String, u32, i64)>(
            "SELECT actor,version,mask FROM el_signal_ballot
             WHERE thread_id=(SELECT id FROM threads WHERE group_master_key=?)
               AND ts=? AND author=?",
        )
        .bind(crate::unread::keys(thread).1)
        .bind(ts)
        .bind(author)
        .fetch_all(&self.messages)
        .await?;
        let me = me.service_id_string();
        for (actor, version, mask) in rows {
            if actor.is_empty() {
                results.closed = true;
                continue;
            }
            if actor == me {
                results.version = version;
            }
            for (i, count) in results.counts.iter_mut().enumerate() {
                if mask & (1 << i) != 0 {
                    *count += 1;
                    if actor == me {
                        results.mine.push(i);
                    }
                }
            }
        }
        Ok(results)
    }

    // The empty actor marks a closed poll. Check closure and version in the
    // write itself so concurrent deliveries cannot reopen or roll back a vote.
    pub async fn save_ballot(
        &self,
        thread: &Thread,
        ts: u64,
        author: ServiceId,
        vote: Option<(ServiceId, u32, i64)>,
    ) -> Result<bool, Error> {
        let (actor, version, mask) = vote
            .map(|(a, v, m)| (a.service_id_string(), v, m))
            .unwrap_or_default();
        let result = sqlx::query(
            "INSERT INTO el_signal_ballot(thread_id,ts,author,actor,version,mask)
             SELECT thread_id,ts,sender_service_id,?4,?5,?6 FROM thread_messages
             WHERE thread_id=(SELECT id FROM threads WHERE group_master_key=?1)
               AND ts=?2 AND sender_service_id=?3
               AND NOT EXISTS (
                   SELECT 1 FROM el_signal_ballot b
                   WHERE b.thread_id=thread_messages.thread_id
                     AND b.ts=?2 AND b.author=?3 AND b.actor=''
               )
             ON CONFLICT(thread_id,ts,author,actor) DO UPDATE
             SET version=excluded.version,mask=excluded.mask
             WHERE excluded.version>version",
        )
        .bind(crate::unread::keys(thread).1)
        .bind(ts as i64)
        .bind(author.service_id_string())
        .bind(actor)
        .bind(version)
        .bind(mask)
        .execute(&self.messages)
        .await?;
        Ok(result.rows_affected() > 0)
    }
}
