// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::{BatchState, ERROR, RECEIPT_ATTEMPTS, Unread};
use crate::Result;
use presage::libsignal_service::protocol::{Aci, ServiceId};
use sqlx::Connection;

impl Unread {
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
}
