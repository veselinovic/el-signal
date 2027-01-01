// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::{
    Device, Inbox, STORAGE,
    jobs::{JobError, JobKind, Jobs, Reply},
    network::network,
};
use crate::{Command, Result, emit};
use futures::TryFutureExt;
use presage::libsignal_service::protocol::ServiceId;
use serde_json::{Value, json};
use std::time::Duration;
use tokio::time::timeout;

impl Inbox<'_> {
    pub(super) async fn dispatch(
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
                    receipts && jobs.receipts_enabled() && manager.settings().read_receipts;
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
            Command::Refresh => self.refresh().await.map(Value::Array),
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
                    self.search(&chat, query).map_err(JobError::Failed),
                )?;
                return Ok(None);
            }
            Command::History { chat, before } => {
                self.history(&chat, before, 50).await.map(Value::Array)
            }
            Command::Unlock { .. } => Err("Already unlocked"),
            Command::Unlink if !ready => Err(JobError::Offline.message()),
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
                    return Err(JobError::Offline.message());
                }
                let plan = self.group_plan(command)?;
                let device = manager.clone();
                let online = online.clone();
                jobs.queue(Reply::Group(req.id), JobKind::Send, async move {
                    if !*online.borrow() {
                        return Err(JobError::Offline);
                    }
                    plan.execute(&device).await.map_err(JobError::Failed)
                })?;
                return Ok(None);
            }
            command => {
                if !ready {
                    return Err(JobError::Offline.message());
                }
                let (chat, lane) = match &command {
                    Command::Send { chat, .. }
                    | Command::Activity { chat, .. }
                    | Command::ReadReceipts { chat, .. } => (chat, JobKind::Send),
                    Command::Preview { chat, .. }
                    | Command::OpenImage { chat, .. }
                    | Command::Download { chat, .. }
                    | Command::Avatar { chat }
                    | Command::OpenAvatar { chat } => (chat, JobKind::Transfer),
                    _ => unreachable!(),
                };
                let thread = self.lookup(chat)?.clone();
                let mut device = manager.clone();
                let online = online.clone();
                jobs.queue(Reply::Request(Some(req.id)), lane, async move {
                    if !*online.borrow() {
                        return Err(JobError::Offline);
                    }
                    network(&mut device, &thread, command)
                        .await
                        .map_err(JobError::Failed)
                })?;
                return Ok(None);
            }
        };
        result.map(Some)
    }
}
