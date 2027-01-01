// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Newline-delimited JSON exchanged over the private Emacs pipe.
mod event;
pub use event::Event;

use crate::{Result, outgoing};
use presage::libsignal_service::protocol::{Aci, ServiceId};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    io::{self, Write},
    path::PathBuf,
};

pub const VERSION: u32 = 3;

// Older frontends only sent a timestamp. Refuse ambiguous legacy requests.
#[derive(Deserialize)]
#[serde(untagged)]
pub enum MessageRef {
    Exact { ts: u64, author: String },
    Timestamp(u64),
}

impl MessageRef {
    pub fn parts(&self) -> Result<(u64, Option<ServiceId>)> {
        match self {
            Self::Timestamp(ts) => Ok((*ts, None)),
            Self::Exact { ts, author } => {
                let author = ServiceId::parse_from_service_id_string(author)
                    .ok_or("Invalid message author")?;
                Ok((*ts, Some(author)))
            }
        }
    }
}

#[derive(Deserialize)]
pub struct Request {
    pub id: u64,
    #[serde(flatten)]
    pub command: Command,
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Command {
    Unlock {
        passphrase: String,
    },
    Refresh,
    CreateGroup {
        title: String,
        description: Option<String>,
        avatar: Option<PathBuf>,
        members: Vec<String>,
    },
    UpdateGroup {
        chat: String,
        revision: u32,
        change: GroupEdit,
    },
    Info {
        chat: String,
    },
    ReceiptPolicy {
        enabled: bool,
    },
    MarkRead {
        chat: String,
        through: i64,
        #[serde(default)]
        receipts: bool,
    },
    History {
        chat: String,
        before: Option<u64>,
    },
    Send {
        chat: String,
        text: String,
        action: Option<outgoing::Action>,
    },
    Avatar {
        chat: String,
    },
    OpenAvatar {
        chat: String,
    },
    Preview {
        chat: String,
        ts: MessageRef,
        index: usize,
        // Emacs asks for animation only when it can display GIF.
        #[serde(default)]
        animate: bool,
        // Absolute path of ffmpeg, sent by Emacs to animate Giphy clips.
        ffmpeg: Option<PathBuf>,
    },
    OpenImage {
        chat: String,
        ts: MessageRef,
        index: usize,
    },
    Download {
        chat: String,
        ts: MessageRef,
        index: usize,
        path: PathBuf,
    },
    Message {
        chat: String,
        target: MessageRef,
    },
    Search {
        chat: String,
        query: String,
    },
    Activity {
        chat: String,
        #[serde(default)]
        stopped: bool,
    },
    // Only the local unread transaction can provide receipt timestamps.
    #[serde(skip)]
    ReadReceipts {
        chat: String,
        timestamps: Vec<u64>,
    },
    // Tell our other devices which timed messages were read here.
    #[serde(skip)]
    ReadSync {
        reads: Vec<(Aci, u64)>,
    },
    Unlink,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GroupEdit {
    Title { title: String },
    Description { description: String },
    Avatar { path: PathBuf },
    ClearAvatar,
    Add { member: String },
    Remove { member: String },
    Promote { member: String },
    Demote { member: String },
    Revoke { member: String },
}

fn write_line(value: Value) {
    let _ = writeln!(io::stdout().lock(), "{value}");
}

pub fn emit(event: Event) {
    write_line(json!(event));
}

pub fn reply(id: u64, result: Result<Value>) {
    write_line(match result {
        Ok(value) => json!({"id":id,"result":value}),
        Err(error) => json!({"id":id,"error":error}),
    });
}

// On failure, return the request id when there is one, so the frontend's
// callback gets an error reply instead of waiting forever.
pub fn parse(line: &str) -> std::result::Result<Request, Option<u64>> {
    let value: Value = serde_json::from_str(line).map_err(|_| None)?;
    let id = value.get("id").and_then(Value::as_u64);
    serde_json::from_value(value).map_err(|_| id)
}

#[derive(Serialize, Default)]
pub struct Feedback {
    pub reactions: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub my_reaction: Option<String>,
    pub delivered: usize,
    pub read: usize,
}

#[derive(Serialize)]
#[serde(untagged)]
pub enum Quote {
    Unavailable {
        unavailable: bool,
    },
    Original {
        ts: u64,
        author: String,
        sender: String,
        text: String,
    },
}

#[derive(Serialize)]
pub struct Message {
    pub ts: i64,
    pub author: String,
    pub mine: bool,
    pub sender: String,
    pub text: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub poll: Option<crate::database::polls::Results>,
    pub files: usize,
    pub previews: Vec<usize>,
    pub images: Vec<usize>,
    pub audio: Vec<usize>,
    pub clips: Vec<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quote: Option<Quote>,
    // Timer of a disappearing message, and when it goes (in milliseconds)
    // once its countdown has started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expire_secs: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<i64>,
    #[serde(flatten)]
    pub feedback: Feedback,
}

impl Message {
    pub fn summary(&self) -> &str {
        self.summary.as_deref().unwrap_or(&self.text)
    }
}
