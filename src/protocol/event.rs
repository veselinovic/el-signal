// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::{Feedback, Message};
use serde::Serialize;
use serde_json::Value;

#[derive(Serialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum Event {
    Unlock {
        protocol: u32,
        new: bool,
    },
    Qr {
        rows: Vec<String>,
    },
    Status {
        state: &'static str,
    },
    Typing {
        chat: String,
        active: bool,
    },
    Inbox {
        chats: Vec<Value>,
    },
    Change {
        #[serde(rename = "self")]
        is_self: bool,
        chat: String,
        name: String,
        ts: u64,
        author: String,
        message: Option<Box<Message>>,
        fresh: bool,
        last: Option<Box<Message>>,
        unread: i64,
        through: i64,
        timer: u32,
    },
    Removed {
        chat: String,
    },
    Timer {
        chat: String,
        ts: i64,
        author: String,
        expire_secs: i64,
        expires_at: i64,
    },
    Feedback {
        chat: String,
        ts: i64,
        author: String,
        #[serde(flatten)]
        feedback: Feedback,
    },
    Warning {
        message: &'static str,
    },
    Error {
        message: &'static str,
    },
    Unlinked,
}

#[cfg(test)]
mod tests {
    use super::super::{Feedback, Message, VERSION};
    use super::Event;
    use serde_json::json;

    #[test]
    fn event_wire_shapes_v3() {
        let feedback = Feedback {
            reactions: vec!["+".into()],
            my_reaction: Some("+".into()),
            delivered: 2,
            read: 1,
        };
        let message = Message {
            ts: 42,
            author: "alice".into(),
            mine: false,
            sender: "Alice".into(),
            text: "hello".into(),
            poll: None,
            files: 0,
            previews: vec![],
            images: vec![],
            audio: vec![],
            clips: vec![],
            summary: None,
            quote: None,
            expire_secs: None,
            expires_at: None,
            feedback: Feedback::default(),
        };
        let event = Event::Unlock {
            protocol: VERSION,
            new: true,
        };
        assert_eq!(
            json!(event),
            json!({"event":"unlock","protocol":3,"new":true})
        );
        let event = Event::Qr {
            rows: vec!["01".into()],
        };
        assert_eq!(json!(event), json!({"event":"qr","rows":["01"]}));
        let event = Event::Status { state: "Connected" };
        assert_eq!(json!(event), json!({"event":"status","state":"Connected"}));
        let event = Event::Typing {
            chat: "c".into(),
            active: false,
        };
        assert_eq!(
            json!(event),
            json!({"event":"typing","chat":"c","active":false})
        );
        let event = Event::Inbox {
            chats: vec![json!({"chat":"c"})],
        };
        assert_eq!(
            json!(event),
            json!({"event":"inbox","chats":[{"chat":"c"}]})
        );
        let event = Event::Change {
            is_self: false,
            chat: "c".into(),
            name: "Alice".into(),
            ts: 42,
            author: "alice".into(),
            message: Some(Box::new(message)),
            fresh: true,
            last: None,
            unread: 1,
            through: 42,
            timer: 60,
        };
        assert_eq!(
            json!(event),
            json!({
                "event":"change","self":false,"chat":"c","name":"Alice","ts":42,"author":"alice",
                "message":{
                    "ts":42,"author":"alice","mine":false,"sender":"Alice","text":"hello",
                    "files":0,"previews":[],"images":[],"audio":[],"clips":[],
                    "reactions":[],"delivered":0,"read":0
                },
                "fresh":true,"last":null,"unread":1,"through":42,"timer":60
            })
        );
        let event = Event::Removed { chat: "c".into() };
        assert_eq!(json!(event), json!({"event":"removed","chat":"c"}));
        let event = Event::Timer {
            chat: "c".into(),
            ts: 42,
            author: "alice".into(),
            expire_secs: 60,
            expires_at: 60042,
        };
        assert_eq!(
            json!(event),
            json!({
                "event":"timer","chat":"c","ts":42,"author":"alice",
                "expire_secs":60,"expires_at":60042
            })
        );
        let event = Event::Feedback {
            chat: "c".into(),
            ts: 42,
            author: "alice".into(),
            feedback,
        };
        assert_eq!(
            json!(event),
            json!({
                "event":"feedback","chat":"c","ts":42,"author":"alice",
                "reactions":["+"],"my_reaction":"+","delivered":2,"read":1
            })
        );
        let event = Event::Feedback {
            chat: "c".into(),
            ts: 42,
            author: "alice".into(),
            feedback: Feedback::default(),
        };
        assert_eq!(
            json!(event),
            json!({
                "event":"feedback","chat":"c","ts":42,"author":"alice",
                "reactions":[],"delivered":0,"read":0
            })
        );
        let event = Event::Warning { message: "warn" };
        assert_eq!(json!(event), json!({"event":"warning","message":"warn"}));
        let event = Event::Error { message: "error" };
        assert_eq!(json!(event), json!({"event":"error","message":"error"}));
        let event = Event::Unlinked;
        assert_eq!(json!(event), json!({"event":"unlinked"}));
    }

    #[test]
    fn deleted_message_keeps_identity() {
        let event = Event::Change {
            is_self: false,
            chat: "c".into(),
            name: "Alice".into(),
            ts: 42,
            author: "alice".into(),
            message: None,
            fresh: false,
            last: None,
            unread: 0,
            through: 0,
            timer: 0,
        };
        assert_eq!(
            json!(event),
            json!({
                "event":"change","self":false,"chat":"c","name":"Alice","ts":42,"author":"alice",
                "message":null,"fresh":false,"last":null,"unread":0,"through":0,"timer":0
            })
        );
    }
}
