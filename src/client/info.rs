// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::{Inbox, STORAGE, id};
use crate::Result;
use presage::{
    libsignal_service::protocol::ServiceId,
    model::{ServiceIdType, groups::Group},
    proto::verified,
    store::{ContentsStore, Thread},
};
use serde_json::{Value, json};

const UNAVAILABLE: &str = "Conversation unavailable. Refresh the inbox";

impl Inbox<'_> {
    // Only project display fields. Presage records also contain profile and
    // identity keys, avatar paths and group invite passwords.
    pub(super) async fn info(&self, chat: &str) -> Result<Value> {
        let thread = self.lookup(chat)?;
        if self.store.is_blocked(thread).await.map_err(|_| STORAGE)? {
            return Err(UNAVAILABLE);
        }
        match thread {
            Thread::Contact(user) => self.contact_info(*user).await,
            Thread::Group(key) => {
                let group = self
                    .store
                    .group(*key)
                    .await
                    .map_err(|_| STORAGE)?
                    .filter(|g| g.is_member(&self.me))
                    .ok_or(UNAVAILABLE)?;
                Ok(self.group_info(group))
            }
        }
    }

    async fn contact_info(&self, user: ServiceId) -> Result<Value> {
        let chat = user.service_id_string();
        let contact = self.store.contact_by_id(&user).await.map_err(|_| STORAGE)?;
        let mut info = json!({"kind":"contact", "name":self.name(&chat)});
        if let Some(c) = contact {
            if user != ServiceId::Aci(self.me) && !c.name.trim().is_empty() {
                info["name"] = json!(c.name);
            }
            info["phone"] = json!(c.phone_number.map(|n| n.to_string()));
            info["timer"] = json!(c.expire_timer);
            info["timer_version"] = json!(c.expire_timer_version);
            info["inbox_position"] = json!(c.inbox_position);
            info["verification"] = json!(match c.verified.state() {
                verified::State::Verified => "Verified",
                verified::State::Unverified => "Unverified",
                verified::State::Default => "No verification recorded",
            });
        }
        if let Some(key) = self.store.profile_key(&user).await.map_err(|_| STORAGE)?
            && let Some(profile) = self
                .store
                .profile(user.raw_uuid(), key)
                .await
                .map_err(|_| STORAGE)?
        {
            info["profile_name"] = json!(profile.name.map(|name| name.to_string()));
            info["about"] = json!(profile.about);
            info["about_emoji"] = json!(profile.about_emoji);
            info["unrestricted_sealed_sender"] = json!(profile.unrestricted_unidentified_access);
            info["profile_fetched"] = json!(
                self.store
                    .profile_fetched_at(user.raw_uuid(), key)
                    .await
                    .map_err(|_| STORAGE)?
                    .map(|at| at.timestamp_millis())
            );
        }
        if let ServiceId::Aci(aci) = user {
            let mut shared = Vec::new();
            for row in self.store.groups().await.map_err(|_| STORAGE)? {
                let (key, group) = row.map_err(|_| STORAGE)?;
                let thread = Thread::Group(key);
                if group.is_member(&aci)
                    && group.is_member(&self.me)
                    && self.threads.contains_key(&id(&thread))
                    && !self.store.is_group_left(key).await.map_err(|_| STORAGE)?
                    && !self.store.is_blocked(&thread).await.map_err(|_| STORAGE)?
                {
                    shared.push(group.title);
                }
            }
            shared.sort();
            info["shared_groups"] = json!(shared);
        }
        Ok(info)
    }

    fn person(&self, user: ServiceId) -> Value {
        let id = user.service_id_string();
        let name = if user == ServiceId::Aci(self.me) {
            "You".into()
        } else {
            self.name(&id)
        };
        json!({"id":id, "name":name})
    }

    fn group_info(&self, group: Group) -> Value {
        let members: Vec<_> = group
            .members
            .iter()
            .map(|m| {
                json!({"person":self.person(m.aci.into()), "role":m.role,
                   "label":m.label, "emoji":m.label_emoji, "joined":m.joined_at_revision})
            })
            .collect();
        let invited: Vec<_> = group
            .pending_members
            .iter()
            .map(|m| {
                let user = match m.service_id_type {
                    ServiceIdType::AccountIdentity => ServiceId::Aci(m.uuid.into()),
                    ServiceIdType::PhoneNumberIdentity => ServiceId::Pni(m.uuid.into()),
                };
                json!({"person":self.person(user), "role":m.role, "ts":m.timestamp,
                   "invited_by":self.person(m.added_by_aci.into())})
            })
            .collect();
        let requests: Vec<_> = group
            .requesting_members
            .iter()
            .map(|m| json!({"person":self.person(m.aci.into()), "ts":m.timestamp}))
            .collect();
        json!({
            "kind": "group",
            "me": self.me.service_id_string(),
            "has_image": !group.avatar.is_empty(),
            "name": group.title,
            "description": group.description,
            "revision": group.revision,
            "permissions": group.access_control,
            "timer": group.disappearing_messages_timer.map(|t| t.duration),
            "members": members,
            "invited": invited,
            "requests": requests,
        })
    }
}
