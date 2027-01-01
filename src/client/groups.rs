// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Group writes share the send queue. Only local chat IDs cross the Emacs pipe.
use super::{Device, Inbox, STORAGE, id, network::next_timestamp};
use crate::{Command, Result, protocol::GroupEdit};
use presage::{
    libsignal_service::{
        groups_v2::{
            AccessControl, AccessRequired, Group, GroupMemberCandidate, GroupOperations,
            GroupsManager, InMemoryCredentialsCache, Role, decrypt_group,
        },
        protocol::{Aci, ServiceId},
        zkgroup::groups::{GroupMasterKey, GroupSecretParams},
    },
    proto::{GroupContextV2, group_change::Actions},
    store::{ContentsStore, Thread},
};
use prost::Message;
use serde_json::{Value, json};
use std::{path::PathBuf, time::Duration};
use tokio::time::timeout;

type Service = GroupsManager<InMemoryCredentialsCache>;
const STALE: &str = "Group changed. Reload group info and try again";
const DENIED: &str = "You do not have permission to make this group change";
const FAILED: &str = "Could not prepare Signal group change";
const UNCERTAIN: &str = "Group change unconfirmed. Check Signal on your phone before retrying";
const SAVED: &str = "Signal accepted the group change but local sync failed. Check your phone";

pub(super) enum Plan {
    Create {
        title: String,
        description: Option<String>,
        avatar: Option<PathBuf>,
        members: Vec<ServiceId>,
    },
    Edit {
        key: [u8; 32],
        revision: u32,
        change: GroupEdit,
    },
}

fn validate_text(title: Option<&str>, description: Option<&str>) -> Result<()> {
    if let Some(t) = title
        && (t.trim().is_empty() || t.chars().any(char::is_control) || t.chars().count() > 32)
    {
        return Err("Choose a single-line group name of 1–32 characters");
    }
    if description.is_some_and(|d| d.chars().count() > 480) {
        return Err("Group description must be at most 480 characters");
    }
    Ok(())
}

impl Inbox<'_> {
    fn invitee(&self, chat: &str) -> Result<ServiceId> {
        match self.lookup(chat)? {
            Thread::Contact(user) if *user != ServiceId::Aci(self.me) => Ok(*user),
            _ => Err("Choose another Signal contact"),
        }
    }

    pub(super) fn group_plan(&self, command: Command) -> Result<Plan> {
        match command {
            Command::CreateGroup {
                title,
                description,
                avatar,
                members,
            } => {
                validate_text(Some(&title), description.as_deref())?;
                let mut users = Vec::new();
                for member in members {
                    let user = self.invitee(&member)?;
                    if users.contains(&user) {
                        return Err("Duplicate group member");
                    }
                    users.push(user);
                }
                Ok(Plan::Create {
                    title,
                    description,
                    avatar,
                    members: users,
                })
            }
            Command::UpdateGroup {
                chat,
                revision,
                change,
            } => {
                let Thread::Group(key) = self.lookup(&chat)? else {
                    return Err("Choose a group");
                };
                match &change {
                    GroupEdit::Title { title } => validate_text(Some(title), None)?,
                    GroupEdit::Description { description } => {
                        validate_text(None, Some(description))?
                    }
                    GroupEdit::Add { member } => {
                        self.invitee(member)?;
                    }
                    _ => (),
                }
                Ok(Plan::Edit {
                    key: *key,
                    revision,
                    change,
                })
            }
            _ => unreachable!(),
        }
    }
}

async fn candidate(device: &Device, user: ServiceId) -> Result<GroupMemberCandidate> {
    let store = device.store();
    if store
        .is_blocked(&Thread::Contact(user))
        .await
        .map_err(|_| STORAGE)?
    {
        return Err("Cannot invite a blocked contact");
    }
    // Signal permits a pending invitation when a profile isn't available.
    let credential = match (user, store.profile_key(&user).await.map_err(|_| STORAGE)?) {
        (ServiceId::Aci(aci), Some(key)) => device.group_credential(aci, key).await.ok(),
        _ => None,
    };
    Ok(GroupMemberCandidate {
        service_id: user,
        credential,
    })
}

async fn upload(service: &mut Service, key: &[u8; 32], path: PathBuf) -> Result<String> {
    let bytes = tokio::task::spawn_blocking(move || crate::outgoing::group_photo(&path))
        .await
        .map_err(|_| FAILED)??;
    service
        .upload_avatar(&mut rand::rng(), key, &bytes)
        .await
        .map_err(|_| "Group image upload failed")
}

fn operations(key: [u8; 32]) -> GroupOperations {
    GroupOperations::new(GroupSecretParams::derive_from_master_key(
        GroupMasterKey::new(key),
    ))
}

fn authorize(group: &Group, me: Aci, revision: u32, change: &GroupEdit) -> Result<()> {
    if group.terminated || group.version != revision {
        return Err(STALE);
    }
    let role = group
        .members
        .iter()
        .find(|m| m.aci == me)
        .ok_or(DENIED)?
        .role;
    let access = group.access_control.as_ref();
    let required = match change {
        GroupEdit::Add { .. } => access.map(|a| a.members),
        GroupEdit::Remove { .. }
        | GroupEdit::Promote { .. }
        | GroupEdit::Demote { .. }
        | GroupEdit::Revoke { .. } => Some(AccessRequired::Administrator),
        _ => access.map(|a| a.attributes),
    };
    if !matches!(required, Some(AccessRequired::Member | AccessRequired::Any))
        && role != Role::Administrator
    {
        return Err(DENIED);
    }
    Ok(())
}

async fn edit_actions(
    device: &Device,
    service: &mut Service,
    key: [u8; 32],
    group: &Group,
    change: GroupEdit,
) -> Result<Actions> {
    let ops = operations(key);
    let me = device.registration_data().service_ids.aci();
    let mut actions = Actions {
        version: group.version.checked_add(1).ok_or(STALE)?,
        ..Default::default()
    };
    match change {
        GroupEdit::Title { title } => {
            actions.modify_title = Some(ops.build_modify_title_action(&title, &mut rand::rng()))
        }
        GroupEdit::Description { description } => {
            actions.modify_description =
                Some(ops.build_modify_description_action(&description, &mut rand::rng()))
        }
        GroupEdit::Avatar { path } => {
            actions.modify_avatar =
                Some(ops.build_modify_avatar_action(upload(service, &key, path).await?))
        }
        GroupEdit::ClearAvatar => {
            actions.modify_avatar = Some(ops.build_modify_avatar_action(String::new()))
        }
        GroupEdit::Add { member } => {
            let user = ServiceId::parse_from_service_id_string(&member).ok_or(STALE)?;
            if group.members.iter().any(|m| ServiceId::Aci(m.aci) == user)
                || group
                    .members_pending_profile_key
                    .iter()
                    .any(|m| m.address == user)
            {
                return Err("Already a member or invited");
            }
            if let Some(credential) = candidate(device, user).await?.credential {
                actions
                    .add_members
                    .push(ops.build_add_member_action_with_credential(
                        &credential,
                        Role::Default,
                        service.server_public_params(),
                    ));
            } else {
                actions.add_members_pending_profile_key.push(
                    ops.build_add_pending_member_action(user, me, Role::Default)
                        .map_err(|_| FAILED)?,
                );
            }
        }
        GroupEdit::Revoke { member } => {
            let user = group
                .members_pending_profile_key
                .iter()
                .find(|m| m.address.service_id_string() == member)
                .ok_or(STALE)?
                .address;
            actions.delete_members_pending_profile_key.push(
                ops.build_remove_pending_member_action(user)
                    .map_err(|_| FAILED)?,
            );
        }
        GroupEdit::Remove { ref member }
        | GroupEdit::Promote { ref member }
        | GroupEdit::Demote { ref member } => {
            let target = group
                .members
                .iter()
                .find(|m| m.aci != me && m.aci.service_id_string() == *member)
                .ok_or(STALE)?;
            if matches!(change, GroupEdit::Remove { .. }) {
                actions.delete_members.push(
                    ops.build_remove_member_action(target.aci)
                        .map_err(|_| FAILED)?,
                );
            } else {
                let role = if matches!(change, GroupEdit::Promote { .. }) {
                    Role::Administrator
                } else {
                    Role::Default
                };
                if target.role == role {
                    return Err(STALE);
                }
                actions.modify_member_roles.push(
                    ops.build_modify_member_role_action(target.aci, role)
                        .map_err(|_| FAILED)?,
                );
            }
        }
    }
    Ok(actions)
}

async fn fetch(service: &mut Service, key: &[u8; 32]) -> Result<Group> {
    let encrypted = service
        .fetch_encrypted_group(&mut rand::rng(), key)
        .await
        .map_err(|_| "Could not load current group from Signal")?;
    decrypt_group(key, encrypted).map_err(|_| FAILED)
}

async fn save(device: &Device, key: [u8; 32], group: Group) -> Result<()> {
    if device
        .store()
        .save_group_if_current(key, group.into())
        .await
        .map_err(|_| STORAGE)?
    {
        Ok(())
    } else {
        Err(STALE)
    }
}

impl Plan {
    pub(super) async fn execute(self, device: &Device) -> Result<Value> {
        let (key, group, change, removed) = timeout(Duration::from_secs(120), self.apply(device))
            .await
            .map_err(|_| UNCERTAIN)??;
        let me = device.registration_data().service_ids.aci();
        let mut peers: Vec<_> = group
            .members
            .iter()
            .filter(|m| m.aci != me)
            .map(|m| ServiceId::Aci(m.aci))
            .chain(group.members_pending_profile_key.iter().map(|m| m.address))
            .collect();
        if let Some(user) = removed
            && !peers.contains(&user)
        {
            peers.push(user);
        }
        let context = GroupContextV2 {
            master_key: Some(key.to_vec()),
            revision: Some(group.version),
            group_change: change,
        };
        let pending = group.members_pending_profile_key.len();
        save(device, key, group).await.map_err(|_| SAVED)?;
        let sent = timeout(
            Duration::from_secs(90),
            device.notify_group_change(context, peers, next_timestamp()),
        )
        .await;
        Ok(json!({
            "chat": id(&Thread::Group(key)),
            "notified": matches!(sent, Ok(Ok(()))),
            "pending": pending,
        }))
    }

    async fn apply(
        self,
        device: &Device,
    ) -> Result<([u8; 32], Group, Option<Vec<u8>>, Option<ServiceId>)> {
        let mut service = device.groups_manager().await.map_err(|_| FAILED)?;
        let registration = device.registration_data();
        let me = registration.service_ids.aci();
        match self {
            Self::Create {
                title,
                description,
                avatar,
                members,
            } => {
                let key = rand::random();
                let credential = device
                    .group_credential(me, registration.profile_key())
                    .await
                    .map_err(|_| "Cannot obtain your Signal profile credential")?;
                let mut candidates = Vec::new();
                for user in members {
                    candidates.push(candidate(device, user).await?);
                }
                let avatar = match avatar {
                    Some(path) => upload(&mut service, &key, path).await?,
                    None => String::new(),
                };
                let access = AccessControl {
                    attributes: AccessRequired::Member,
                    members: AccessRequired::Member,
                    add_from_invite_link: AccessRequired::Unsatisfiable,
                    member_label: AccessRequired::Member,
                };
                let encrypted = operations(key)
                    .encrypt_group_with_credentials(
                        &title,
                        description.as_deref(),
                        None,
                        Some(&access),
                        &credential,
                        &candidates,
                        service.server_public_params(),
                        avatar,
                        &mut rand::rng(),
                    )
                    .map_err(|_| FAILED)?;
                let response = service
                    .create_group(&mut rand::rng(), &key, encrypted)
                    .await
                    .map_err(|_| UNCERTAIN)?;
                let group = match response.group {
                    Some(group) => decrypt_group(&key, group).map_err(|_| SAVED)?,
                    None => fetch(&mut service, &key).await.map_err(|_| SAVED)?,
                };
                Ok((key, group, None, None))
            }
            Self::Edit {
                key,
                revision,
                change,
            } => {
                let store = device.store();
                if store
                    .is_blocked(&Thread::Group(key))
                    .await
                    .map_err(|_| STORAGE)?
                    || !store
                        .group(key)
                        .await
                        .map_err(|_| STORAGE)?
                        .is_some_and(|g| g.revision == revision && g.is_member(&me))
                {
                    return Err(STALE);
                }
                let group = fetch(&mut service, &key).await?;
                if group.version > revision {
                    save(device, key, group).await?;
                    return Err(STALE);
                }
                authorize(&group, me, revision, &change)?;
                let removed = match &change {
                    GroupEdit::Remove { member } | GroupEdit::Revoke { member } => {
                        ServiceId::parse_from_service_id_string(member)
                    }
                    _ => None,
                };
                let removing = matches!(change, GroupEdit::Remove { .. });
                let actions = edit_actions(device, &mut service, key, &group, change).await?;
                let version = actions.version;
                // The server might commit even if the reply never arrives.
                // Invalidate before the write, including across helper restarts.
                if removing {
                    store.mark_group_left(key).await.map_err(|_| STORAGE)?;
                }
                let signed = match service.modify_group(&mut rand::rng(), &key, actions).await {
                    Ok(signed) => signed,
                    Err(_) => {
                        if let Ok(latest) = fetch(&mut service, &key).await {
                            save(device, key, latest).await?;
                        }
                        return Err(UNCERTAIN);
                    }
                };
                let group = fetch(&mut service, &key).await.map_err(|_| SAVED)?;
                if group.version != version {
                    if group.version > version {
                        save(device, key, group).await?;
                    }
                    return Err(SAVED);
                }
                Ok((key, group, Some(signed.encode_to_vec()), removed))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use presage::libsignal_service::{groups_v2::Member, prelude::ProfileKey};

    #[test]
    fn group_edits_check_permissions_and_revision() {
        let me = Aci::from_uuid_bytes([1; 16]);
        let mut group = operations([7; 32])
            .decrypt_group(Default::default())
            .unwrap();
        group.version = 7;
        group.access_control = Some(AccessControl {
            attributes: AccessRequired::Member,
            members: AccessRequired::Administrator,
            member_label: AccessRequired::Member,
            add_from_invite_link: AccessRequired::Unsatisfiable,
        });
        let edit = GroupEdit::ClearAvatar;
        let add = GroupEdit::Add {
            member: "peer".into(),
        };
        assert_eq!(authorize(&group, me, 7, &edit), Err(DENIED));
        group.members.push(Member {
            aci: me,
            role: Role::Default,
            profile_key: ProfileKey::create([2; 32]),
            joined_at_version: 1,
            label: None,
            label_emoji: None,
        });
        assert_eq!(authorize(&group, me, 7, &edit), Ok(()));
        assert_eq!(authorize(&group, me, 7, &add), Err(DENIED));
        group.members[0].role = Role::Administrator;
        assert_eq!(authorize(&group, me, 7, &add), Ok(()));
        assert_eq!(authorize(&group, me, 6, &edit), Err(STALE));
        group.terminated = true;
        assert_eq!(authorize(&group, me, 7, &edit), Err(STALE));
    }

    #[test]
    fn group_wire_requires_explicit_clear_and_revision() {
        use crate::protocol::parse;
        let mut request = json!({
            "id": 1,
            "op": "update_group",
            "chat": "group-test",
            "revision": 0,
            "change": {"kind": "avatar"},
        });
        assert!(parse(&request.to_string()).is_err());
        request["change"]["kind"] = json!("clear_avatar");
        assert!(matches!(
            parse(&request.to_string()).unwrap().command,
            Command::UpdateGroup {
                revision: 0,
                change: GroupEdit::ClearAvatar,
                ..
            }
        ));
        request.as_object_mut().unwrap().remove("revision");
        assert!(parse(&request.to_string()).is_err());
        assert!(validate_text(Some("  "), None).is_err());
        assert!(validate_text(Some("private\nname"), None).is_err());
        assert!(validate_text(Some(&"x".repeat(33)), None).is_err());
        assert!(validate_text(None, Some(&"x".repeat(481))).is_err());
        assert!(validate_text(None, Some("")).is_ok());
    }
}
