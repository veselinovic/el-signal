// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! Bounded attachment downloads. The CDN is unauthenticated. Use the same
//! server configuration, digest verification and attachment cipher as Presage.
use crate::{Result, client::Device};
use futures::{AsyncRead, AsyncReadExt};
use presage::{
    libsignal_service::{
        USER_AGENT, attachment_cipher::decrypt_in_place, push_service::PushService,
    },
    proto::AttachmentPointer,
};
use sha2::{Digest, Sha256};

const FAILED: &str = "Cannot download or verify attachment";
const OVERSIZE: &str = "Attachment exceeds size limit";

async fn read_bounded(
    stream: impl AsyncRead + Unpin,
    length: Option<u64>,
    size: usize,
) -> Result<Vec<u8>> {
    // Signal rounds up to the next 5% bucket (minimum 541 bytes), then adds
    // a 16-byte IV, up to 16 bytes of block padding and a 32-byte MAC.
    read_capped(stream, length, (size + size.div_ceil(20)).max(541) + 64).await
}

// Read at most `limit` bytes, failing before buffering anything larger.
async fn read_capped(
    stream: impl AsyncRead + Unpin,
    length: Option<u64>,
    limit: usize,
) -> Result<Vec<u8>> {
    if length.is_some_and(|n| n > limit as u64) {
        return Err(OVERSIZE);
    }
    // Never trust the declared length for the allocation itself.
    let mut bytes = Vec::with_capacity(length.map_or(0, |n| n as usize).min(limit) + 1);
    stream
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .await
        .map_err(|_| FAILED)?;
    if bytes.len() > limit {
        return Err(OVERSIZE);
    }
    Ok(bytes)
}

// A failed automatic fetch leaves the inline body and attachment pointer
// intact. Bound both the transfer and the time it can stall the receive loop.
const MAX_LONG_TEXT: usize = 1024 * 1024;

pub async fn long_text(manager: &Device, pointer: &AttachmentPointer) -> Option<String> {
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        fetch(manager, pointer, MAX_LONG_TEXT),
    )
    .await;
    if let Ok(Ok(bytes)) = result
        && let Ok(text) = String::from_utf8(bytes)
    {
        return Some(text);
    }
    crate::emit(serde_json::json!({"event":"warning",
        "message":"Long message may be truncated. Check the phone or save its attachment"}));
    None
}

fn checked_size(pointer: &AttachmentPointer, limit: usize) -> Result<usize> {
    let size = pointer.size.ok_or(FAILED)? as usize;
    if size > limit {
        Err(OVERSIZE)
    } else {
        Ok(size)
    }
}

pub async fn fetch(manager: &Device, pointer: &AttachmentPointer, limit: usize) -> Result<Vec<u8>> {
    let size = checked_size(pointer, limit)?;
    let digest: [u8; 32] = pointer.digest().try_into().map_err(|_| FAILED)?;
    let key = pointer.key().try_into().map_err(|_| FAILED)?;
    let mut service =
        PushService::new(manager.registration_data().signal_servers, None, USER_AGENT);
    let download = service.get_attachment(pointer).await.map_err(|_| FAILED)?;
    let mut data = read_bounded(download.stream, download.content_length, size).await?;
    tokio::task::spawn_blocking(move || {
        if Sha256::digest(&data)[..] != digest {
            return Err(FAILED);
        }
        decrypt_in_place(key, &mut data).map_err(|_| FAILED)?;
        if data.len() < size {
            return Err(FAILED);
        }
        data.truncate(size);
        Ok(data)
    })
    .await
    .map_err(|_| FAILED)?
}

// Encrypted avatars: Signal Android allocates 10 MiB, and the decoded image
// is further limited when it is converted for display.
const MAX_AVATAR: usize = 10 * 1024 * 1024;
const AVATAR: &str = "Cannot download avatar";

// Presage reads avatars with an unbounded read_to_end. Fetch from the same
// unauthenticated CDN, but stop as soon as the avatar exceeds the limit.
async fn avatar_cdn(manager: &Device, path: &str) -> Result<Vec<u8>> {
    use presage::libsignal_service::{configuration::Endpoint, push_service::HttpAuthOverride};
    let service = PushService::new(manager.registration_data().signal_servers, None, USER_AGENT);
    let mut response = service
        .request(
            reqwest::Method::GET,
            Endpoint::cdn(0, path),
            HttpAuthOverride::Unidentified,
        )
        .map_err(|_| AVATAR)?
        .send()
        .await
        .and_then(|r| r.error_for_status())
        .map_err(|_| AVATAR)?;
    if response
        .content_length()
        .is_some_and(|n| n > MAX_AVATAR as u64)
    {
        return Err(OVERSIZE);
    }
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| AVATAR)? {
        if bytes.len() + chunk.len() > MAX_AVATAR {
            return Err(OVERSIZE);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

pub async fn profile_avatar(
    manager: &mut Device,
    aci: presage::libsignal_service::protocol::Aci,
    key: presage::libsignal_service::prelude::ProfileKey,
) -> Result<Option<Vec<u8>>> {
    use presage::{libsignal_service::profile_cipher::ProfileCipher, store::ContentsStore};
    let uuid = aci.into();
    let profile = manager
        .retrieve_profile_by_uuid(uuid, key)
        .await
        .map_err(|_| AVATAR)?;
    let Some(path) = profile.avatar else {
        return Ok(None);
    };
    if let Ok(Some(cached)) = manager.store().profile_avatar(uuid, key, &path).await {
        return Ok(Some(cached));
    }
    let encrypted = avatar_cdn(manager, &path).await?;
    let avatar = ProfileCipher::new(key)
        .decrypt_avatar(&encrypted)
        .map_err(|_| AVATAR)?;
    let _ = manager
        .store()
        .clone()
        .save_profile_avatar(uuid, key, &path, &avatar)
        .await;
    Ok(Some(avatar))
}

pub async fn group_avatar(manager: &Device, key: [u8; 32], path: &str) -> Result<Vec<u8>> {
    use presage::{
        libsignal_service::{
            groups_v2::GroupOperations,
            zkgroup::groups::{GroupMasterKey, GroupSecretParams},
        },
        store::ContentsStore,
    };
    if let Ok(Some(cached)) = manager.store().group_avatar(key, path).await {
        return Ok(cached);
    }
    let encrypted = avatar_cdn(manager, path).await?;
    let params = GroupSecretParams::derive_from_master_key(GroupMasterKey::new(key));
    let avatar = GroupOperations::new(params)
        .decrypt_avatar(&encrypted)
        .ok_or(AVATAR)?;
    let _ = manager.store().save_group_avatar(key, path, &avatar).await;
    Ok(avatar)
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::io::Cursor;

    #[tokio::test]
    async fn automatic_long_text_limits_both_declared_and_actual_size() {
        let mut pointer = AttachmentPointer::default();
        assert_eq!(checked_size(&pointer, MAX_LONG_TEXT), Err(FAILED));
        pointer.size = Some(u32::MAX);
        assert_eq!(checked_size(&pointer, MAX_LONG_TEXT), Err(OVERSIZE));
        pointer.size = Some(MAX_LONG_TEXT as u32);
        let size = checked_size(&pointer, MAX_LONG_TEXT).unwrap();
        let mut stream = Cursor::new(vec![0; MAX_LONG_TEXT * 2]);
        assert_eq!(
            read_bounded(&mut stream, Some(1), size).await,
            Err(OVERSIZE)
        );
        assert_eq!(
            stream.position(),
            (MAX_LONG_TEXT + MAX_LONG_TEXT.div_ceil(20) + 65) as u64
        );
    }

    #[tokio::test]
    async fn capped_reads_stop_at_the_limit_and_ignore_lying_lengths() {
        let mut stream = Cursor::new(vec![0; 100]);
        assert_eq!(read_capped(&mut stream, Some(10), 50).await, Err(OVERSIZE));
        assert_eq!(stream.position(), 51);
        // A huge declared length must not drive the allocation.
        assert_eq!(
            read_capped(Cursor::new(vec![1; 5]), Some(u64::MAX), 50).await,
            Err(OVERSIZE)
        );
        assert_eq!(
            read_capped(Cursor::new(vec![1; 5]), Some(5), 50)
                .await
                .unwrap(),
            vec![1; 5]
        );
    }

    #[tokio::test]
    async fn bounds_are_enforced_even_without_a_reliable_content_length() {
        let mut stream = Cursor::new(vec![0; 10_000]);
        assert_eq!(
            read_bounded(&mut stream, Some(10_000), 100).await,
            Err(OVERSIZE)
        );
        assert_eq!(stream.position(), 0);
        assert_eq!(read_bounded(&mut stream, None, 100).await, Err(OVERSIZE));
        assert_eq!(stream.position(), 606);
        assert_eq!(
            read_bounded(&mut stream, Some(1), 1000).await,
            Err(OVERSIZE)
        );
        assert_eq!(stream.position(), 606 + 1115);
        let data = vec![1; 1114];
        assert_eq!(
            read_bounded(Cursor::new(&data), None, 1000).await.unwrap(),
            data
        );
    }
}
