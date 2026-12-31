// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::MAX_FILE;
use crate::Result;
use presage::libsignal_service::sender::AttachmentSpec;
use std::{
    fs::File,
    io::{Read, Write},
    path::{Path, PathBuf},
};
use tempfile::NamedTempFile;

async fn file_work<T: Send + 'static>(
    failure: &'static str,
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| failure)?
}

pub(super) async fn read_upload(path: PathBuf) -> Result<(AttachmentSpec, Vec<u8>)> {
    file_work("Cannot read attachment", move || read_file(&path)).await
}

pub(super) async fn prepare_clip(data: Vec<u8>) -> Result<NamedTempFile> {
    const FAILED: &str = "Cannot convert animation";
    file_work(FAILED, move || {
        let mut clip = tempfile::Builder::new()
            .prefix("el-signal-clip-")
            .tempfile()
            .map_err(|_| FAILED)?;
        clip.write_all(&data).map_err(|_| FAILED)?;
        Ok(clip)
    })
    .await
}

// Group photos already run on a blocking worker.
pub(super) fn read_file(path: &Path) -> Result<(AttachmentSpec, Vec<u8>)> {
    if !path.is_absolute() || !path.is_file() {
        return Err("Choose a local file");
    }
    let mut data = Vec::new();
    File::open(path)
        .and_then(|f| f.take(MAX_FILE + 1).read_to_end(&mut data))
        .map_err(|_| "Cannot read attachment")?;
    if data.is_empty() || data.len() as u64 > MAX_FILE {
        return Err("Choose a nonempty file up to 25 MiB");
    }
    let content_type = match path
        .extension()
        .and_then(|e| e.to_str())
        .unwrap_or("")
        .to_ascii_lowercase()
        .as_str()
    {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "pdf" => "application/pdf",
        "txt" => "text/plain",
        _ => "application/octet-stream",
    };
    Ok((
        AttachmentSpec {
            content_type: content_type.into(),
            length: data.len(),
            file_name: path.file_name().map(|s| s.to_string_lossy().into_owned()),
            preview: None,
            voice_note: None,
            borderless: None,
            width: None,
            height: None,
            caption: None,
            blur_hash: None,
        },
        data,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test(flavor = "current_thread")]
    async fn file_work_yields_to_runtime() {
        let (started, wait) = tokio::sync::oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        let worker = file_work("File worker failed", move || {
            started.send(()).unwrap();
            blocked
                .recv_timeout(Duration::from_secs(2))
                .map_err(|_| "Runtime stalled")
        });
        let other = async {
            wait.await.unwrap();
            tokio::time::sleep(Duration::from_millis(1)).await;
            release.send(()).is_ok()
        };
        let (result, released) = tokio::join!(worker, other);
        assert_eq!(result, Ok(()));
        assert!(released);
    }

    #[tokio::test]
    async fn upload_size_boundaries() {
        let file = NamedTempFile::new().unwrap();
        let path = file.path().to_owned();
        assert!(read_upload(path.clone()).await.is_err());
        const LIMIT: u64 = 25 * 1024 * 1024;
        file.as_file().set_len(LIMIT).unwrap();
        let (spec, bytes) = read_upload(path.clone()).await.unwrap();
        assert_eq!(spec.length, LIMIT as usize);
        assert_eq!(bytes.len(), LIMIT as usize);
        file.as_file().set_len(LIMIT + 1).unwrap();
        assert!(read_upload(path).await.is_err());
    }
}
