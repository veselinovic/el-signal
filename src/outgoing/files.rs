// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use super::MAX_FILE;
use crate::Result;
use presage::libsignal_service::sender::AttachmentSpec;
use std::{
    fs::{File, Permissions},
    io::{Read, Write},
    os::unix::fs::PermissionsExt,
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

pub(super) async fn check_destination(path: PathBuf) -> Result<PathBuf> {
    const INVALID: &str = "Choose a new local file";
    if !path.is_absolute() {
        return Err(INVALID);
    }
    file_work(INVALID, move || {
        if path.exists() {
            return Err(INVALID);
        }
        Ok(path)
    })
    .await
}

const SAVE_FAILED: &str = "Cannot save attachment";

async fn stage_download(path: PathBuf, data: Vec<u8>) -> Result<NamedTempFile> {
    file_work(SAVE_FAILED, move || {
        let dir = path.parent().ok_or(SAVE_FAILED)?;
        let mut file = tempfile::Builder::new()
            .prefix(".el-signal-download-")
            .permissions(Permissions::from_mode(0o600))
            .tempfile_in(dir)
            .map_err(|_| SAVE_FAILED)?;
        file.write_all(&data)
            .and_then(|()| file.as_file().sync_all())
            .map_err(|_| SAVE_FAILED)?;
        Ok(file)
    })
    .await
}

// A blocking worker can outlive a cancelled request. Only the live future
// may publish the file. This final metadata operation can still block.
fn publish_download(file: NamedTempFile, path: &Path) -> Result<()> {
    file.persist_noclobber(path).map_err(|_| SAVE_FAILED)?;
    Ok(())
}

pub(super) async fn save_new(path: &Path, data: Vec<u8>) -> Result<()> {
    let file = stage_download(path.to_owned(), data).await?;
    publish_download(file, path)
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

    // Keep the one blocking thread occupied until the save has been polled.
    // A subsequent job on that same thread lets us wait for detached writes.
    fn race_download(cancel: bool) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        runtime.block_on(async {
            let (release, blocked) = std::sync::mpsc::channel();
            let worker = tokio::task::spawn_blocking(move || {
                let _ = blocked.recv_timeout(Duration::from_secs(5));
            });
            let mut save = Box::pin(save_new(&path, b"download".to_vec()));
            assert!(futures::poll!(&mut save).is_pending());
            if cancel {
                drop(save);
                release.send(()).unwrap();
            } else {
                std::fs::write(&path, b"existing").unwrap();
                release.send(()).unwrap();
                assert!(save.await.is_err());
            }
            worker.await.unwrap();
            tokio::task::spawn_blocking(|| ()).await.unwrap();
        });
        drop(runtime);
        if cancel {
            assert!(!path.exists());
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0);
        } else {
            assert_eq!(std::fs::read(&path).unwrap(), b"existing");
            assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
        }
    }

    #[test]
    fn cancelled_download_never_publishes() {
        race_download(true);
    }

    #[test]
    fn destination_created_during_download_survives() {
        race_download(false);
    }

    #[tokio::test]
    async fn downloads_never_replace_files_or_leave_partial_ones() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        assert!(check_destination("relative.bin".into()).await.is_err());
        assert_eq!(check_destination(path.clone()).await.unwrap(), path);
        save_new(&path, b"first".to_vec()).await.unwrap();
        assert!(check_destination(path.clone()).await.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"first");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(save_new(&path, b"second".to_vec()).await.is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"first");
        assert!(
            save_new(&dir.path().join("missing/file.bin"), b"x".to_vec())
                .await
                .is_err()
        );
        // Only the saved file remains: no temporary leftovers.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }
}
