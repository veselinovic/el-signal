// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

//! User-initiated actions. Resolve message authors and attachment pointers
//! from local encrypted history, never from client-supplied identity fields.
use crate::{MessageRef, Result, client::Device};
use base64::{Engine, engine::general_purpose::STANDARD};
use image::{
    AnimationDecoder, DynamicImage, Frame, ImageDecoder, ImageFormat, ImageReader, Limits,
    codecs::gif::{GifDecoder, GifEncoder, Repeat},
};
use presage::{
    libsignal_service::{content::ContentBody, protocol::ServiceId, sender::AttachmentSpec},
    proto::{
        AttachmentPointer, DataMessage, EditMessage, GroupContextV2,
        data_message::{
            Delete, PollCreate, PollTerminate, PollVote, ProtocolVersion, Quote, Reaction,
        },
    },
    store::{ContentsStore, Thread},
};
use serde::Deserialize;
use std::{
    fs::File,
    io::{Cursor, Read, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

const MAX_PREVIEW: usize = 8 * 1024 * 1024;
const MAX_FILE: u64 = 25 * 1024 * 1024;
// Bound the work and the reply for animated previews.
const MAX_FRAMES: usize = 150;
const MAX_ANIMATION: usize = 4 * 1024 * 1024;
const PREVIEW_SIZE: (u32, u32) = (320, 240);

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Action {
    Poll {
        question: String,
        options: Vec<String>,
        multiple: bool,
    },
    Vote {
        target: MessageRef,
        choices: Vec<u32>,
    },
    EndPoll {
        target: MessageRef,
    },
    Attach {
        path: PathBuf,
    },
    Reply {
        target: MessageRef,
    },
    React {
        target: MessageRef,
        emoji: String,
        #[serde(default)]
        remove: bool,
    },
    Edit {
        target: MessageRef,
    },
    Delete {
        target: MessageRef,
    },
}

fn read_file(path: &Path) -> Result<(AttachmentSpec, Vec<u8>)> {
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

pub async fn download(
    manager: &Device,
    thread: &Thread,
    ts: MessageRef,
    index: usize,
    path: PathBuf,
) -> Result<()> {
    if !path.is_absolute() || path.exists() {
        return Err("Choose a new local file");
    }
    let pointer = attachment(manager, thread, ts, index).await?;
    if pointer.size.is_none_or(|n| u64::from(n) > MAX_FILE) {
        return Err("Unknown attachment size or over 25 MiB");
    }
    let data = crate::attachments::fetch(manager, &pointer, MAX_FILE as usize).await?;
    save_new(&path, &data)
}

// Write next to the destination, then link it into place without replacing
// anything. A failed write or a cancelled request leaves no partial file:
// the temporary file is removed when dropped.
fn save_new(path: &Path, data: &[u8]) -> Result<()> {
    const FAILED: &str = "Cannot save attachment";
    let dir = path.parent().ok_or(FAILED)?;
    let mut file = tempfile::Builder::new()
        .prefix(".el-signal-download-")
        .permissions(std::fs::Permissions::from_mode(0o600))
        .tempfile_in(dir)
        .map_err(|_| FAILED)?;
    file.write_all(data)
        .and_then(|()| file.as_file().sync_all())
        .map_err(|_| FAILED)?;
    file.persist_noclobber(path).map_err(|_| FAILED)?;
    Ok(())
}

async fn attachment(
    manager: &Device,
    thread: &Thread,
    ts: MessageRef,
    index: usize,
) -> Result<AttachmentPointer> {
    let store = manager.store();
    let (ts, author) = ts.parts()?;
    let msg = store
        .lookup_message(thread, ts, author)
        .await
        .map_err(|_| "Cannot read history")?
        .ok_or("Message unavailable")?;
    let ContentBody::DataMessage(d) = msg.body else {
        return Err("No attachments");
    };
    d.attachments
        .into_iter()
        .nth(index)
        .ok_or("Attachment unavailable")
}

pub fn playable_audio(pointer: &AttachmentPointer) -> bool {
    use presage::proto::attachment_pointer::Flags;
    pointer
        .size
        .is_some_and(|n| (1..=MAX_FILE).contains(&u64::from(n)))
        && (pointer.flags.unwrap_or_default() & Flags::VoiceMessage as u32 != 0
            || pointer.content_type.as_deref().is_some_and(|mime| {
                mime.get(..6)
                    .is_some_and(|prefix| prefix.eq_ignore_ascii_case("audio/"))
            }))
}

// Signal sends GIFs, including Giphy picks, as short MP4 videos with the
// GIF flag set. They are shown inline once converted back to a GIF.
pub fn animated_clip(pointer: &AttachmentPointer) -> bool {
    use presage::proto::attachment_pointer::Flags;
    pointer
        .size
        .is_some_and(|n| (1..=MAX_PREVIEW).contains(&(n as usize)))
        && pointer.flags.unwrap_or_default() & Flags::Gif as u32 != 0
        && pointer
            .content_type
            .as_deref()
            .is_some_and(|mime| mime.eq_ignore_ascii_case("video/mp4"))
}

// Convert an MP4 clip to a small looping GIF with ffmpeg. The decrypted clip
// lives only in a private temporary file (mode 0600) removed on return, and
// ffmpeg is killed if the request times out.
async fn clip_gif(data: Vec<u8>, ffmpeg: &Path) -> Result<String> {
    use std::process::Stdio;
    use tokio::io::AsyncReadExt;
    const FAILED: &str = "Cannot convert animation";
    if !ffmpeg.is_absolute() {
        return Err(FAILED);
    }
    let mut clip = tempfile::Builder::new()
        .prefix("el-signal-clip-")
        .tempfile()
        .map_err(|_| FAILED)?;
    clip.write_all(&data).map_err(|_| FAILED)?;
    drop(data);
    let mut child = tokio::process::Command::new(ffmpeg)
        .args([
            "-nostdin",
            "-v",
            "error",
            "-protocol_whitelist",
            "file",
            "-f",
            "mp4",
            "-i",
        ])
        .arg(clip.path())
        .args([
            "-t",
            "15",
            "-an",
            "-vf",
            "fps=15,scale=320:240:force_original_aspect_ratio=decrease:flags=lanczos,\
             split[a][b];[a]palettegen=stats_mode=diff[p];[b][p]paletteuse",
            "-loop",
            "0",
            "-f",
            "gif",
            "-",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|_| FAILED)?;
    let mut gif = Vec::new();
    child
        .stdout
        .take()
        .ok_or(FAILED)?
        .take(MAX_ANIMATION as u64 + 1)
        .read_to_end(&mut gif)
        .await
        .map_err(|_| FAILED)?;
    if gif.len() > MAX_ANIMATION {
        return Err("Animation too large. Use Save attachment");
    }
    if !child.wait().await.map_err(|_| FAILED)?.success() || !gif.starts_with(b"GIF8") {
        return Err(FAILED);
    }
    Ok(STANDARD.encode(gif))
}

pub async fn preview(
    manager: &Device,
    thread: &Thread,
    ts: MessageRef,
    index: usize,
    animate: bool,
    ffmpeg: Option<PathBuf>,
) -> Result<String> {
    let pointer = attachment(manager, thread, ts, index).await?;
    if !animated_clip(&pointer) {
        return fetch_image(manager, pointer, false, animate).await;
    }
    let ffmpeg = ffmpeg
        .filter(|_| animate)
        .ok_or("Install FFmpeg to show animations")?;
    let data = crate::attachments::fetch(manager, &pointer, MAX_PREVIEW).await?;
    clip_gif(data, &ffmpeg).await
}

pub fn preview_format(pointer: &AttachmentPointer) -> Option<ImageFormat> {
    if !(1..=MAX_PREVIEW).contains(&(pointer.size? as usize)) {
        return None;
    }
    original_format(pointer)
}

pub fn original_format(pointer: &AttachmentPointer) -> Option<ImageFormat> {
    if !(1..=MAX_FILE).contains(&u64::from(pointer.size?)) {
        return None;
    }
    match pointer.content_type.as_deref()? {
        "image/png" => Some(ImageFormat::Png),
        "image/jpeg" => Some(ImageFormat::Jpeg),
        "image/gif" => Some(ImageFormat::Gif),
        "image/webp" => Some(ImageFormat::WebP),
        _ => None,
    }
}

fn limits() -> Limits {
    let mut limits = Limits::default();
    limits.max_image_width = Some(8192);
    limits.max_image_height = Some(8192);
    limits.max_alloc = Some(96 * 1024 * 1024);
    limits
}

fn decode(data: &[u8], format: ImageFormat) -> Result<DynamicImage> {
    let mut reader = ImageReader::with_format(Cursor::new(data), format);
    reader.limits(limits());
    reader.decode().map_err(|_| "Invalid or oversized image")
}

fn encode_png(image: DynamicImage) -> Result<String> {
    let mut png = Cursor::new(Vec::new());
    image
        .write_to(&mut png, ImageFormat::Png)
        .map_err(|_| "Cannot encode preview")?;
    Ok(STANDARD.encode(png.into_inner()))
}

// Scale every frame of an animated GIF to preview size and re-encode it as
// a looping GIF. Returns None for a still image, which becomes a PNG preview.
fn animated_preview(data: &[u8]) -> Result<Option<String>> {
    const INVALID: &str = "Invalid or oversized image";
    let mut decoder = GifDecoder::new(Cursor::new(data)).map_err(|_| INVALID)?;
    decoder.set_limits(limits()).map_err(|_| INVALID)?;
    let (width, height) = decoder.dimensions();
    // Same aspect-preserving fit as DynamicImage::thumbnail.
    let scale = f64::min(
        f64::from(PREVIEW_SIZE.0.min(width)) / f64::from(width.max(1)),
        f64::from(PREVIEW_SIZE.1.min(height)) / f64::from(height.max(1)),
    );
    let size = (
        ((f64::from(width) * scale).round() as u32).max(1),
        ((f64::from(height) * scale).round() as u32).max(1),
    );
    let mut frames = Vec::new();
    // Frames decode lazily; only the scaled copies are kept.
    for frame in decoder.into_frames().take(MAX_FRAMES) {
        let frame = frame.map_err(|_| INVALID)?;
        let delay = frame.delay();
        let small = image::imageops::thumbnail(frame.buffer(), size.0, size.1);
        frames.push(Frame::from_parts(small, 0, 0, delay));
    }
    if frames.len() < 2 {
        return Ok(None);
    }
    let mut gif = Vec::new();
    {
        let mut encoder = GifEncoder::new_with_speed(&mut gif, 10);
        encoder
            .set_repeat(Repeat::Infinite)
            .map_err(|_| "Cannot encode preview")?;
        encoder
            .encode_frames(frames)
            .map_err(|_| "Cannot encode preview")?;
    }
    if gif.len() > MAX_ANIMATION {
        return Ok(None);
    }
    Ok(Some(STANDARD.encode(gif)))
}

fn image_response(
    data: Vec<u8>,
    format: ImageFormat,
    original: bool,
    animate: bool,
) -> Result<String> {
    if data.len() as u64 > MAX_FILE || (!original && data.len() > MAX_PREVIEW) {
        return Err("Image exceeds size limit");
    }
    if !original
        && animate
        && format == ImageFormat::Gif
        && let Some(gif) = animated_preview(&data)?
    {
        return Ok(gif);
    }
    let image = decode(&data, format)?;
    if original {
        return Ok(STANDARD.encode(data));
    }
    encode_png(image.thumbnail(
        image.width().min(PREVIEW_SIZE.0),
        image.height().min(PREVIEW_SIZE.1),
    ))
}

pub fn group_photo(path: &Path) -> Result<Vec<u8>> {
    let (_, data) = read_file(path)?;
    let format = image::guess_format(&data).map_err(|_| "Choose a JPEG, PNG, GIF or WebP image")?;
    let mut reader = ImageReader::with_format(Cursor::new(data), format);
    reader.limits(limits());
    let mut decoder = reader
        .into_decoder()
        .map_err(|_| "Invalid or oversized image")?;
    let orientation = decoder
        .orientation()
        .map_err(|_| "Invalid image orientation")?;
    let mut image =
        DynamicImage::from_decoder(decoder).map_err(|_| "Invalid or oversized image")?;
    image.apply_orientation(orientation);
    let side = image.width().min(image.height()).min(512);
    if side == 0 {
        return Err("Empty image");
    }
    // Re-encode just the pixels, dropping location and other metadata.
    // Composite transparent pixels so invisible RGB data stays private.
    let mut photo = DynamicImage::ImageRgb8(image::RgbImage::from_pixel(
        side,
        side,
        image::Rgb([255; 3]),
    ));
    image::imageops::overlay(&mut photo, &square(image).thumbnail_exact(side, side), 0, 0);
    let mut bytes = Vec::new();
    image::codecs::jpeg::JpegEncoder::new_with_quality(&mut bytes, 85)
        .encode_image(&photo)
        .map_err(|_| "Could not encode group image")?;
    Ok(bytes)
}

fn square(image: DynamicImage) -> DynamicImage {
    let side = image.width().min(image.height());
    image.crop_imm(
        (image.width() - side) / 2,
        (image.height() - side) / 2,
        side,
        side,
    )
}

pub fn avatar_png(data: Vec<u8>) -> Result<String> {
    if data.len() > MAX_PREVIEW {
        return Err("Avatar exceeds 8 MiB");
    }
    let format = image::guess_format(&data).map_err(|_| "Unknown avatar format")?;
    let image = decode(&data, format)?;
    let mut icon = square(image).thumbnail_exact(24, 24).into_rgba8();
    // Soften the outer pixel of the circle against any Emacs theme.
    for (x, y, pixel) in icon.enumerate_pixels_mut() {
        let distance = (x as f32 - 11.5).hypot(y as f32 - 11.5);
        pixel[3] = (pixel[3] as f32 * (12.5 - distance).clamp(0.0, 1.0)) as u8;
    }
    encode_png(DynamicImage::ImageRgba8(icon))
}

pub async fn image_attachment(
    manager: &Device,
    thread: &Thread,
    ts: MessageRef,
    index: usize,
    original: bool,
    animate: bool,
) -> Result<String> {
    let pointer = attachment(manager, thread, ts, index).await?;
    fetch_image(manager, pointer, original, animate).await
}

async fn fetch_image(
    manager: &Device,
    pointer: AttachmentPointer,
    original: bool,
    animate: bool,
) -> Result<String> {
    let format = if original {
        original_format(&pointer).ok_or("Unsupported image or over 25 MiB")?
    } else {
        preview_format(&pointer).ok_or("Unsupported image or over 8 MiB")?
    };
    let data = crate::attachments::fetch(
        manager,
        &pointer,
        if original {
            MAX_FILE as usize
        } else {
            MAX_PREVIEW
        },
    )
    .await?;
    tokio::task::spawn_blocking(move || image_response(data, format, original, animate))
        .await
        .map_err(|_| "Cannot process preview")?
}

fn message_text(text: String) -> Option<String> {
    (!text.trim().is_empty()).then_some(text)
}

// Current Signal apps (the iPhone app included) identify authors by the
// 16-byte ACI. Keep the text form for older clients.
fn aci_binary(author: ServiceId) -> Option<Vec<u8>> {
    match author {
        ServiceId::Aci(aci) => Some(aci.service_id_binary()),
        ServiceId::Pni(_) => None,
    }
}

pub async fn compose(
    manager: &Device,
    thread: &Thread,
    ts: u64,
    text: String,
    action: Option<Action>,
) -> Result<ContentBody> {
    if text.trim().is_empty()
        && matches!(
            action,
            None | Some(Action::Reply { .. } | Action::Edit { .. })
        )
    {
        return Err("Empty message");
    }
    let mut data = DataMessage {
        body: message_text(text),
        timestamp: Some(ts),
        ..Default::default()
    };
    let Some(action) = action else {
        return Ok(data.into());
    };
    if matches!(
        action,
        Action::Poll { .. } | Action::Vote { .. } | Action::EndPoll { .. }
    ) {
        if !matches!(thread, Thread::Group(_)) || data.body.is_some() {
            return Err("Send polls separately in a group chat");
        }
        data.required_protocol_version = Some(ProtocolVersion::Polls as u32);
    }
    if let Action::Poll {
        question,
        options,
        multiple,
    } = action
    {
        let poll = PollCreate {
            question: Some(question),
            options,
            allow_multiple: Some(multiple),
        };
        if !crate::database::polls::valid(&poll) {
            return Err("Enter a question and 2 to 10 nonempty options");
        }
        data.poll_create = Some(poll);
        return Ok(data.into());
    }
    let (target, expected_author) = match &action {
        Action::Poll { .. } => unreachable!(),
        Action::Vote { target, .. } | Action::EndPoll { target } => target.parts()?,
        Action::Attach { path } => {
            let (spec, bytes) = read_file(path)?;
            data.attachments.push(
                manager
                    .upload_attachment(spec, bytes)
                    .await
                    .map_err(|_| "Cannot upload attachment")?
                    .map_err(|_| "Attachment upload failed")?,
            );
            return Ok(data.into());
        }
        Action::Reply { target }
        | Action::React { target, .. }
        | Action::Edit { target }
        | Action::Delete { target } => target.parts()?,
    };
    let original = manager
        .store()
        .lookup_message(thread, target, expected_author)
        .await
        .map_err(|_| "Cannot read history")?
        .ok_or("Message unavailable")?;
    let author = original.metadata.sender;
    let ContentBody::DataMessage(original) = original.body else {
        return Err("Unsupported message");
    };
    if original.reaction.is_some() {
        return Err("Choose a message instead of a reaction");
    }
    if matches!(
        action,
        Action::Edit { .. } | Action::Delete { .. } | Action::EndPoll { .. }
    ) && author != ServiceId::Aci(manager.registration_data().service_ids.aci())
    {
        return Err("Only your own messages can be changed");
    }
    match action {
        Action::Vote { .. } | Action::EndPoll { .. } => {
            let poll = original.poll_create.ok_or("Choose a poll")?;
            let me = manager.registration_data().service_ids.aci();
            let results = manager
                .store()
                .0
                .poll_results(
                    thread,
                    target as i64,
                    &author.service_id_string(),
                    me.into(),
                    &poll,
                )
                .await
                .map_err(|_| "Cannot read poll")?;
            if results.closed {
                return Err("Poll already closed");
            }
            if let Action::Vote { choices, .. } = action {
                crate::database::polls::ballot(&poll, &choices).ok_or("Invalid poll selection")?;
                data.poll_vote = Some(PollVote {
                    target_sent_timestamp: Some(target),
                    target_author_aci_binary: Some(
                        aci_binary(author).ok_or("Invalid poll author")?,
                    ),
                    option_indexes: choices,
                    vote_count: Some(results.version.checked_add(1).ok_or("Vote limit reached")?),
                });
            } else {
                data.poll_terminate = Some(PollTerminate {
                    target_sent_timestamp: Some(target),
                });
            }
        }
        Action::Reply { .. } => {
            data.quote = Some(Quote {
                id: Some(target),
                author_aci: Some(author.service_id_string()),
                author_aci_binary: aci_binary(author),
                text: original.body,
                ..Default::default()
            })
        }
        Action::React { emoji, remove, .. } => {
            if emoji.trim().is_empty() {
                return Err("Choose an emoji");
            }
            data.reaction = Some(Reaction {
                emoji: Some(emoji),
                target_author_aci: Some(author.service_id_string()),
                target_author_aci_binary: aci_binary(author),
                target_sent_timestamp: Some(target),
                remove: Some(remove),
            });
        }
        Action::Delete { .. } => {
            data.delete = Some(Delete {
                target_sent_timestamp: Some(target),
            })
        }
        Action::Edit { .. } => {
            if original.poll_create.is_some() {
                return Err("Polls cannot be edited");
            }
            if !original.attachments.is_empty() {
                return Err("Edit attachments on the phone");
            }
            if let Thread::Group(key) = thread {
                let group = manager
                    .store()
                    .group(*key)
                    .await
                    .map_err(|_| "Cannot load group")?
                    .ok_or("Unknown group")?;
                data.group_v2 = Some(GroupContextV2 {
                    master_key: Some(key.to_vec()),
                    revision: Some(group.revision),
                    ..Default::default()
                });
            }
            let version = manager
                .store()
                .expire_timer(thread)
                .await
                .map_err(|_| "Cannot read the disappearing message timer")?
                .map(|(_, version)| version);
            return Ok(edit_body(target, data, original, version));
        }
        Action::Poll { .. } | Action::Attach { .. } => unreachable!(),
    }
    Ok(data.into())
}

fn edit_body(
    target: u64,
    mut data: DataMessage,
    original: DataMessage,
    timer_version: Option<u32>,
) -> ContentBody {
    // The store keeps the reference only, separate from editable body text.
    data.quote = original.quote;
    // Presage adds the timer to new messages, but not to edits.
    data.expire_timer = original.expire_timer;
    data.expire_timer_version = timer_version;
    ContentBody::EditMessage(EditMessage {
        target_sent_timestamp: Some(target),
        data_message: Some(data),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blank_captions_are_absent_and_nonblank_spacing_is_preserved() {
        assert_eq!(message_text("  \t\n".into()), None);
        assert_eq!(
            message_text(" caption ".into()).as_deref(),
            Some(" caption ")
        );
    }

    #[test]
    fn outgoing_edit_keeps_reply_reference_separate_from_text() {
        let quote = Quote {
            id: Some(42),
            author_aci: Some("author".into()),
            ..Default::default()
        };
        let data = DataMessage {
            body: Some("updated".into()),
            ..Default::default()
        };
        let original = DataMessage {
            body: Some("original".into()),
            quote: Some(quote.clone()),
            expire_timer: Some(60),
            ..Default::default()
        };
        let ContentBody::EditMessage(edit) = edit_body(51, data, original, Some(7)) else {
            panic!("expected an edit");
        };
        assert_eq!(edit.target_sent_timestamp, Some(51));
        let msg = edit.data_message.unwrap();
        assert_eq!(msg.body(), "updated");
        assert_eq!(msg.quote, Some(quote));
        // Presage adds timers to new messages only, so edits bring their own.
        assert_eq!(msg.expire_timer, Some(60));
        assert_eq!(msg.expire_timer_version, Some(7));
    }

    #[test]
    fn author_references_carry_the_binary_aci() {
        use presage::libsignal_service::{prelude::Uuid, protocol::Aci};
        let uuid = Uuid::from_u128(0x0102_0304_0506_0708_090a_0b0c_0d0e_0f10);
        let aci = Aci::from(uuid);
        let binary = aci_binary(ServiceId::Aci(aci)).unwrap();
        assert_eq!(binary, uuid.as_bytes().to_vec());
        let reaction = Reaction {
            target_author_aci_binary: Some(binary),
            ..Default::default()
        };
        assert_eq!(reaction.parse_target_author_aci(), Some(aci));
        assert!(aci_binary(ServiceId::Pni(uuid.into())).is_none());
    }

    #[test]
    fn downloads_never_replace_files_or_leave_partial_ones() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("file.bin");
        save_new(&path, b"first").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"first");
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert!(save_new(&path, b"second").is_err());
        assert_eq!(std::fs::read(&path).unwrap(), b"first");
        assert!(save_new(&dir.path().join("missing/file.bin"), b"x").is_err());
        // Only the saved file remains: no temporary leftovers.
        assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);
    }

    #[test]
    fn group_photo_crops_resizes_and_rejects_invalid_files() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.png");
        let image = image::RgbaImage::from_fn(1200, 600, |x, _| {
            if (300..900).contains(&x) {
                image::Rgba([1, 2, 3, 0])
            } else {
                image::Rgba([255, 0, 0, 255])
            }
        });
        image.save(&path).unwrap();
        let jpeg = group_photo(&path).unwrap();
        let result = image::load_from_memory_with_format(&jpeg, ImageFormat::Jpeg)
            .unwrap()
            .into_rgb8();
        assert_eq!(result.dimensions(), (512, 512));
        assert!(result.pixels().all(|p| p.0.iter().all(|v| *v > 245)));
        std::fs::write(&path, b"invalid").unwrap();
        assert!(group_photo(&path).is_err());
        assert!(group_photo(dir.path()).is_err());
    }

    #[test]
    fn inbox_avatar_is_cropped_and_round() {
        let mut data = Cursor::new(Vec::new());
        let mut photo = image::RgbImage::new(120, 60);
        for x in 30..90 {
            for y in 0..60 {
                photo.put_pixel(x, y, image::Rgb([255, 0, 0]));
            }
        }
        photo.write_to(&mut data, ImageFormat::Png).unwrap();
        let bytes = STANDARD
            .decode(avatar_png(data.into_inner()).unwrap())
            .unwrap();
        let avatar = image::load_from_memory_with_format(&bytes, ImageFormat::Png)
            .unwrap()
            .into_rgba8();
        assert_eq!(avatar.dimensions(), (24, 24));
        assert_eq!(avatar[(0, 0)][3], 0);
        assert_eq!(avatar[(4, 12)].0, [255, 0, 0, 255]);
        assert!(avatar_png(b"invalid".to_vec()).is_err());
    }

    #[test]
    fn audio_requires_known_bounded_size_and_audio_type_or_voice_flag() {
        let mut pointer = AttachmentPointer {
            content_type: Some("application/octet-stream".into()),
            size: Some(512),
            ..Default::default()
        };
        assert!(!playable_audio(&pointer));
        pointer.flags = Some(1);
        assert!(playable_audio(&pointer));
        for size in [None, Some(0), Some(MAX_FILE as u32 + 1)] {
            pointer.size = size;
            assert!(!playable_audio(&pointer));
        }
    }

    #[test]
    fn preview_filters_attachments_before_download() {
        let mut pointer = presage::proto::AttachmentPointer {
            content_type: Some("image/jpeg".into()),
            size: Some(8_388_608),
            ..Default::default()
        };
        assert!(preview_format(&pointer).is_some());
        pointer.size = Some(8_388_609);
        assert!(preview_format(&pointer).is_none());
        assert_eq!(original_format(&pointer), Some(ImageFormat::Jpeg));
        pointer.size = Some(25 * 1024 * 1024 + 1);
        assert!(original_format(&pointer).is_none());
        pointer.size = None;
        assert!(preview_format(&pointer).is_none());
        pointer.size = Some(100);
        pointer.content_type = Some("image/svg+xml".into());
        assert!(preview_format(&pointer).is_none());
    }

    #[test]
    fn preview_returns_bounded_png_and_rejects_invalid_data() {
        use image::RgbImage;
        let mut data = std::io::Cursor::new(Vec::new());
        RgbImage::new(800, 400)
            .write_to(&mut data, ImageFormat::Png)
            .unwrap();
        let original =
            image_response(data.get_ref().clone(), ImageFormat::Png, true, false).unwrap();
        assert_eq!(STANDARD.decode(original).unwrap(), *data.get_ref());
        let encoded = image_response(data.into_inner(), ImageFormat::Png, false, true).unwrap();
        let bytes = STANDARD.decode(encoded).unwrap();
        let decoded = image::load_from_memory_with_format(&bytes, ImageFormat::Png).unwrap();
        assert_eq!((decoded.width(), decoded.height()), (320, 160));
        assert!(image_response(b"not an image".to_vec(), ImageFormat::Png, true, false).is_err());
        assert!(image_response(vec![0; 8_388_609], ImageFormat::Jpeg, false, true).is_err());
    }

    #[test]
    fn giphy_clips_are_flagged_mp4_within_preview_size() {
        let mut pointer = AttachmentPointer {
            content_type: Some("video/mp4".into()),
            size: Some(1024),
            flags: Some(8),
            ..Default::default()
        };
        assert!(animated_clip(&pointer));
        pointer.flags = Some(0);
        assert!(!animated_clip(&pointer));
        pointer.flags = Some(8);
        pointer.size = Some(MAX_PREVIEW as u32 + 1);
        assert!(!animated_clip(&pointer));
        pointer.size = Some(1024);
        pointer.content_type = Some("image/gif".into());
        assert!(!animated_clip(&pointer));
    }

    // Needs ffmpeg on PATH; skipped otherwise.
    #[tokio::test]
    async fn clip_converts_to_a_bounded_looping_gif() {
        let Ok(ffmpeg) = which("ffmpeg") else { return };
        let dir = tempfile::tempdir().unwrap();
        let mp4 = dir.path().join("clip.mp4");
        let made = std::process::Command::new(&ffmpeg)
            .args([
                "-v",
                "error",
                "-f",
                "lavfi",
                "-i",
                "testsrc=size=640x360:rate=10",
                "-t",
                "1",
                "-pix_fmt",
                "yuv420p",
            ])
            .arg(&mp4)
            .status()
            .unwrap();
        assert!(made.success());
        let bytes = STANDARD
            .decode(
                clip_gif(std::fs::read(&mp4).unwrap(), &ffmpeg)
                    .await
                    .unwrap(),
            )
            .unwrap();
        let frames = GifDecoder::new(Cursor::new(bytes))
            .unwrap()
            .into_frames()
            .collect_frames()
            .unwrap();
        assert!(frames.len() > 1);
        assert_eq!(frames[0].buffer().dimensions(), (320, 180));
        assert!(clip_gif(b"not a video".to_vec(), &ffmpeg).await.is_err());
        assert!(clip_gif(Vec::new(), Path::new("ffmpeg")).await.is_err());
    }

    fn which(name: &str) -> std::result::Result<PathBuf, ()> {
        std::env::var_os("PATH")
            .and_then(|paths| {
                std::env::split_paths(&paths)
                    .map(|dir| dir.join(name))
                    .find(|path| path.is_file())
            })
            .ok_or(())
    }

    fn gif(frames: u32) -> Vec<u8> {
        let mut data = Vec::new();
        {
            let mut encoder = GifEncoder::new(&mut data);
            encoder
                .encode_frames((0..frames).map(|i| {
                    let shade = (i * 60) as u8;
                    Frame::from_parts(
                        image::RgbaImage::from_pixel(800, 400, image::Rgba([shade, 0, 0, 255])),
                        0,
                        0,
                        image::Delay::from_numer_denom_ms(100, 1),
                    )
                }))
                .unwrap();
        }
        data
    }

    #[test]
    fn animated_gif_preview_stays_animated_and_bounded() {
        let encoded = image_response(gif(3), ImageFormat::Gif, false, true).unwrap();
        let bytes = STANDARD.decode(encoded).unwrap();
        assert!(bytes.starts_with(b"GIF8"));
        let frames = GifDecoder::new(Cursor::new(bytes))
            .unwrap()
            .into_frames()
            .collect_frames()
            .unwrap();
        assert_eq!(frames.len(), 3);
        assert_eq!(frames[0].buffer().dimensions(), (320, 160));
        assert_eq!(frames[0].delay(), image::Delay::from_numer_denom_ms(100, 1));
    }

    #[test]
    fn still_gifs_and_non_animating_clients_get_png() {
        for (data, animate) in [(gif(1), true), (gif(3), false)] {
            let bytes = STANDARD
                .decode(image_response(data, ImageFormat::Gif, false, animate).unwrap())
                .unwrap();
            assert!(bytes.starts_with(b"\x89PNG"));
        }
    }
    #[test]
    fn poll_actions_decode_and_validate_selections() {
        use serde_json::json;
        let action = serde_json::from_value::<Action>(
            json!({"kind":"poll","question":"When?","options":["Now","Later"],"multiple":true}),
        );
        assert!(action.is_ok());
        let poll = presage::proto::data_message::PollCreate {
            question: Some("When?".into()),
            options: vec!["Now".into(), "Later".into()],
            allow_multiple: Some(true),
        };
        assert_eq!(crate::database::polls::ballot(&poll, &[0, 1]), Some(3));
        assert_eq!(crate::database::polls::ballot(&poll, &[1, 1]), None);
        assert!(
            serde_json::from_value::<Action>(json!({"kind":"vote","target":42,"choices":[]}))
                .is_ok()
        );
        assert!(serde_json::from_value::<Action>(json!({"kind":"end_poll","target":42})).is_ok());
    }
}
