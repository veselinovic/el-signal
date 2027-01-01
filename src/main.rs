// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

mod attachments;
mod client;
mod database;
#[cfg(test)]
mod expiry_tests;
mod outgoing;
mod protocol;
#[cfg(test)]
mod reconciliation_tests;
mod store;
#[cfg(test)]
mod tests;
mod unread;

use crate::store::ChatStore;
use database::Database;
use directories::BaseDirs;
use futures::channel::oneshot;
use presage::{Manager, libsignal_service::configuration::SignalServers, store::StateStore};
use protocol::{Command, Event, MessageRef, Request, emit, parse, reply};
use qrcode::{Color, QrCode};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{self, BufRead},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::{sync::mpsc, task::LocalSet, time::timeout};
use zeroize::Zeroizing;

type Result<T> = std::result::Result<T, &'static str>;
type Input = mpsc::Receiver<Request>;

fn qr(url: &str) -> Result<Vec<String>> {
    let code = QrCode::new(url.as_bytes()).map_err(|_| "QR code generation failed")?;
    Ok(code
        .to_colors()
        .chunks(code.width())
        .map(|row| {
            row.iter()
                .map(|color| if *color == Color::Dark { '1' } else { '0' })
                .collect()
        })
        .collect())
}

// Emacs passes the data directory as the only argument. Without one, use
// the platform's per-user data directory.
fn data_dir(arg: Option<std::ffi::OsString>) -> Result<PathBuf> {
    match arg {
        Some(dir) => {
            let dir = PathBuf::from(dir);
            if !dir.is_absolute() {
                return Err("The Signal data directory must be an absolute path");
            }
            Ok(dir)
        }
        None => BaseDirs::new()
            .map(|base| base.data_local_dir().join("el-signal"))
            .ok_or("Cannot find a per-user data directory"),
    }
}

fn lock(dir: &Path) -> Result<File> {
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|_| "Cannot create the Signal data directory")?;
    // A synced or shared configuration folder may grant wider access.
    let meta = fs::metadata(dir).map_err(|_| "Cannot read the Signal data directory")?;
    if !meta.is_dir() || meta.permissions().mode() & 0o077 != 0 {
        return Err("The Signal data directory must be private to your user (chmod 700)");
    }
    let lock = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(dir.join("device.lock"))
        .map_err(|_| "Cannot open device lock")?;
    lock.try_lock()
        .map_err(|_| "Another client has this Signal device open")?;
    Ok(lock)
}

// Hold the source lock through the rename. On Unix a directory rename cannot
// replace a nonempty destination, including one with another helper's lock.
// A cross-filesystem move fails intact, leaving the old device usable.
fn migrate(old: &Path, new: &Path) -> Result<()> {
    if !old.is_absolute()
        || !new.is_absolute()
        || old.is_symlink()
        || new.is_symlink()
        || !old.join("device.sqlite").is_file()
    {
        return Err("Invalid Signal device migration paths");
    }
    let _guard = lock(old)?;
    if !old.join("device.sqlite").is_file() {
        return Err("Legacy device already moved");
    }
    if new.exists()
        && fs::read_dir(new)
            .map_err(|_| "Cannot inspect destination")?
            .next()
            .is_some()
    {
        return Err("Signal destination must be empty");
    }
    let parent = new.parent().ok_or("Invalid migration destination")?;
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(parent)
        .map_err(|_| "Cannot create Signal data parent")?;
    fs::rename(old, new).map_err(|_| {
        "Cannot move the device atomically. Use the legacy directory on its original filesystem"
    })
}

async fn open(path: &Path, key: &str) -> Result<Database> {
    if key.trim().is_empty() || key.contains('\0') {
        return Err("A non-empty passphrase is required");
    }
    Database::open(path, key)
        .await
        .map_err(|_| "Cannot unlock the Signal database. Check the passphrase and file access")
}

async fn unlock(path: &Path, input: &mut Input) -> Result<Option<(Database, Zeroizing<String>)>> {
    for attempt in 1..=3 {
        emit(Event::Unlock {
            protocol: protocol::VERSION,
            new: !path.exists(),
        });
        let Some(request) = input.recv().await else {
            return Ok(None);
        };
        let Command::Unlock { passphrase } = request.command else {
            return Err("Unlock first");
        };
        let passphrase = Zeroizing::new(passphrase);
        match open(path, &passphrase).await {
            Ok(db) => {
                reply(request.id, Ok(Value::Null));
                return Ok(Some((db, passphrase)));
            }
            Err(error) if attempt < 3 => reply(request.id, Err(error)),
            Err(error) => return Err(error),
        }
    }
    unreachable!()
}

async fn run(dir: PathBuf, mut input: Input, eof: oneshot::Receiver<()>) -> Result<()> {
    let _lock = lock(&dir)?;
    let path = dir.join("device.sqlite");
    let Some((db, passphrase)) = unlock(&path, &mut input).await? else {
        return Ok(());
    };
    let (tx, changes) = mpsc::unbounded_channel();
    let store = ChatStore(db.clone(), tx);
    let mut counts = None;
    let session = async {
        let manager = if store
            .load_registration_data()
            .await
            .map_err(|_| "Cannot read device registration")?
            .is_some()
        {
            Manager::load_registered(store)
                .await
                .map_err(|_| "Cannot restore linked device")?
        } else {
            let (tx, rx) = oneshot::channel();
            let link = Manager::link_secondary_device(
                store,
                SignalServers::Production,
                "el-signal".into(),
                tx,
            );
            let display = async {
                let url = rx.await.map_err(|_| "Signal did not issue a QR code")?;
                emit(Event::Qr {
                    rows: qr(url.as_str())?,
                });
                Ok(())
            };
            let provision = async {
                link.await.map_err(
                    |_| "Linking failed. Check the network and linked devices on your phone",
                )
            };
            timeout(Duration::from_secs(180), async {
                tokio::try_join!(provision, display)
            })
            .await
            .map_err(|_| "Link timed out. Restart el-signal for a fresh code")??
            .0
        };
        let unread = counts.insert(
            unread::Unread::open(
                &path,
                &passphrase,
                manager.registration_data().service_ids.aci(),
            )
            .await?,
        );
        drop(passphrase);
        client::serve(manager, input, changes, unread).await
    };
    let result = tokio::select! {
        result = session => result,
        _ = eof => Ok(false),
    };
    // Close both connections whatever happened, and report the session's
    // own error ahead of any error from closing.
    let closed_unread = match counts {
        Some(unread) => unread.close().await,
        None => Ok(()),
    };
    let closed_db = db
        .close()
        .await
        .map_err(|_| "Could not close Signal database");
    let unlinked = result?;
    closed_unread?;
    closed_db?;
    if unlinked {
        // Keep an encrypted archive separate from the next linked account.
        let archive = dir.join(format!(
            "unlinked-{}",
            chrono::Utc::now().timestamp_millis()
        ));
        fs::create_dir(&archive).map_err(|_| "Failed to archive unlinked database")?;
        for name in ["device.sqlite", "device.sqlite-wal", "device.sqlite-shm"] {
            let source = dir.join(name);
            if source.exists() {
                fs::rename(source, archive.join(name))
                    .map_err(|_| "Failed to archive unlinked database")?;
            }
        }
        emit(Event::Unlinked);
    }
    Ok(())
}

fn main() {
    // Keep dependency panic messages (which can contain message data) out of logs.
    std::panic::set_hook(Box::new(|_| {
        emit(Event::Warning {
            message: "Internal Signal client error",
        })
    }));
    let mut args = std::env::args_os().skip(1);
    let arg = args.next();
    if arg.as_deref() == Some(std::ffi::OsStr::new("--migrate")) {
        let result = match (args.next(), args.next(), args.next()) {
            (Some(old), Some(new), None) => migrate(Path::new(&old), Path::new(&new)),
            _ => Err("Expected legacy and destination directories"),
        };
        if let Err(message) = result {
            eprintln!("{message}");
            std::process::exit(1);
        }
        return;
    }
    let dir = match data_dir(arg) {
        Ok(dir) => dir,
        Err(message) => {
            emit(Event::Error { message });
            std::process::exit(1);
        }
    };
    let (tx, rx) = mpsc::channel(16);
    let (end, eof) = oneshot::channel();
    std::thread::spawn(move || {
        for line in io::stdin()
            .lock()
            .lines()
            .map_while(std::result::Result::ok)
        {
            let line = Zeroizing::new(line);
            match parse(&line) {
                Ok(req) => {
                    if tx.blocking_send(req).is_err() {
                        break;
                    }
                }
                Err(Some(id)) => reply(id, Err("Invalid request")),
                Err(None) => emit(Event::Warning {
                    message: "Invalid request",
                }),
            }
        }
        let _ = end.send(());
    });
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    if let Err(message) = LocalSet::new().block_on(&runtime, run(dir, rx, eof)) {
        emit(Event::Error { message });
        std::process::exit(1);
    }
}
