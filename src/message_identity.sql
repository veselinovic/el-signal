-- Copyright (C) 2026 el-signal contributors
-- SPDX-License-Identifier: AGPL-3.0-only

-- Applied under BEGIN IMMEDIATE, after Presage's own migrations. Preserve the
-- original column order, including its two ALTER TABLE additions.
DROP TRIGGER IF EXISTS el_signal_arrival;
DROP TRIGGER IF EXISTS el_signal_removal;
CREATE TABLE el_signal_upgrade (
    ts INTEGER NOT NULL,
    thread_id INTEGER NOT NULL REFERENCES threads(id) ON UPDATE CASCADE,
    sender_service_id TEXT NOT NULL,
    sender_device_id INTEGER NOT NULL,
    destination_service_id TEXT NOT NULL,
    needs_receipt BOOLEAN NOT NULL,
    unidentified_sender BOOLEAN NOT NULL,
    content_body BLOB NOT NULL,
    was_plaintext BOOLEAN NOT NULL,
    server_ts INTEGER,
    pni_verified TEXT,
    PRIMARY KEY(thread_id, ts, sender_service_id)
);
INSERT INTO el_signal_upgrade
    SELECT ts, thread_id, sender_service_id, sender_device_id,
           destination_service_id, needs_receipt, unidentified_sender,
           content_body, was_plaintext, server_ts, pni_verified
    FROM thread_messages;
DROP TABLE thread_messages;
ALTER TABLE el_signal_upgrade RENAME TO thread_messages;
ALTER TABLE thread_messages ADD COLUMN el_signal_edit_ts INTEGER;
CREATE INDEX el_signal_receipt_target ON thread_messages(ts, sender_service_id);

-- Old keys were unique per thread and timestamp, so the join identifies
-- exactly one author. Keep unread sequence numbers across upgrades.
CREATE TABLE IF NOT EXISTS el_signal_unread (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id INTEGER NOT NULL, ts INTEGER NOT NULL,
    UNIQUE(thread_id,ts)
);
CREATE TABLE IF NOT EXISTS el_signal_feedback (
    thread_id INTEGER NOT NULL, ts INTEGER NOT NULL, actor TEXT NOT NULL,
    emoji TEXT, reaction_ts INTEGER NOT NULL DEFAULT 0, receipt INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(thread_id,ts,actor)
);
ALTER TABLE el_signal_unread RENAME TO el_signal_old_unread;
ALTER TABLE el_signal_feedback RENAME TO el_signal_old_feedback;
CREATE TABLE el_signal_unread (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    thread_id INTEGER NOT NULL, ts INTEGER NOT NULL, author TEXT NOT NULL,
    UNIQUE(thread_id,ts,author)
);
CREATE TABLE el_signal_feedback (
    thread_id INTEGER NOT NULL, ts INTEGER NOT NULL, author TEXT NOT NULL, actor TEXT NOT NULL,
    emoji TEXT, reaction_ts INTEGER NOT NULL DEFAULT 0, receipt INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(thread_id,ts,author,actor)
);
INSERT INTO el_signal_unread
    SELECT seq,thread_id,ts,sender_service_id FROM el_signal_old_unread
    JOIN thread_messages USING(thread_id,ts);
INSERT INTO el_signal_feedback
    SELECT thread_id,ts,sender_service_id,actor,emoji,reaction_ts,receipt
    FROM el_signal_old_feedback JOIN thread_messages USING(thread_id,ts);
DROP TABLE el_signal_old_unread;
DROP TABLE el_signal_old_feedback;
