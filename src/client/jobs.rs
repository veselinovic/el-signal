// Copyright (C) 2026 el-signal contributors
// SPDX-License-Identifier: AGPL-3.0-only

use serde_json::Value;

#[derive(Clone, Copy, Debug)]
pub(super) enum JobError {
    Offline,
    Failed(&'static str),
}

impl JobError {
    pub(super) fn message(&self) -> &'static str {
        match self {
            Self::Offline => "Wait until synchronization finishes",
            Self::Failed(message) => message,
        }
    }
}

pub(super) type JobResult = Result<Value, JobError>;
