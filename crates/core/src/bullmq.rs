//! BullMQ awareness: read queues, per-state counts, job ids, and do basic
//! job actions. Keys follow BullMQ's layout: `<prefix>:<queue>:<thing>` where
//! `thing` is a state list/zset, `meta`, or a job id (the job hash).

use anyhow::Result;
use serde::Serialize;

use crate::RedisGateway;

pub const DEFAULT_PREFIX: &str = "bull";

/// A BullMQ job state and the Redis structure that backs it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum JobState {
    Waiting,
    Active,
    Delayed,
    Prioritized,
    Completed,
    Failed,
    Paused,
}

impl JobState {
    /// The key suffix (`bull:<queue>:<suffix>`). Waiting is stored under `wait`.
    pub fn suffix(self) -> &'static str {
        match self {
            JobState::Waiting => "wait",
            JobState::Active => "active",
            JobState::Delayed => "delayed",
            JobState::Prioritized => "prioritized",
            JobState::Completed => "completed",
            JobState::Failed => "failed",
            JobState::Paused => "paused",
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            JobState::Waiting => "waiting",
            JobState::Active => "active",
            JobState::Delayed => "delayed",
            JobState::Prioritized => "prioritized",
            JobState::Completed => "completed",
            JobState::Failed => "failed",
            JobState::Paused => "paused",
        }
    }

    /// List-backed states use LRANGE/LLEN; the rest are zsets (ZRANGE/ZCARD).
    pub fn is_list(self) -> bool {
        matches!(self, JobState::Waiting | JobState::Active | JobState::Paused)
    }
}

/// Per-state counts for one queue.
#[derive(Debug, Clone, Serialize)]
pub struct QueueStat {
    pub name: String,
    pub waiting: i64,
    pub active: i64,
    pub delayed: i64,
    pub prioritized: i64,
    pub completed: i64,
    pub failed: i64,
    pub paused: bool,
}

impl QueueStat {
    pub fn total(&self) -> i64 {
        self.waiting + self.active + self.delayed + self.prioritized + self.completed + self.failed
    }
}

fn state_key(prefix: &str, queue: &str, state: JobState) -> String {
    format!("{prefix}:{queue}:{}", state.suffix())
}

/// Job hash key: `<prefix>:<queue>:<jobId>`.
pub fn job_key(prefix: &str, queue: &str, id: &str) -> String {
    format!("{prefix}:{queue}:{id}")
}

/// Discover queues by their `:meta` key.
pub async fn list_queues(gw: &mut RedisGateway, prefix: &str) -> Result<Vec<String>> {
    let pat = format!("{prefix}:*:meta");
    let keys = gw.scan_all(&pat).await?;
    let head = format!("{prefix}:");
    let mut names: Vec<String> = keys
        .iter()
        .filter_map(|k| k.strip_prefix(&head)?.strip_suffix(":meta").map(str::to_string))
        .collect();
    names.sort();
    names.dedup();
    Ok(names)
}

pub async fn queue_stats(gw: &mut RedisGateway, prefix: &str, queue: &str) -> Result<QueueStat> {
    Ok(QueueStat {
        name: queue.to_string(),
        waiting: gw.llen(&state_key(prefix, queue, JobState::Waiting)).await.unwrap_or(0),
        active: gw.llen(&state_key(prefix, queue, JobState::Active)).await.unwrap_or(0),
        delayed: gw.zcard(&state_key(prefix, queue, JobState::Delayed)).await.unwrap_or(0),
        prioritized: gw
            .zcard(&state_key(prefix, queue, JobState::Prioritized))
            .await
            .unwrap_or(0),
        completed: gw.zcard(&state_key(prefix, queue, JobState::Completed)).await.unwrap_or(0),
        failed: gw.zcard(&state_key(prefix, queue, JobState::Failed)).await.unwrap_or(0),
        paused: gw.exists(&state_key(prefix, queue, JobState::Paused)).await.unwrap_or(false),
    })
}

/// First `limit` job ids in a state.
pub async fn job_ids(
    gw: &mut RedisGateway,
    prefix: &str,
    queue: &str,
    state: JobState,
    limit: i64,
) -> Result<Vec<String>> {
    let key = state_key(prefix, queue, state);
    if state.is_list() {
        gw.lrange(&key, 0, limit - 1).await
    } else {
        gw.zrange(&key, 0, limit - 1).await
    }
}

/// Remove a job from its state structure and delete its hash (+ logs).
pub async fn remove_job(
    gw: &mut RedisGateway,
    prefix: &str,
    queue: &str,
    state: JobState,
    id: &str,
) -> Result<()> {
    let key = state_key(prefix, queue, state);
    if state.is_list() {
        gw.lrem(&key, 0, id).await?;
    } else {
        gw.zrem(&key, id).await?;
    }
    let jk = job_key(prefix, queue, id);
    gw.delete_keys(&[jk.clone(), format!("{jk}:logs")]).await?;
    Ok(())
}

/// Best-effort retry of a failed job: move it back to `wait` and clear failure
/// fields. Not a full BullMQ atomic retry — intended for dev/debugging.
pub async fn retry_job(gw: &mut RedisGateway, prefix: &str, queue: &str, id: &str) -> Result<()> {
    gw.zrem(&state_key(prefix, queue, JobState::Failed), id).await?;
    let jk = job_key(prefix, queue, id);
    gw.hdel(&jk, &["failedReason", "stacktrace", "finishedOn", "processedOn"]).await?;
    gw.lpush(&state_key(prefix, queue, JobState::Waiting), id).await?;
    Ok(())
}
