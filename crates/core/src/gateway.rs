use std::collections::BTreeMap;

use anyhow::Result;
use redis::aio::MultiplexedConnection;
use serde::Serialize;

/// Max time to wait for a connection before failing fast.
const CONNECT_TIMEOUT_SECS: u64 = 5;

/// A typed Redis value. Serializes as `{ "type": "...", "value": ... }`.
#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum RedisValue {
    String { value: String },
    Hash { value: BTreeMap<String, String> },
    List { value: Vec<String> },
    Set { value: Vec<String> },
    Zset { value: Vec<ZMember> },
    Stream { value: Vec<String> },
    /// Key does not exist.
    None,
}

#[derive(Debug, Serialize)]
pub struct ZMember {
    pub member: String,
    pub score: f64,
}

/// A value plus its metadata, returned by `get_value`.
#[derive(Debug, Serialize)]
pub struct ValueResult {
    #[serde(flatten)]
    pub value: RedisValue,
    pub ttl: i64,
}

/// One page of a SCAN cursor walk. `groups` mirrors Database Client's
/// namespace tree: keys `user:1`, `user:2` collapse under `user`.
#[derive(Debug, Serialize)]
pub struct ScanPage {
    pub cursor: String,
    pub keys: Vec<String>,
    pub groups: BTreeMap<String, u64>,
}

#[derive(Debug, Serialize)]
pub struct KeyInfo {
    #[serde(rename = "type")]
    pub key_type: String,
    pub ttl: i64,
    pub memory_bytes: Option<i64>,
    pub encoding: Option<String>,
}

/// Thin async wrapper over a multiplexed Redis connection.
pub struct RedisGateway {
    con: MultiplexedConnection,
}

impl RedisGateway {
    /// Connect to `redis://…` and return a ready gateway.
    pub async fn connect(url: &str) -> Result<Self> {
        let client = redis::Client::open(url)?;
        Self::from_client(client).await
    }

    /// Connect from a fully-built `ConnectionInfo` (URL or discrete fields).
    pub async fn connect_info(info: redis::ConnectionInfo) -> Result<Self> {
        let client = redis::Client::open(info)?;
        Self::from_client(client).await
    }

    /// Clone the underlying multiplexed connection (cheap; shares the socket).
    /// Used to run background scans/reads without blocking the UI's gateway.
    pub fn clone_conn(&self) -> MultiplexedConnection {
        self.con.clone()
    }

    /// A second gateway over the same multiplexed connection, for a background task.
    pub fn clone_gateway(&self) -> Self {
        Self { con: self.con.clone() }
    }

    async fn from_client(client: redis::Client) -> Result<Self> {
        // redis-rs has no default connect timeout — a dead/firewalled host would
        // otherwise hang the caller until the OS TCP timeout (~75s).
        let con = tokio::time::timeout(
            std::time::Duration::from_secs(CONNECT_TIMEOUT_SECS),
            client.get_multiplexed_async_connection(),
        )
        .await
        .map_err(|_| anyhow::anyhow!("connection timed out after {CONNECT_TIMEOUT_SECS}s"))??;
        Ok(Self { con })
    }

    pub async fn scan_keys(
        &mut self,
        pattern: &str,
        cursor: &str,
        count: u64,
    ) -> Result<ScanPage> {
        let (next, keys): (String, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(pattern)
            .arg("COUNT")
            .arg(count)
            .query_async(&mut self.con)
            .await?;
        let groups = group_by_namespace(&keys, ':');
        Ok(ScanPage { cursor: next, keys, groups })
    }

    /// Walk the full SCAN cursor and return every matching key (sorted).
    /// Fine for browsing; for huge keyspaces the TUI should switch to paging.
    pub async fn scan_all(&mut self, pattern: &str) -> Result<Vec<String>> {
        let mut cursor = "0".to_string();
        let mut all = Vec::new();
        loop {
            let page = self.scan_keys(pattern, &cursor, 500).await?;
            all.extend(page.keys);
            if page.cursor == "0" {
                break;
            }
            cursor = page.cursor;
        }
        all.sort();
        all.dedup();
        Ok(all)
    }

    pub async fn get_value(&mut self, key: &str) -> Result<ValueResult> {
        let key_type: String = redis::cmd("TYPE").arg(key).query_async(&mut self.con).await?;
        let ttl: i64 = redis::cmd("TTL").arg(key).query_async(&mut self.con).await?;
        let value = match key_type.as_str() {
            "string" => RedisValue::String {
                value: redis::cmd("GET").arg(key).query_async(&mut self.con).await?,
            },
            "hash" => RedisValue::Hash {
                value: redis::cmd("HGETALL").arg(key).query_async(&mut self.con).await?,
            },
            "list" => RedisValue::List {
                value: redis::cmd("LRANGE")
                    .arg(key)
                    .arg(0)
                    .arg(-1)
                    .query_async(&mut self.con)
                    .await?,
            },
            "set" => RedisValue::Set {
                value: redis::cmd("SMEMBERS").arg(key).query_async(&mut self.con).await?,
            },
            "zset" => {
                let raw: Vec<String> = redis::cmd("ZRANGE")
                    .arg(key)
                    .arg(0)
                    .arg(-1)
                    .arg("WITHSCORES")
                    .query_async(&mut self.con)
                    .await?;
                let mut value = Vec::with_capacity(raw.len() / 2);
                let mut it = raw.chunks_exact(2);
                for pair in &mut it {
                    value.push(ZMember {
                        member: pair[0].clone(),
                        score: pair[1].parse().unwrap_or(f64::NAN),
                    });
                }
                RedisValue::Zset { value }
            }
            "stream" => RedisValue::Stream {
                value: redis::cmd("XRANGE")
                    .arg(key)
                    .arg("-")
                    .arg("+")
                    .query_async(&mut self.con)
                    .await
                    .unwrap_or_default(),
            },
            _ => RedisValue::None,
        };
        Ok(ValueResult { value, ttl })
    }

    pub async fn set_string(&mut self, key: &str, value: &str) -> Result<()> {
        redis::cmd("SET")
            .arg(key)
            .arg(value)
            .query_async::<()>(&mut self.con)
            .await?;
        Ok(())
    }

    pub async fn set_ttl(&mut self, key: &str, seconds: i64) -> Result<bool> {
        let applied: i64 = redis::cmd("EXPIRE")
            .arg(key)
            .arg(seconds)
            .query_async(&mut self.con)
            .await?;
        Ok(applied == 1)
    }

    pub async fn delete_keys(&mut self, keys: &[String]) -> Result<i64> {
        if keys.is_empty() {
            return Ok(0);
        }
        let deleted: i64 = redis::cmd("DEL").arg(keys).query_async(&mut self.con).await?;
        Ok(deleted)
    }

    pub async fn key_info(&mut self, key: &str) -> Result<KeyInfo> {
        let key_type: String = redis::cmd("TYPE").arg(key).query_async(&mut self.con).await?;
        let ttl: i64 = redis::cmd("TTL").arg(key).query_async(&mut self.con).await?;
        // MEMORY USAGE / OBJECT ENCODING can fail (missing key, ACL); tolerate it.
        let memory_bytes: Option<i64> = redis::cmd("MEMORY")
            .arg("USAGE")
            .arg(key)
            .query_async(&mut self.con)
            .await
            .ok();
        let encoding: Option<String> = redis::cmd("OBJECT")
            .arg("ENCODING")
            .arg(key)
            .query_async(&mut self.con)
            .await
            .ok();
        Ok(KeyInfo { key_type, ttl, memory_bytes, encoding })
    }

    // --- primitives used by the BullMQ module ---

    pub async fn llen(&mut self, key: &str) -> Result<i64> {
        Ok(redis::cmd("LLEN").arg(key).query_async(&mut self.con).await?)
    }

    pub async fn zcard(&mut self, key: &str) -> Result<i64> {
        Ok(redis::cmd("ZCARD").arg(key).query_async(&mut self.con).await?)
    }

    pub async fn exists(&mut self, key: &str) -> Result<bool> {
        let n: i64 = redis::cmd("EXISTS").arg(key).query_async(&mut self.con).await?;
        Ok(n == 1)
    }

    pub async fn lrange(&mut self, key: &str, start: i64, stop: i64) -> Result<Vec<String>> {
        Ok(redis::cmd("LRANGE").arg(key).arg(start).arg(stop).query_async(&mut self.con).await?)
    }

    /// ZRANGE members only (no scores).
    pub async fn zrange(&mut self, key: &str, start: i64, stop: i64) -> Result<Vec<String>> {
        Ok(redis::cmd("ZRANGE").arg(key).arg(start).arg(stop).query_async(&mut self.con).await?)
    }

    pub async fn lrem(&mut self, key: &str, count: i64, value: &str) -> Result<i64> {
        Ok(redis::cmd("LREM").arg(key).arg(count).arg(value).query_async(&mut self.con).await?)
    }

    pub async fn zrem(&mut self, key: &str, member: &str) -> Result<i64> {
        Ok(redis::cmd("ZREM").arg(key).arg(member).query_async(&mut self.con).await?)
    }

    pub async fn lpush(&mut self, key: &str, value: &str) -> Result<i64> {
        Ok(redis::cmd("LPUSH").arg(key).arg(value).query_async(&mut self.con).await?)
    }

    pub async fn hdel(&mut self, key: &str, fields: &[&str]) -> Result<i64> {
        if fields.is_empty() {
            return Ok(0);
        }
        Ok(redis::cmd("HDEL").arg(key).arg(fields).query_async(&mut self.con).await?)
    }

    pub async fn server_info(&mut self) -> Result<String> {
        let info: String = redis::cmd("INFO").query_async(&mut self.con).await?;
        Ok(info)
    }
}

/// Count keys per top-level namespace prefix (before the first delimiter).
fn group_by_namespace(keys: &[String], delimiter: char) -> BTreeMap<String, u64> {
    let mut groups = BTreeMap::new();
    for k in keys {
        let prefix = k.split(delimiter).next().unwrap_or(k).to_string();
        *groups.entry(prefix).or_insert(0) += 1;
    }
    groups
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn namespace_grouping() {
        let keys = vec![
            "user:1".into(),
            "user:2".into(),
            "session:abc".into(),
            "flat".into(),
        ];
        let g = group_by_namespace(&keys, ':');
        assert_eq!(g["user"], 2);
        assert_eq!(g["session"], 1);
        assert_eq!(g["flat"], 1);
    }
}
