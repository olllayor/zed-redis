//! Minimal MCP server over stdio (newline-delimited JSON-RPC 2.0).
//!
//! Hand-rolled rather than pulling in a fast-moving SDK: the surface is a
//! handful of tools, and the stdio framing is one JSON object per line.

use std::collections::HashMap;
use std::path::PathBuf;

use anyhow::{anyhow, Result};
use redis_zed_core::{Connections, RedisGateway};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

/// Protocol version we advertise. We echo the client's version if it sends a
/// newer one it thinks we support; otherwise this is the floor.
const PROTOCOL_VERSION: &str = "2025-06-18";

/// Lazily-connected, name-keyed pool of gateways. The stdio loop is
/// sequential, so a plain map with `&mut` access is enough — no locking, and
/// each connection is opened once instead of per tool call.
struct Pool {
    conns: Connections,
    gws: HashMap<String, RedisGateway>,
}

impl Pool {
    fn new(conns: Connections) -> Self {
        Self { conns, gws: HashMap::new() }
    }

    /// Resolve a connection name (None = first configured) to its actual name.
    fn resolve_name(&self, name: Option<&str>) -> Result<String> {
        match name {
            Some(n) => {
                if self.conns.connections.iter().any(|c| c.name == n) {
                    Ok(n.to_string())
                } else {
                    Err(anyhow!("unknown connection: {n}"))
                }
            }
            None => self
                .conns
                .connections
                .first()
                .map(|c| c.name.clone())
                .ok_or_else(|| anyhow!("no connections configured")),
        }
    }

    async fn get(&mut self, name: Option<&str>) -> Result<&mut RedisGateway> {
        let key = self.resolve_name(name)?;
        if !self.gws.contains_key(&key) {
            let info = self.conns.resolve(Some(&key))?;
            let gw = RedisGateway::connect_info(info).await?;
            self.gws.insert(key.clone(), gw);
        }
        Ok(self.gws.get_mut(&key).unwrap())
    }
}

pub async fn run(config: PathBuf) -> Result<()> {
    let mut pool = Pool::new(Connections::load(&config)?);

    let stdin = BufReader::new(tokio::io::stdin());
    let mut lines = stdin.lines();
    let mut stdout = tokio::io::stdout();

    while let Some(line) = lines.next_line().await? {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let req: Value = match serde_json::from_str(line) {
            Ok(v) => v,
            Err(e) => {
                write_msg(&mut stdout, &parse_error(e.to_string())).await?;
                continue;
            }
        };

        let id = req.get("id").cloned();
        let method = req.get("method").and_then(Value::as_str).unwrap_or("");
        let params = req.get("params").cloned().unwrap_or(Value::Null);

        // Notifications (no id) get no response.
        let is_notification = id.is_none();

        let outcome = dispatch(method, params, &mut pool).await;

        if is_notification {
            continue;
        }
        let id = id.unwrap_or(Value::Null);
        let msg = match outcome {
            Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
            Err(err) => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": { "code": -32603, "message": err.to_string() }
            }),
        };
        write_msg(&mut stdout, &msg).await?;
    }
    Ok(())
}

async fn dispatch(method: &str, params: Value, pool: &mut Pool) -> Result<Value> {
    match method {
        "initialize" => Ok(json!({
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": { "tools": {} },
            "serverInfo": { "name": "redis-zed", "version": env!("CARGO_PKG_VERSION") }
        })),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tool_specs() })),
        "tools/call" => call_tool(params, pool).await,
        other => Err(anyhow!("method not found: {other}")),
    }
}

/// Wrap a JSON payload as an MCP tool-result content block.
fn ok_content(payload: Value) -> Value {
    json!({ "content": [{ "type": "text", "text": payload.to_string() }] })
}

/// Surface an error to the model as an `isError` tool result (not a transport error).
fn err_content(msg: String) -> Value {
    json!({ "content": [{ "type": "text", "text": msg }], "isError": true })
}

async fn call_tool(params: Value, pool: &mut Pool) -> Result<Value> {
    let name = params.get("name").and_then(Value::as_str).unwrap_or_default();
    let args = params.get("arguments").cloned().unwrap_or(Value::Null);

    let result = run_tool(name, &args, pool).await;
    Ok(match result {
        Ok(payload) => ok_content(payload),
        Err(e) => err_content(format!("{name} failed: {e}")),
    })
}

async fn run_tool(name: &str, args: &Value, pool: &mut Pool) -> Result<Value> {
    // Discovery tool needs no connection.
    if name == "redis_list_connections" {
        let list: Vec<Value> = pool
            .conns
            .connections
            .iter()
            .map(|c| json!({ "name": c.name, "url": c.redacted() }))
            .collect();
        let default = pool.conns.connections.first().map(|c| c.name.clone());
        return Ok(json!({ "connections": list, "default": default }));
    }

    let conn = args.get("connection").and_then(Value::as_str);
    let gw = pool.get(conn).await?;
    match name {
        "redis_scan_keys" => {
            let pattern = args.get("pattern").and_then(Value::as_str).unwrap_or("*");
            let cursor = args.get("cursor").and_then(Value::as_str).unwrap_or("0");
            let count = args.get("count").and_then(Value::as_u64).unwrap_or(100);
            Ok(serde_json::to_value(gw.scan_keys(pattern, cursor, count).await?)?)
        }
        "redis_get_value" => {
            let key = require_str(args, "key")?;
            Ok(serde_json::to_value(gw.get_value(key).await?)?)
        }
        "redis_set_value" => {
            let key = require_str(args, "key")?;
            let value = require_str(args, "value")?;
            gw.set_string(key, value).await?;
            Ok(json!({ "ok": true }))
        }
        "redis_key_info" => {
            let key = require_str(args, "key")?;
            Ok(serde_json::to_value(gw.key_info(key).await?)?)
        }
        "redis_set_ttl" => {
            let key = require_str(args, "key")?;
            let seconds = args
                .get("seconds")
                .and_then(Value::as_i64)
                .ok_or_else(|| anyhow!("missing integer arg: seconds"))?;
            Ok(json!({ "applied": gw.set_ttl(key, seconds).await? }))
        }
        "redis_delete_keys" => {
            let keys: Vec<String> = args
                .get("keys")
                .and_then(Value::as_array)
                .map(|a| a.iter().filter_map(|v| v.as_str().map(String::from)).collect())
                .unwrap_or_default();
            Ok(json!({ "deleted": gw.delete_keys(&keys).await? }))
        }
        "redis_server_info" => Ok(json!({ "info": gw.server_info().await? })),
        other => Err(anyhow!("unknown tool: {other}")),
    }
}

fn require_str<'a>(args: &'a Value, key: &str) -> Result<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| anyhow!("missing string arg: {key}"))
}

fn parse_error(msg: String) -> Value {
    json!({ "jsonrpc": "2.0", "id": null, "error": { "code": -32700, "message": msg } })
}

async fn write_msg(out: &mut tokio::io::Stdout, msg: &Value) -> Result<()> {
    let mut line = serde_json::to_string(msg)?;
    line.push('\n');
    out.write_all(line.as_bytes()).await?;
    out.flush().await?;
    Ok(())
}

/// A `connection` param is available on every data tool; omit it to use the
/// first configured connection. Discover names with `redis_list_connections`.
fn conn_prop() -> Value {
    json!({ "type": "string", "description": "Named connection from connections.toml; defaults to the first. Use redis_list_connections to discover names." })
}

fn tool_specs() -> Vec<Value> {
    vec![
        json!({
            "name": "redis_list_connections",
            "description": "List the configured Redis connections (names + redacted URLs) and which is the default. Call this first to learn valid `connection` values.",
            "inputSchema": { "type": "object", "properties": {} }
        }),
        json!({
            "name": "redis_scan_keys",
            "description": "Scan keys by glob pattern, returning one page plus a namespace-grouped count. Pass the returned cursor to page; cursor \"0\" means done.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "connection": conn_prop(),
                    "pattern": { "type": "string", "description": "Glob, e.g. session:* (default *)" },
                    "cursor": { "type": "string", "description": "SCAN cursor; start at \"0\"" },
                    "count": { "type": "integer", "description": "Hint for keys per page (default 100)" }
                }
            }
        }),
        json!({
            "name": "redis_get_value",
            "description": "Get a key's typed value (string/hash/list/set/zset/stream) plus its TTL.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": conn_prop(), "key": { "type": "string" } },
                "required": ["key"]
            }
        }),
        json!({
            "name": "redis_set_value",
            "description": "Set a string key to a value.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": conn_prop(), "key": { "type": "string" }, "value": { "type": "string" } },
                "required": ["key", "value"]
            }
        }),
        json!({
            "name": "redis_key_info",
            "description": "Get type, TTL, memory usage, and encoding for a key.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": conn_prop(), "key": { "type": "string" } },
                "required": ["key"]
            }
        }),
        json!({
            "name": "redis_set_ttl",
            "description": "Set a key's TTL in seconds. Returns whether it applied.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": conn_prop(), "key": { "type": "string" }, "seconds": { "type": "integer" } },
                "required": ["key", "seconds"]
            }
        }),
        json!({
            "name": "redis_delete_keys",
            "description": "Delete one or more keys. Returns the number removed.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": conn_prop(), "keys": { "type": "array", "items": { "type": "string" } } },
                "required": ["keys"]
            }
        }),
        json!({
            "name": "redis_server_info",
            "description": "Return the raw output of Redis INFO for the connection.",
            "inputSchema": {
                "type": "object",
                "properties": { "connection": conn_prop() }
            }
        }),
    ]
}
