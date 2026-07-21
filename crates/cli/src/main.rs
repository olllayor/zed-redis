//! redis-zed: one binary, two surfaces.
//!
//!   redis-zed mcp    stdio MCP server for Zed's Agent Panel (Phase 1)
//!   redis-zed tui    ratatui key browser in the terminal      (Phase 2)

mod mcp;
mod tui;

use std::path::PathBuf;

use anyhow::{bail, Result};

const DEFAULT_CONFIG: &str = ".zed/connections.toml";

fn config_path() -> PathBuf {
    std::env::var("REDIS_ZED_CONFIG")
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from(DEFAULT_CONFIG))
}

#[tokio::main]
async fn main() -> Result<()> {
    let cmd = std::env::args().nth(1);
    match cmd.as_deref() {
        Some("mcp") => mcp::run(config_path()).await,
        Some("tui") => tui::run(config_path()).await,
        Some("tui-selftest") => tui::selftest(config_path()).await,
        Some("--version") | Some("-V") => {
            println!("redis-zed {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Some(other) => bail!("unknown subcommand: {other}\nusage: redis-zed <mcp|tui>"),
        None => bail!("usage: redis-zed <mcp|tui>"),
    }
}
