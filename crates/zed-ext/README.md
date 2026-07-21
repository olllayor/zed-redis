# Redis — Zed extension

Adds a **Redis MCP server** to Zed's Agent Panel. Ask the agent to scan keys,
inspect values and TTLs, and explore BullMQ queues without leaving the editor.

On first use it downloads the prebuilt `redis-zed` binary for your platform from
[GitHub Releases](https://github.com/olllayor/zed-redis/releases) and runs
`redis-zed mcp`.

## Configure

Create `.zed/connections.toml` in your project root:

```toml
[[connection]]
name = "local"
url  = "redis://localhost:6379"
```

See the extension's configuration panel for TLS, `password_env`, and `from_env`
options. `.zed/connections.toml` should be gitignored — passwords come from the
environment, never the file.

## Visual browser

For a clickable key tree + BullMQ dashboard, run the bundled CLI in Zed's
integrated terminal:

```
redis-zed tui
```

## Building the extension locally

```
cd crates/zed-ext
RUSTC=$(rustup which --toolchain stable rustc) cargo +stable build --release --target wasm32-wasip2
```

Then in Zed: **Extensions → Install Dev Extension** → select `crates/zed-ext`.
