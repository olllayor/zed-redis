# redis-zed

A Redis client for [Zed](https://zed.dev) — the closest thing to VS Code's
*Database Client* that Zed's extension model allows today.

## Why it looks the way it does

Zed extensions **cannot render custom UI** — no sidebar panels, tree views, or
webviews. This is confirmed against Zed's `main` source tree (July 2026): the
extension API has zero UI traits, and the "Visual Extension API"
([RFC #53403](https://github.com/zed-industries/zed/discussions/53403)) is a
proposal a maintainer called *"not something we're likely to get to in the near
future."* So a native key-tree-plus-grid clone is not buildable as an extension.

`redis-zed` works within that constraint using **one Rust binary, two surfaces**:

| Surface | Command | Role | Status |
| --- | --- | --- | --- |
| **MCP server** | `redis-zed mcp` | Query / admin / bulk ops from Zed's Agent Panel | ✅ Phase 1 (this repo) |
| **TUI** | `redis-zed tui` | Daily-driver key browser + value editor in the terminal | ✅ Phase 2 |

Both share one `redis-zed-core` crate (redis-rs gateway). No Node runtime.

## Layout

```
crates/core/   redis-rs gateway + connections loader (env-interpolated secrets)
crates/cli/    the redis-zed binary: `mcp` (done) and `tui` (stub)
.zed/          project-scoped Zed config (settings, tasks, connections)
```

## Setup (Phase 1 — usable now)

1. Build: `cargo build --release`
2. Configure connections — copy the example and edit:
   ```
   cp .zed/connections.example.toml .zed/connections.toml
   ```
   `.zed/connections.toml` is **gitignored**. Keep secrets in env vars:
   ```toml
   [[connection]]
   name = "cache-prod"
   url  = "${REDIS_PROD_URL}"   # resolved at runtime; never committed
   ```
3. `.zed/settings.json` already registers the MCP server as a custom
   `context_server` (absolute binary path + absolute `REDIS_ZED_CONFIG`, because
   Zed does not guarantee the server's working directory). Reopen the project in
   Zed; the `redis-zed` server appears in the Agent Panel.
4. Ask the Agent Panel things like:
   *"scan keys matching `session:*` and show TTLs"*,
   *"find keys with no TTL and flag them"*,
   *"delete these expired keys"*.

### MCP tools

`redis_list_connections` · `redis_scan_keys` · `redis_get_value` ·
`redis_set_value` · `redis_key_info` · `redis_set_ttl` · `redis_delete_keys` ·
`redis_server_info`. Every data tool takes an optional `connection` name
(defaults to the first configured); call `redis_list_connections` first so the
agent knows the valid names. Connections are pooled — opened once, reused across
calls.

## Connections

Both surfaces read `.zed/connections.toml` (`[[connection]]` name + url,
`${ENV}` expanded at runtime). Manage them from either side:

- **TUI**: press `c` for the connection picker — pick by name (active marked
  `●`, passwords redacted), `a` add, `e` edit, `d` remove. Add/edit/remove write
  back to `connections.toml`, keeping `${ENV}` placeholders raw (never the
  expanded secret). With >1 connection the TUI opens on the picker; a dead
  connection no longer blocks startup.
- **Agent Panel**: `redis_list_connections` returns names + redacted URLs.

## Roadmap

- **Phase 0 — core crate.** ✅ redis-rs gateway, type dispatch, namespace
  grouping, env-interpolated connections. Unit-tested.
- **Phase 1 — MCP via settings.json.** ✅ Hand-rolled stdio JSON-RPC server, 7
  tools, wired into the Agent Panel. No registry publishing needed.
- **Phase 2 — TUI.** ✅ ratatui browser: namespace-collapsed key tree, per-type
  value pane (string/hash/list/set/zset/stream), TTL display, delete (with
  confirm), glob filter (`/`), connection switch (`c`), and string edit via
  `$EDITOR` write-back — set `EDITOR="zed --wait"` to edit the value in Zed and
  save it straight back to Redis. Launch with the "Redis: browse (TUI)" task
  (`.zed/tasks.json`) or `redis-zed tui`. `redis-zed tui-selftest` renders one
  headless frame for testing (no TTY needed).
- **Phase 3 — package as a Zed extension.** WASM shim that downloads the release
  binary from GitHub Releases and registers the context server; submit to the
  `zed-industries/extensions` registry for one-click install.
- **Phase 4 — native panel.** Only if the Visual Extension API (RFC #53403)
  ships. Track, don't build.

## Design notes / corrections vs. a naive plan

- **No Zed extension needed for v1.** Zed reads custom MCP servers straight from
  `settings.json`; the WASM shim is only for registry distribution (Phase 3).
- **All-Rust, single binary.** Avoids shipping a Node runtime inside a WASM
  extension (the awkward part of a TS-based approach).
- **Secrets never committed.** `${ENV}` interpolation + gitignore; a missing env
  var is a hard error, so you never connect with a literal `${...}`.
- **TUI is the daily driver, MCP is the AI layer.** Click-to-browse through an
  LLM is slow and costs tokens; the terminal browser is deterministic and free.
