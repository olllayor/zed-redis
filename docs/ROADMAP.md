# redis-zed — Roadmap

Where we are, what's next. Phases are ordered by dependency, not strict
priority. Status: ✅ done · 🚧 in progress · ⬜ planned · 🔒 blocked externally.

---

## Phase status

| Phase | Title | Status |
| --- | --- | --- |
| 0 | Core crate | ✅ done |
| 1 | MCP via settings.json | ✅ done |
| 2 | TUI key browser | ✅ done |
| 2.5 | Connection flow | ✅ done |
| 2.6 | Value UI + scroll | ✅ done |
| 2.7 | Async perf (bg scan, debounce) | ✅ done |
| 2.8 | BullMQ queue mode | ✅ done |
| 3 | Package as a Zed extension | 🚧 built, pending release+registry |
| 4 | Deeper Redis features | ⬜ planned |
| 5 | Native Zed panel | 🔒 blocked on Zed |

---

## ✅ Done

### Phase 0 — Core crate
redis-rs gateway, `RedisValue` type dispatch, namespace grouping,
env-interpolated connections loader. Unit-tested.

### Phase 1 — MCP server
Hand-rolled stdio JSON-RPC MCP server. Tools: scan, get, set, key_info, set_ttl,
delete, server_info. Wired into Zed via `.zed/settings.json` (no registry
publishing needed).

### Phase 2 — TUI
ratatui browser: namespace key tree, per-type value pane, TTL, delete/refresh/
glob-filter, `$EDITOR` string write-back. Headless `tui-selftest`.

### Phase 2.5 — Connection flow
`redis_list_connections` (agent discovery), TUI connection picker, in-UI
add/edit/remove with config write-back, MCP gateway pool, graceful/lazy connect,
password redaction. 6 core tests.

---

## ⬜ Phase 3 — Package as a Zed extension (next)

Goal: one-click install from Zed's extension registry instead of hand-editing
`settings.json`.

- [ ] `crates/zed-ext/` — Rust WASM shim (`wasm32-wasip2`), implements
      `zed::Extension::context_server_command`.
- [ ] `extension.toml` — register `[context_servers.redis-zed]`.
- [ ] Binary distribution: download the prebuilt `redis-zed` binary from GitHub
      Releases on activation (mirror how LSP extensions fetch language servers),
      per-platform (macOS arm64/x64, Linux, Windows).
- [ ] `context_server_configuration` — expose a JSON settings schema so users
      set the connections-file path / connection URLs in Zed settings.
- [ ] CI: cross-compile release binaries + attach to a GitHub Release tag.
- [ ] Submit to `zed-industries/extensions`.

Open questions:
- Where do connections live once installed from the registry — keep the
  project `.zed/connections.toml`, or read from Zed settings (`context_servers`
  → `settings`)? Likely support both.
- How does the TUI ship for registry users (it's not a context server)? Provide
  an install task or document `cargo install`.

---

## ⬜ Phase 4 — Deeper Redis features

Browsing / editing:
- [ ] Edit non-string types in the TUI (hash fields, list items, set members,
      zset scores).
- [ ] MCP writes for non-string types (`hset`, `rpush`, `sadd`, `zadd`, …).
- [ ] Key actions: rename, copy, dump/restore, persist (remove TTL).
- [ ] Paged scan in the TUI for large keyspaces (don't `scan_all` a million keys).
- [ ] Value search (scan + filter by value/pattern), not just key patterns.
- [ ] Better big-value handling: truncate + "load more", JSON pretty-print
      detection.

Observability / admin:
- [ ] Server dashboard view (parsed `INFO`: memory, clients, hit rate, keyspace).
- [ ] Pub/Sub monitor (subscribe to channels, live message feed).
- [ ] Slowlog + `CLIENT LIST` views.
- [ ] Cluster topology awareness (route by slot, show nodes).
- [ ] RESP command console (type raw commands, see replies) in the TUI.

Agent-side:
- [ ] MCP resources (expose keyspace as browsable resources, not just tools).
- [ ] Bulk/scripted ops tool (Lua `EVAL`, pipelines) with guardrails.
- [ ] Read-only / confirmation mode for destructive tools.

Quality:
- [ ] Integration tests against a real Redis in CI (testcontainers).
- [ ] Config: custom namespace delimiter (not just `:`).
- [ ] TUI value-pane scrolling for long values.

---

## 🔒 Phase 5 — Native Zed panel

The true "Database Client parity" — a real sidebar tree + grid inside Zed.
**Blocked**: Zed extensions cannot render UI today. Depends on the Visual
Extension API ([RFC #53403](https://github.com/zed-industries/zed/discussions/53403)),
which a maintainer said (2026-05-21) is "not something we're likely to get to in
the near future."

Action: **track, don't build.** If/when the API ships, port the TUI's tree +
value views to native GPUI widgets driven by the same `redis-zed-core` crate.

---

## Cross-cutting / housekeeping

- [ ] `git commit` the current work (nothing committed yet).
- [ ] CI pipeline (fmt, clippy, test, cross-build).
- [ ] `cargo install redis-zed` publishing to crates.io.
- [ ] Real README screenshots / a demo GIF of the TUI.
- [ ] Error UX: connection timeouts, auth failures surfaced cleanly in both
      surfaces.
- [ ] Optional TLS/cert config beyond the URL (CA bundle, client certs).

---

## Guiding principles

1. **One core, many surfaces.** All Redis logic in `redis-zed-core`; TUI and MCP
   stay thin.
2. **TUI is the daily driver; MCP is the AI layer.** Don't force browsing
   through chat.
3. **Secrets never leak.** `${ENV}` placeholders, gitignore, redaction on
   display and write-back.
4. **No Node runtime.** Single self-contained Rust binary.
5. **Don't wait on Zed's roadmap for value.** Ship within today's constraints;
   adopt the native panel only once the API is real.
