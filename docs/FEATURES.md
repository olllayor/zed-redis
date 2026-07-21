# redis-zed — Feature Guide

Everything the tool does today (v0.1.0). Two surfaces, one Rust core, no Node
runtime. Zed cannot render custom UI, so the browsing experience lives in the
integrated terminal (TUI) and the AI experience in the Agent Panel (MCP).

---

## 1. Architecture

```
crates/core/   redis-rs gateway + connections loader (shared logic)
crates/cli/    the `redis-zed` binary
  ├─ mcp   → stdio MCP server  → Zed Agent Panel
  └─ tui   → ratatui browser   → Zed integrated terminal
.zed/          project-scoped Zed config (settings, tasks, connections)
```

| Surface | Command | Role |
| --- | --- | --- |
| MCP server | `redis-zed mcp` | Query / admin / bulk ops via Zed's Agent Panel |
| TUI | `redis-zed tui` | Daily-driver key browser + value editor |
| Selftest | `redis-zed tui-selftest` | Headless one-frame render (no TTY) for testing |

---

## 2. Connections

- **Config file**: `.zed/connections.toml`, shared by both surfaces. Two forms:
  ```toml
  # URL form:
  [[connection]]
  name = "local"
  url  = "redis://localhost:6379"

  [[connection]]
  name = "cache-prod"
  url  = "${REDIS_PROD_URL}"   # resolved from env at runtime

  # Discrete form — for TLS and passwords with special chars (/ + = @) that
  # would break a URL. Password comes from an env var, not the file:
  [[connection]]
  name = "managed"
  host = "185.10.20.11"
  port = 6380
  db   = 2
  password_env = "REDIS_PASSWORD"   # env var NAME
  tls  = true                       # rediss://
  # username / password (literal) also supported

  # All-from-env — when you only have REDIS_HOST/PORT/DB/PASSWORD env vars:
  [[connection]]
  name = "prod"
  from_env = true          # reads {PREFIX}_HOST/PORT/DB/PASSWORD/USERNAME/TLS
  # env_prefix = "CACHE"   # default PREFIX is REDIS
  ```
  Precedence: a literal field always overrides its `{PREFIX}_*` env value.
- **Secret safety**: `${ENV_VAR}` placeholders expand at runtime; a missing var
  is a hard error (never connects with a literal `${...}`). `connections.toml`
  is gitignored. Write-backs and displays keep placeholders raw and redact
  passwords (`redis://:***@host`).
- **Supported URLs**: anything redis-rs accepts — `redis://`, `rediss://` (TLS),
  `user:pass@`, `/db-index`.
- **Default selection**: omit a name → first connection.

### In the TUI
- `c` opens the **connection picker** (also opens on startup when >1 configured).
- Picker: active connection marked `●`, passwords redacted.
  - `⏎` connect · `a` add · `e` edit · `d`/`x` remove · `esc` close.
- **Add/edit form**: `name` + `url` fields, `Tab` switches field, `⏎` saves,
  `esc` cancels. Saves back to `connections.toml`. Renaming drops the old entry.
- A dead connection no longer blocks startup — the picker still opens.

### In the Agent Panel
- `redis_list_connections` returns configured names + redacted URLs + the default.

---

## 3. TUI (key browser)

Launch: `redis-zed tui`, or the **"Redis: browse (TUI)"** task in `.zed/tasks.json`.

Layout: left = namespace-collapsed key tree, right = typed value + metadata,
bottom = status/help line.

### Key tree
- Keys grouped by the segment before the first `:` (e.g. `user:1`, `user:2` →
  group `user (2)`). Lone keys without a namespace show as plain rows.
- Groups collapse/expand (`▾`/`▸`) with a per-group count.

### Value pane (per type)
| Type | Rendering |
| --- | --- |
| string | raw value |
| hash | `field: value` lines |
| list | index-numbered entries |
| set | bulleted members |
| zset | `member (score)` |
| stream | entries |
Plus a header line: `type <t>   ttl <n>s | no expiry | missing`.

### Keybindings
| Key | Action |
| --- | --- |
| `j` / `↓`, `k` / `↑` | move selection (loads value on a key row) |
| `g` / `G` | jump to top / bottom |
| `⏎` / `space` | expand/collapse a group, or reload a key's value |
| `r` | refresh (re-scan keys) |
| `/` | filter by glob pattern (`⏎` apply, `esc` cancel) |
| `d` | delete selected key (`y`/`n` confirm) |
| `e` | edit selected string value via `$EDITOR` (see below) |
| `c` | open connection picker |
| `q` / `esc` | quit |

### Value editing (buffer write-back)
- `e` on a **string** key: dumps the value to a temp file, opens `$EDITOR`
  (falls back to `vi`), and writes the result back to Redis on save.
- Set `EDITOR="zed --wait"` to edit the value **in Zed itself** with syntax
  highlighting, then save straight back to Redis.
- v1 limitation: edit supports strings only (hash/list/etc. not yet editable).

---

## 3b. BullMQ queue mode

Press **`Q`** in the TUI to switch to a BullMQ dashboard (detects queues by
`bull:<queue>:meta`; prefix `bull`).

- **Dashboard**: every queue with per-state counts — failed (red), active
  (yellow), waiting (blue), delayed, prioritized, completed (green), paused.
  `j/k` select a queue; the right pane breaks down all states.
- **Browse a state**: press its letter — `f` failed · `a` active · `w` waiting ·
  `c` completed · `d` delayed · `i` prioritized. Lists the job ids (first 200).
- **Inspect**: `j/k` through jobs — each job's hash renders in the value pane
  (JSON-highlighted `data`/`opts`/`stacktrace`, `failedReason`, timestamps).
  `Tab` focuses the value pane to scroll.
- **Actions**: `x` remove the selected job (deletes its hash + removes from the
  state); `R` retry a failed job (best-effort: back to `wait`, failure fields
  cleared — for dev/debugging, not a full BullMQ atomic retry).
- `r` refresh · `esc`/`h` back to dashboard · `Q` back to keys.

Performance: connecting streams keys in the background (spinner, never blocks on
40k+ keys), value loads are debounced (~80ms) and run off the UI thread.

## 4. MCP server (Agent Panel)

Launch: registered as a custom `context_server` in `.zed/settings.json` (absolute
binary path + absolute `REDIS_ZED_CONFIG`, because Zed doesn't guarantee the
server's working directory). Protocol: newline-delimited JSON-RPC 2.0 over stdio,
protocol version `2025-06-18`.

### Tools
| Tool | Args | Returns |
| --- | --- | --- |
| `redis_list_connections` | — | names + redacted URLs + default |
| `redis_scan_keys` | `connection?`, `pattern?`, `cursor?`, `count?` | one page + namespace-grouped counts |
| `redis_get_value` | `connection?`, `key` | typed value + TTL |
| `redis_set_value` | `connection?`, `key`, `value` | sets a string |
| `redis_key_info` | `connection?`, `key` | type, TTL, memory bytes, encoding |
| `redis_set_ttl` | `connection?`, `key`, `seconds` | whether it applied |
| `redis_delete_keys` | `connection?`, `keys[]` | number removed |
| `redis_server_info` | `connection?` | raw `INFO` output |

- Every data tool takes an optional `connection` name; discover names with
  `redis_list_connections`.
- **Connection pooling**: each connection opens once and is reused across tool
  calls (name-keyed pool), not reconnected per call.
- Tool errors surface as `isError` results (e.g. `unknown connection: nope`),
  not transport failures.

### Example prompts
- "List my Redis connections."
- "Scan keys matching `session:*` and show their TTLs."
- "Find keys with no TTL and flag them."
- "Delete these expired keys: …"
- "What's in `queue:emails` on the `bullmq` connection?"

---

## 5. Core (`redis-zed-core`)

Reusable library behind both surfaces:
- `RedisGateway`: async redis-rs wrapper — `scan_keys`, `scan_all`, `get_value`,
  `set_string`, `set_ttl`, `delete_keys`, `key_info`, `server_info`.
- Type dispatch → `RedisValue` enum (string/hash/list/set/zset/stream/none),
  serializes as `{ "type": …, "value": … }`.
- `Connections`: TOML load/save, `${ENV}` expansion, `upsert`/`remove`,
  `redact_url`.

### Tests
6 unit tests: namespace grouping, env expansion (+ missing-var error),
passthrough, URL redaction, upsert/remove/save roundtrip. Plus `tui-selftest`
for deterministic headless render checks.

---

## 6. Zed integration files

| File | Purpose |
| --- | --- |
| `.zed/settings.json` | registers the MCP server (custom context server) |
| `.zed/tasks.json` | "Redis: browse (TUI)" launch task |
| `.zed/connections.toml` | your connections (gitignored) |
| `.zed/connections.example.toml` | template to copy |

---

## 7. Known limitations (today)

- No native Zed sidebar panel/tree — blocked on Zed's Visual Extension API
  (RFC #53403), not shipped.
- TUI value editing is string-only.
- MCP `redis_set_value` sets strings only (no hash/list writes yet).
- No pub/sub, no cluster topology view, no key rename/copy, no RESP command
  console. See `ROADMAP.md`.
