## Redis for Zed

This registers a **Redis MCP server** for the Agent Panel. Ask things like
*"scan keys matching `session:*` and show their TTLs"* or *"find BullMQ failed
jobs in the `image-index` queue."*

### Configure connections

Create `.zed/connections.toml` in your project root:

```toml
[[connection]]
name = "local"
url  = "redis://localhost:6379"

# Managed / password with special chars — use env vars, no URL encoding:
[[connection]]
name = "prod"
host = "cache.example.com"
port = 6379
db   = 0
password_env = "REDIS_PASSWORD"   # env var NAME
tls  = true

# Or read everything from REDIS_HOST/REDIS_PORT/REDIS_DB/REDIS_PASSWORD:
[[connection]]
name = "from-env"
from_env = true
```

`.zed/connections.toml` should be gitignored. Passwords come from the
environment; they are never written to the file.

### Visual browser (terminal UI)

The extension provides the Agent-Panel tools. For a clickable key browser +
BullMQ dashboard, run the bundled CLI in Zed's integrated terminal:

```
redis-zed tui
```

Add a task in `.zed/tasks.json` to launch it with one keybinding.
