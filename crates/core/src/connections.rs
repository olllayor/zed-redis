use std::path::Path;

use anyhow::{anyhow, Context, Result};
use serde::{Deserialize, Serialize};

/// One saved Redis connection. Give it *either* a `url` or discrete
/// host/port/db fields — the discrete form avoids URL-encoding passwords that
/// contain `/ + = @`. Secrets should come from the environment: use `${ENV}`
/// inside `url`, or `password_env` with the discrete form.
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct Connection {
    pub name: String,

    /// Full URL form, e.g. `redis://:pass@host:6379/0` or `${REDIS_URL}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,

    // Discrete form (used when `url` is absent):
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub username: Option<String>,
    /// Literal password (fine in a gitignored file, but prefer `password_env`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password: Option<String>,
    /// Name of an env var holding the password — kept out of the file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub password_env: Option<String>,
    /// Use TLS (`rediss://`). Required by most managed Redis providers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tls: Option<bool>,

    /// Read host/port/db/password/username/tls from env vars named
    /// `{PREFIX}_HOST`, `{PREFIX}_PORT`, etc. Any literal field above overrides
    /// its env counterpart.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from_env: Option<bool>,
    /// Prefix for `from_env` var names (default `REDIS`). E.g. `CACHE` reads
    /// `CACHE_HOST`, `CACHE_PORT`, …
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_prefix: Option<String>,
}

impl Connection {
    fn from_env(&self) -> bool {
        self.from_env.unwrap_or(false)
    }

    fn prefix(&self) -> &str {
        self.env_prefix.as_deref().unwrap_or("REDIS")
    }

    /// Read `{PREFIX}_{suffix}` if `from_env` is on.
    fn env(&self, suffix: &str) -> Option<String> {
        if self.from_env() {
            std::env::var(format!("{}_{suffix}", self.prefix())).ok().filter(|v| !v.is_empty())
        } else {
            None
        }
    }

    /// Build a redis-rs `ConnectionInfo` from URL, discrete, or env form.
    pub fn connection_info(&self) -> Result<redis::ConnectionInfo> {
        use redis::{ConnectionAddr, ConnectionInfo, IntoConnectionInfo, RedisConnectionInfo};

        if let Some(url) = &self.url {
            let expanded = expand_env(url)?;
            return expanded
                .into_connection_info()
                .with_context(|| format!("connection '{}': bad url", self.name));
        }

        // Literal field wins; otherwise fall back to {PREFIX}_* when from_env.
        let host = self
            .host
            .clone()
            .or_else(|| self.env("HOST"))
            .ok_or_else(|| anyhow!("connection '{}': needs `url`, `host`, or from_env", self.name))?;
        let port = match self.port {
            Some(p) => p,
            None => match self.env("PORT") {
                Some(s) => s
                    .parse()
                    .with_context(|| format!("connection '{}': {}_PORT not a number", self.name, self.prefix()))?,
                None => 6379,
            },
        };
        let db = match self.db {
            Some(d) => d,
            None => match self.env("DB") {
                Some(s) => s
                    .parse()
                    .with_context(|| format!("connection '{}': {}_DB not a number", self.name, self.prefix()))?,
                None => 0,
            },
        };
        let username = self.username.clone().or_else(|| self.env("USERNAME"));
        let password = match (&self.password, &self.password_env) {
            (Some(p), _) => Some(p.clone()),
            (None, Some(var)) => Some(std::env::var(var).with_context(|| {
                format!("connection '{}': password_env {var} is not set", self.name)
            })?),
            (None, None) => self.env("PASSWORD"),
        };
        let tls = self
            .tls
            .unwrap_or_else(|| matches!(self.env("TLS").as_deref(), Some("true" | "1" | "yes")));
        let addr = if tls {
            ConnectionAddr::TcpTls { host, port, insecure: false, tls_params: None }
        } else {
            ConnectionAddr::Tcp(host, port)
        };
        Ok(ConnectionInfo {
            addr,
            redis: RedisConnectionInfo { db, username, password, ..Default::default() },
        })
    }

    /// A safe-to-display target string with any password masked.
    pub fn redacted(&self) -> String {
        if let Some(url) = &self.url {
            return redact_url(url);
        }
        let tls = self
            .tls
            .unwrap_or_else(|| matches!(self.env("TLS").as_deref(), Some("true" | "1" | "yes")));
        let scheme = if tls { "rediss" } else { "redis" };
        let host = self
            .host
            .clone()
            .or_else(|| self.env("HOST"))
            .unwrap_or_else(|| {
                if self.from_env() { format!("${{{}_HOST}}", self.prefix()) } else { "?".into() }
            });
        let port = self
            .port
            .map(|p| p.to_string())
            .or_else(|| self.env("PORT"))
            .unwrap_or_else(|| "6379".into());
        let db = self
            .db
            .map(|d| d.to_string())
            .or_else(|| self.env("DB"))
            .unwrap_or_else(|| "0".into());
        let has_pw =
            self.password.is_some() || self.password_env.is_some() || self.env("PASSWORD").is_some();
        let user = self.username.clone().or_else(|| self.env("USERNAME"));
        let auth = match user {
            Some(u) => format!("{u}:***@"),
            None if has_pw => ":***@".into(),
            None => String::new(),
        };
        format!("{scheme}://{auth}{host}:{port}/{db}")
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct Connections {
    #[serde(default, rename = "connection")]
    pub connections: Vec<Connection>,
}

impl Connections {
    /// Parse a `connections.toml`. Missing file yields an empty set (not an error).
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        if !path.exists() {
            return Ok(Self::default());
        }
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("reading {}", path.display()))?;
        let parsed: Connections =
            toml::from_str(&raw).with_context(|| format!("parsing {}", path.display()))?;
        Ok(parsed)
    }

    /// Persist to `path` as TOML. Writes the raw `url` (placeholders intact),
    /// never an expanded secret.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        let toml = toml::to_string_pretty(self)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent).ok();
        }
        std::fs::write(path, toml).with_context(|| format!("writing {}", path.display()))?;
        Ok(())
    }

    /// Insert a URL-form connection, or replace the existing one with the same
    /// name (used by the TUI add/edit form).
    pub fn upsert(&mut self, name: String, url: String) {
        match self.connections.iter_mut().find(|c| c.name == name) {
            Some(existing) => {
                // Switching to URL form: drop any stale discrete fields.
                *existing = Connection { name, url: Some(url), ..Default::default() };
            }
            None => self.connections.push(Connection {
                name,
                url: Some(url),
                ..Default::default()
            }),
        }
    }

    /// Insert a fully-built connection, replacing any with the same name.
    pub fn upsert_conn(&mut self, conn: Connection) {
        match self.connections.iter_mut().find(|c| c.name == conn.name) {
            Some(existing) => *existing = conn,
            None => self.connections.push(conn),
        }
    }

    /// Remove a connection by name; returns true if one was removed.
    pub fn remove(&mut self, name: &str) -> bool {
        let before = self.connections.len();
        self.connections.retain(|c| c.name != name);
        self.connections.len() != before
    }

    fn find(&self, name: Option<&str>) -> Result<&Connection> {
        match name {
            Some(n) => self
                .connections
                .iter()
                .find(|c| c.name == n)
                .ok_or_else(|| anyhow!("unknown connection: {n}")),
            None => self
                .connections
                .first()
                .ok_or_else(|| anyhow!("no connections configured")),
        }
    }

    /// Resolve a connection (by name, or the first) to a redis-rs `ConnectionInfo`.
    pub fn resolve(&self, name: Option<&str>) -> Result<redis::ConnectionInfo> {
        self.find(name)?.connection_info()
    }

    /// Redacted display string for a connection.
    pub fn redacted(&self, name: Option<&str>) -> Result<String> {
        Ok(self.find(name)?.redacted())
    }
}

/// Replace `${VAR}` occurrences with the value of environment variable `VAR`.
/// A missing variable is a hard error so we never connect with a literal
/// `${...}` string.
fn expand_env(input: &str) -> Result<String> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find('}')
            .ok_or_else(|| anyhow!("unterminated ${{...}} in connection url"))?;
        let var = &after[..end];
        let val = std::env::var(var)
            .with_context(|| format!("env var {var} referenced in connection url is not set"))?;
        out.push_str(&val);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

/// Mask the password in a `redis://user:pass@host` URL for display.
/// Leaves `${ENV}` placeholders untouched (they aren't secrets).
pub fn redact_url(url: &str) -> String {
    let Some(scheme_end) = url.find("://") else {
        return url.to_string();
    };
    let (scheme, rest) = url.split_at(scheme_end + 3);
    let Some(at) = rest.find('@') else {
        return url.to_string();
    };
    let (userinfo, host) = rest.split_at(at);
    match userinfo.find(':') {
        // Don't redact a placeholder like ${VAR}.
        Some(colon) if !userinfo[colon + 1..].contains("${") => {
            format!("{scheme}{}:***{host}", &userinfo[..colon])
        }
        _ => url.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_password() {
        assert_eq!(
            redact_url("redis://:hunter2@cache.example.com:6379/0"),
            "redis://:***@cache.example.com:6379/0"
        );
        assert_eq!(
            redact_url("redis://user:pw@h:6379"),
            "redis://user:***@h:6379"
        );
        // No password, no change.
        assert_eq!(redact_url("redis://localhost:6379"), "redis://localhost:6379");
        // Placeholder left intact.
        assert_eq!(redact_url("${REDIS_PROD_URL}"), "${REDIS_PROD_URL}");
    }

    #[test]
    fn expands_env() {
        std::env::set_var("REDIS_ZED_TEST_PW", "secret");
        let got = expand_env("redis://:${REDIS_ZED_TEST_PW}@host:6379").unwrap();
        assert_eq!(got, "redis://:secret@host:6379");
    }

    #[test]
    fn missing_env_errors() {
        assert!(expand_env("redis://${REDIS_ZED_DEFINITELY_UNSET}@h").is_err());
    }

    #[test]
    fn no_placeholder_passthrough() {
        assert_eq!(expand_env("redis://localhost:6379").unwrap(), "redis://localhost:6379");
    }

    #[test]
    fn upsert_remove_save_roundtrip() {
        let mut c = Connections::default();
        c.upsert("local".into(), "redis://localhost:6379".into());
        c.upsert("prod".into(), "${REDIS_PROD_URL}".into());
        // upsert replaces, not duplicates.
        c.upsert("local".into(), "redis://localhost:6380".into());
        assert_eq!(c.connections.len(), 2);
        assert_eq!(c.connections[0].url.as_deref(), Some("redis://localhost:6380"));

        let mut path = std::env::temp_dir();
        path.push(format!("redis-zed-conns-{}.toml", std::process::id()));
        c.save(&path).unwrap();
        let back = Connections::load(&path).unwrap();
        assert_eq!(back.connections.len(), 2);
        // Saved the raw placeholder, not an expanded secret.
        assert_eq!(back.connections[1].url.as_deref(), Some("${REDIS_PROD_URL}"));

        let mut back = back;
        assert!(back.remove("local"));
        assert!(!back.remove("local"));
        assert_eq!(back.connections.len(), 1);
        let _ = std::fs::remove_file(&path);
    }
}
