//! Zed extension: registers the `redis-zed` MCP server as a context server for
//! the Agent Panel. On first run it downloads the prebuilt `redis-zed` binary
//! from GitHub Releases for the current platform, then spawns `redis-zed mcp`.
//!
//! (Zed extensions cannot draw panels yet, so the visual browser ships as the
//! `redis-zed tui` CLI, launched from a Zed task — not from this extension.)

use std::fs;

use zed_extension_api::{self as zed, Command, ContextServerId, Project, Result};

/// GitHub repo that publishes the release binaries. Change to your fork.
const REPO: &str = "olllayor/zed-redis";

struct RedisZedExtension {
    cached_binary: Option<String>,
}

impl RedisZedExtension {
    /// Resolve (downloading if needed) the path to the `redis-zed` binary.
    fn binary_path(&mut self) -> Result<String> {
        if let Some(path) = &self.cached_binary {
            if fs::metadata(path).is_ok() {
                return Ok(path.clone());
            }
        }

        let (os, arch) = zed::current_platform();
        let release = zed::latest_github_release(
            REPO,
            zed::GithubReleaseOptions { require_assets: true, pre_release: false },
        )?;

        let asset_name = asset_name(os, arch);
        let asset = release
            .assets
            .iter()
            .find(|a| a.name == asset_name)
            .ok_or_else(|| format!("no release asset `{asset_name}` in {}", release.version))?;

        let dir = format!("redis-zed-{}", release.version);
        let bin = format!("{dir}/redis-zed{}", exe_suffix(os));

        if fs::metadata(&bin).is_err() {
            zed::download_file(&asset.download_url, &dir, download_type(os))?;
            zed::make_file_executable(&bin)?;
            // Drop older versions to save space.
            if let Ok(entries) = fs::read_dir(".") {
                for entry in entries.flatten() {
                    let name = entry.file_name().to_string_lossy().to_string();
                    if name.starts_with("redis-zed-") && name != dir {
                        fs::remove_dir_all(entry.path()).ok();
                    }
                }
            }
        }

        self.cached_binary = Some(bin.clone());
        Ok(bin)
    }
}

impl zed::Extension for RedisZedExtension {
    fn new() -> Self {
        Self { cached_binary: None }
    }

    fn context_server_command(
        &mut self,
        _id: &ContextServerId,
        _project: &Project,
    ) -> Result<Command> {
        let command = self.binary_path()?;
        Ok(Command {
            command,
            args: vec!["mcp".to_string()],
            // The server reads .zed/connections.toml from the project root
            // (Zed runs context servers with the worktree as the cwd).
            env: vec![],
        })
    }

    fn context_server_configuration(
        &mut self,
        _id: &ContextServerId,
        _project: &Project,
    ) -> Result<Option<zed::ContextServerConfiguration>> {
        let installation_instructions =
            include_str!("../configuration/instructions.md").to_string();
        let default_settings = include_str!("../configuration/default_settings.jsonc").to_string();
        let settings_schema = include_str!("../configuration/settings_schema.json").to_string();
        Ok(Some(zed::ContextServerConfiguration {
            installation_instructions,
            default_settings,
            settings_schema,
        }))
    }
}

/// Release asset name for a platform, e.g. `redis-zed-aarch64-apple-darwin.tar.gz`.
fn asset_name(os: zed::Os, arch: zed::Architecture) -> String {
    let triple = match (os, arch) {
        (zed::Os::Mac, zed::Architecture::Aarch64) => "aarch64-apple-darwin",
        (zed::Os::Mac, zed::Architecture::X8664) => "x86_64-apple-darwin",
        (zed::Os::Linux, zed::Architecture::Aarch64) => "aarch64-unknown-linux-gnu",
        (zed::Os::Linux, zed::Architecture::X8664) => "x86_64-unknown-linux-gnu",
        (zed::Os::Windows, zed::Architecture::X8664) => "x86_64-pc-windows-msvc",
        _ => "x86_64-unknown-linux-gnu",
    };
    let ext = if os == zed::Os::Windows { "zip" } else { "tar.gz" };
    format!("redis-zed-{triple}.{ext}")
}

fn download_type(os: zed::Os) -> zed::DownloadedFileType {
    if os == zed::Os::Windows {
        zed::DownloadedFileType::Zip
    } else {
        zed::DownloadedFileType::GzipTar
    }
}

fn exe_suffix(os: zed::Os) -> &'static str {
    if os == zed::Os::Windows {
        ".exe"
    } else {
        ""
    }
}

zed::register_extension!(RedisZedExtension);
