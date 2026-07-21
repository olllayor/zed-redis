# Publishing — making redis-zed an installable Zed extension

The extension (`crates/zed-ext`) only *registers the MCP server*; it downloads
the `redis-zed` binary from GitHub Releases at runtime. So publishing has two
parts: **ship the binaries**, then **list the extension**.

## 0. One-time: point at your repo

Replace the placeholder `olllayor/zed-redis` with your actual GitHub repo in:

- `crates/zed-ext/src/lib.rs` → `const REPO`
- `crates/zed-ext/extension.toml` → `repository`
- `crates/zed-ext/README.md`, `configuration/instructions.md`

Push the project to that repo.

## 1. Release the binaries

The extension expects assets named `redis-zed-<target>.tar.gz` (`.zip` on
Windows) for these targets:

- `aarch64-apple-darwin`, `x86_64-apple-darwin`
- `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`
- `x86_64-pc-windows-msvc`

`.github/workflows/release.yml` builds and uploads them all on a version tag:

```
git tag v0.1.0
git push origin v0.1.0
```

Verify the release has all five archives before continuing.

## 2. Test the extension as a dev extension

```
cd crates/zed-ext
RUSTC=$(rustup which --toolchain stable rustc) cargo +stable build --release --target wasm32-wasip2
```

Zed → command palette → **zed: install dev extension** → pick `crates/zed-ext`.
Open a project with `.zed/connections.toml`, then check the Agent Panel lists
the `redis-zed` context server and its tools respond.

## 3. Submit to the Zed extension registry

Zed extensions are listed in [`zed-industries/extensions`](https://github.com/zed-industries/extensions):

1. Fork it.
2. Add this repo as a git submodule under `extensions/`:
   ```
   git submodule add https://github.com/olllayor/zed-redis.git extensions/redis-zed
   ```
   (point the submodule at the subdirectory containing `extension.toml` — if
   `extension.toml` is under `crates/zed-ext`, either move it to the repo root
   for publishing or add the submodule at that path).
3. Add an entry to `extensions.toml`:
   ```toml
   [redis-zed]
   submodule = "extensions/redis-zed"
   path = "crates/zed-ext"   # dir holding extension.toml, if not repo root
   version = "0.1.0"
   ```
4. `pnpm sort-extensions` (the repo's lint), commit, open a PR.

Once merged, users install it from Zed's Extensions view by searching "Redis".

## Notes

- **Version bumps**: bump `version` in `extension.toml` *and* the `extensions.toml`
  entry, tag a matching binary release, and open a PR updating the submodule.
- **The TUI is separate**: the registry extension is the MCP server only. The
  `redis-zed tui` browser ships in the same binary; document launching it via a
  Zed task. A native panel needs Zed's Visual Extension API (not yet shipped).
- Registry publishing layout is simplest if `extension.toml` sits at the repo
  root. Consider a dedicated extension repo that vendors the built binary URL,
  or moving `extension.toml` + `configuration/` to the root at publish time.
