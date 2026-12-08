# Releasing kaf

How a release is built and distributed (RFC 0001, "Distribution and migration"). Nothing
here publishes by itself: a tag push builds and **drafts** a GitHub release; publishing the
draft triggers the package channels.

## Artifacts

| Platform | Target | Archive |
|---|---|---|
| Linux x86_64 | `x86_64-unknown-linux-musl` (static) | `kaf_vX.Y.Z_linux_amd64.tar.gz` |
| Linux aarch64 | `aarch64-unknown-linux-musl` (static) | `kaf_vX.Y.Z_linux_arm64.tar.gz` |
| macOS | universal (`lipo` of x86_64 and aarch64) | `kaf_vX.Y.Z_darwin_universal.tar.gz` |
| Windows x86_64 | `x86_64-pc-windows-msvc` (static CRT) | `kaf_vX.Y.Z_windows_amd64.zip` |

Every archive is flat: `kaf` (`kaf.exe`), `LICENSE`, `README.md`, `man/*.1` and
`completions/` (`kaf.bash`, `_kaf`, `kaf.fish`, `_kaf.ps1`, `kaf.elv`). The names and layout are
what Krew, Homebrew, the AUR package, `cargo binstall` and the install scripts expect; change
them in all places or none. Plus, per release: `SHA256SUMS`, `kaf-installer.sh`,
`kaf-installer.ps1`, the rendered Homebrew formula `kaf.rb` and the AUR `PKGBUILD`.

Windows on ARM is not built (the x86_64 binary runs under emulation); add a matrix entry and an
archive name in `crates/xtask/src/archive.rs` if that changes.

## Cutting a release

1. Set `workspace.package.version` in `Cargo.toml` to `X.Y.Z`; move the `[Unreleased]` notes of
   `CHANGELOG.md` under `## [X.Y.Z] - DATE`. Commit.
2. `git tag vX.Y.Z && git push origin vX.Y.Z`.
3. `.github/workflows/release.yml` (jobs `plan` → `build` ×4 → `release`) checks that tag, crate
   version and changelog agree, builds and smoke-tests each platform, creates the archives, and drafts
   the release with the changelog section as notes. Versions with a `-` (`2.0.0-rc.1`) are marked
   pre-release.
4. Look at the draft (download one archive, `kaf --version`, `man ./man/kaf.1`), then publish it.
5. `.github/workflows/publish.yml` runs on publish: container image to `ghcr.io/birdayz/kaf`
   (multi-arch, tags `X.Y.Z`, `X.Y`, `X`), Homebrew formula pushed to `birdayz/homebrew-tap`, `kaf-bin` to
   the AUR, and the Krew manifest (`packaging/krew/kaf.yaml`) to a krew-index pull request.
   Pre-releases only get the image.

Running `release.yml` by hand (Actions → Release → Run workflow) is a dry run: it builds, renders and
uploads the files as a workflow artifact, and publishes nothing.

Secrets needed once: `HOMEBREW_TAP_TOKEN` (push access to `birdayz/homebrew-tap`) and
`AUR_SSH_PRIVATE_KEY` (the AUR account that maintains `kaf-bin`). The Krew bot and the image use the
workflow token.

## Building the pieces locally

```sh
# Static Linux binary (needs the musl target and musl-gcc)
cargo build --release --locked --target x86_64-unknown-linux-musl -p kaf

# Man pages and completions from any built kaf, and the archive of a platform
cargo run -p xtask -- assets  --kaf target/x86_64-unknown-linux-musl/release/kaf --out /tmp/kaf-assets
cargo run -p xtask -- package --tag v2.0.0 --target x86_64-unknown-linux-musl \
    --bin target/x86_64-unknown-linux-musl/release/kaf --assets /tmp/kaf-assets --out dist

# SHA256SUMS, kaf.rb and PKGBUILD once all four archives are in dist/
cargo run -p xtask -- render --tag v2.0.0 --dist dist --out dist

# Test the installer against local files
KAF_VERSION=v2.0.0 KAF_BASE_URL=file://$PWD/dist KAF_INSTALL_DIR=/tmp/kaf-bin sh packaging/install.sh

# Container image from the binaries in dist/linux_amd64/kaf (release images), or from source
docker build --target prebuilt -t kaf:test .
docker build -t kaf:test .
```

`kaf generate man DIR` and `kaf generate completions DIR` (hidden commands) are what `xtask assets`
calls; they generate from the same command tree as `--help`, so pages and scripts cannot drift.

## Why not cargo-dist

cargo-dist (RFC 0001's original plan) was considered but not used; it is not installed here, so a generated setup could not be run or tested. A hand-written workflow plus a small `xtask` won because:

- The archive names and layout are fixed by the Krew manifest (`kaf_<tag>_<os>_<arch>`, flat, `kaf` +
  `LICENSE` at the top) and by the AUR package; cargo-dist's naming (`kaf-<triple>.tar.xz`, a
  directory inside) would need a rename step or a second set of manifests.
- Man pages and completions generated from the binary have to go into every archive, and the
  macOS universal binary needs a `lipo` step. cargo-dist can do both with configuration, but each is
  a place where a generated, version-pinned workflow gets harder to read than 100 lines of YAML.
- The generated `release.yml` and installers cannot be tested here without running `dist` against a
  real repository; the pieces above are plain `cargo`, `tar` and `sh`, and the xtask parts have
  tests (`cargo test -p xtask`); the install script was run against a local archive.
- The cost is that we maintain the matrix and the scripts ourselves. If that becomes a burden,
  switching is mechanical: `dist init`, point `include` at the xtask output, and drop `release.yml`.
  `[package.metadata.binstall]` in `crates/kaf-cli/Cargo.toml` would then need new URLs.

## `cargo install`

`kaf` is not on crates.io: it depends on workspace crates that are internal (`publish = false`,
RFC 0001 open question 5), and crates.io needs every dependency published. Supported:

- `cargo install --git https://github.com/birdayz/kaf --tag vX.Y.Z --locked kaf`
- `cargo binstall kaf --git https://github.com/birdayz/kaf` (downloads the release archive; metadata in
  `crates/kaf-cli/Cargo.toml`)
- `cargo install --path crates/kaf-cli --locked` in a checkout

## Container image

`Dockerfile`: a static musl binary on `gcr.io/distroless/static-debian12:nonroot` (CA certificates,
user `nonroot` 65532, home `/home/nonroot`, no shell), entrypoint `kaf`. Two ways to fill it:
`--target prebuilt` packs `dist/linux_<arch>/kaf` (the release path, one binary for the archive and
the image), and the default target compiles from source in `rust:1-alpine` (also with
`docker buildx build --platform linux/amd64,linux/arm64`; the foreign architecture runs under QEMU and is slow).
OS keychain secrets (`keyring:`) do not exist in the image; use `env:` references or mount a config.
